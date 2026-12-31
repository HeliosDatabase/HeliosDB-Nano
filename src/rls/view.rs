//! Views and whose rights the tables under them are read with.
//!
//! A view is read with the reader's rights by default: the policies of the
//! tables under it apply to whoever reads the view. That is PostgreSQL's
//! `security_invoker = true`. A view created `WITH (security_invoker = false)`
//! is read with its owner's rights instead (PostgreSQL's default): which
//! policies apply to the tables under it, and whether any does, is decided for
//! the role that created the view, whoever reads it.
//!
//! ```text
//! meta:viewsec:{view}   -> ViewSecurity   (security_invoker = false, or an owner set by
//!                                          ALTER VIEW … OWNER TO)
//! ```
//!
//! The record names the view by its name and by the moment it was created, so
//! a record left behind by a view that was dropped never applies to a later
//! view of the same name.
//!
//! When such a view is expanded, its body is wrapped in
//! [`LogicalPlan::ViewAsOwner`]. Only the planner makes that node, from the
//! stored record; no statement text can produce it. The plan rewrite
//! ([`super::rewrite`]) replaces the node by its body, filtered for the owner.
//! A plan that reaches the executor with the node still in it was not
//! rewritten, and the executor refuses it.

use serde::{Deserialize, Serialize};

use super::store;
use crate::sql::LogicalPlan;
use crate::storage::{StorageEngine, ViewMetadata};
use crate::{Error, Result};

/// Part of the refusal of `ALTER … OWNER TO` on a table (SQLSTATE 0A000).
pub const OWNER_OF_A_VIEW_ONLY: &str = "only the owner of a view can be changed";

/// Key family of the owner-rights views.
pub const VIEW_PREFIX: &str = "meta:viewsec:";

const VIEW_MAGIC: &[u8; 4] = b"RLV1";
const FORMAT_VERSION: u8 = 1;

/// What is stored for a view created `WITH (security_invoker = false)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ViewSecurity {
    /// The role that created the view; `None` is the bootstrap superuser.
    owner: Option<String>,
    /// When the view this record is about was created, in nanoseconds.
    created_at: i64,
    /// The view is read with the reader's rights: the record only names its
    /// owner. Absent in the records of earlier builds, which are all of
    /// owner-rights views.
    #[serde(default)]
    reader_rights: bool,
}

fn view_key(view: &str) -> Vec<u8> {
    format!("{VIEW_PREFIX}{view}").into_bytes()
}

fn created_at(view: &ViewMetadata) -> i64 {
    view.created_at.timestamp_nanos_opt().unwrap_or(i64::MIN)
}

fn encode(record: &ViewSecurity) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(record).map_err(|e| Error::storage(format!("cannot encode a view record: {e}")))?;
    let mut out = Vec::with_capacity(VIEW_MAGIC.len() + 1 + body.len());
    out.extend_from_slice(VIEW_MAGIC);
    out.push(FORMAT_VERSION);
    out.extend_from_slice(&body);
    Ok(out)
}

/// Loud on purpose: a record that cannot be read is an error, never a view
/// that silently changed whose rights it uses.
fn decode(view: &str, bytes: &[u8]) -> Result<ViewSecurity> {
    let unreadable = |why: String| Error::storage(format!("the security record of view \"{view}\" {why}"));
    let body = bytes
        .strip_prefix(VIEW_MAGIC.as_slice())
        .ok_or_else(|| unreadable("is not in a recognised format".to_string()))?;
    let (version, body) = body
        .split_first()
        .ok_or_else(|| unreadable("is truncated".to_string()))?;
    if *version != FORMAT_VERSION {
        return Err(unreadable(format!(
            "has format version {version}, this binary reads version {FORMAT_VERSION}"
        )));
    }
    serde_json::from_slice(body).map_err(|e| unreadable(format!("cannot be decoded: {e}")))
}

/// `WITH (security_invoker = …)` of a `CREATE VIEW`: `None` when the option
/// is not given.
pub fn security_invoker_option(options: &sqlparser::ast::CreateTableOptions) -> Result<Option<bool>> {
    use sqlparser::ast::{CreateTableOptions, SqlOption};
    let (CreateTableOptions::With(options) | CreateTableOptions::Options(options)) = options else {
        return Ok(None);
    };
    let mut found = None;
    for option in options {
        let SqlOption::KeyValue { key, value } = option else {
            continue;
        };
        if !key.value.eq_ignore_ascii_case("security_invoker") {
            continue;
        }
        let value = value.to_string();
        let value = value.trim_matches('\'').to_ascii_lowercase();
        found = Some(match value.as_str() {
            "true" | "on" | "1" | "yes" => true,
            "false" | "off" | "0" | "no" => false,
            other => {
                return Err(Error::query_execution(format!(
                    "invalid value for parameter \"security_invoker\": \"{other}\""
                )));
            }
        });
    }
    Ok(found)
}

/// The record of `view` as it is now, if it has one.
fn current_record(storage: &StorageEngine, view: &ViewMetadata) -> Result<Option<ViewSecurity>> {
    let Some(bytes) = storage.get(&view_key(&view.view_name))? else {
        return Ok(None);
    };
    let record = decode(&view.view_name, &bytes)?;
    // A record of an earlier view of this name.
    Ok((record.created_at == created_at(view)).then_some(record))
}

/// The owner a view's record names; `None` inside is the bootstrap superuser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecordedOwner(Option<String>);

/// The recorded owner of the view `view`, read before a `CREATE OR REPLACE`
/// replaces it: `None` when there is no such view or it has no record.
pub(crate) fn recorded_owner(storage: &StorageEngine, view: &str) -> Result<Option<RecordedOwner>> {
    let views = storage.view_catalog();
    if !views.view_exists(view)? {
        return Ok(None);
    }
    Ok(current_record(storage, &views.get_view(view)?)?.map(|record| RecordedOwner(record.owner)))
}

/// Record whose rights the view just created is read with. `stored_at` is the
/// creation time of the definition the statement wrote: when the stored view
/// has another one, `IF NOT EXISTS` kept the view that was there, and so is
/// its record kept. `prior_owner` is [`recorded_owner`] of the view the
/// statement replaced.
pub(crate) fn record_created(
    storage: &StorageEngine,
    view: &str,
    security_invoker: Option<bool>,
    stored_at: chrono::DateTime<chrono::Utc>,
    prior_owner: Option<RecordedOwner>,
) -> Result<()> {
    let stored = storage.view_catalog().get_view(view)?;
    if stored.created_at != stored_at {
        return Ok(());
    }
    // As in PostgreSQL, a view keeps its owner when it is replaced. Nano does
    // not check who may replace a view, so only a superuser keeps another
    // role's ownership; anyone else who replaces a view becomes its owner,
    // and never reads through it with another role's rights.
    let kept = prior_owner.filter(|_| store::session_is_superuser(storage));
    let (owner, reader_rights) = match (security_invoker == Some(false), kept) {
        (true, Some(RecordedOwner(owner))) => (owner, false),
        (true, None) => (store::creating_role(), false),
        (false, Some(RecordedOwner(Some(owner)))) => (Some(owner), true),
        // The reader's rights and no owner to keep: no record.
        (false, _) => (None, true),
    };
    let key = view_key(view);
    if !reader_rights || owner.is_some() {
        let record = ViewSecurity {
            owner,
            created_at: created_at(&stored),
            reader_rights,
        };
        let encoded = encode(&record)?;
        let mut ddl = crate::storage::DdlBatch::new(storage);
        ddl.put(key, &encoded)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
    } else if storage.get(&key)?.is_some() {
        // CREATE OR REPLACE without the option and no owner to keep: the
        // reader's rights again.
        let mut ddl = crate::storage::DdlBatch::new(storage);
        ddl.delete(key);
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
    }
    Ok(())
}

/// `ALTER VIEW view OWNER TO role` (also spelled `ALTER TABLE`). `owner` is
/// `None` for the bootstrap superuser. Only a superuser changes a view's
/// owner: Nano has no role membership, and the owner of an owner-rights view
/// decides which rows every reader of it sees.
pub(crate) fn change_owner(storage: &StorageEngine, view: &str, owner: Option<String>) -> Result<()> {
    let views = storage.view_catalog();
    if !views.view_exists(view)? {
        if storage.catalog().table_exists(view)? || storage.mv_catalog().view_exists(view).unwrap_or(false) {
            return Err(Error::query_execution(format!(
                "changing the owner of \"{view}\" is not supported: {OWNER_OF_A_VIEW_ONLY}"
            )));
        }
        return Err(Error::query_execution(format!("relation \"{view}\" does not exist")));
    }
    if !store::session_is_superuser(storage) {
        // "row-level security" in the text is what makes this SQLSTATE 42501.
        return Err(Error::ConstraintViolation(format!(
            "must be superuser to change the owner of view \"{view}\": its owner decides the row-level security of its readers"
        )));
    }
    let stored = views.get_view(view)?;
    let reader_rights = current_record(storage, &stored)?.is_none_or(|record| record.reader_rights);
    let key = view_key(view);
    if reader_rights && owner.is_none() {
        // The reader's rights and the bootstrap superuser: nothing to record.
        if storage.get(&key)?.is_some() {
            let mut ddl = crate::storage::DdlBatch::new(storage);
            ddl.delete(key);
            ddl.on_commit_engine(|s| s.bump_schema_generation());
            ddl.commit()?.wait_replicated();
        }
        return Ok(());
    }
    let record = ViewSecurity {
        owner,
        created_at: created_at(&stored),
        reader_rights,
    };
    let encoded = encode(&record)?;
    let mut ddl = crate::storage::DdlBatch::new(storage);
    ddl.put(key, &encoded)?;
    ddl.on_commit_engine(|s| s.bump_schema_generation());
    ddl.commit()?.wait_replicated();
    Ok(())
}

/// Forget the record of a view that was dropped.
pub(crate) fn forget(storage: &StorageEngine, view: &str) -> Result<()> {
    let key = view_key(view);
    if storage.get(&key)?.is_some() {
        let mut ddl = crate::storage::DdlBatch::new(storage);
        ddl.delete(key);
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
    }
    Ok(())
}

/// Carry the record of a view to the name it was moved to.
pub(crate) fn moved(storage: &StorageEngine, old: &str, new: &str) -> Result<()> {
    let old_key = view_key(old);
    let Some(bytes) = storage.get(&old_key)? else {
        return Ok(());
    };
    let mut ddl = crate::storage::DdlBatch::new(storage);
    ddl.put(view_key(new), &bytes)?;
    ddl.delete(old_key);
    ddl.on_commit_engine(|s| s.bump_schema_generation());
    ddl.commit()?.wait_replicated();
    Ok(())
}

/// Update `meta:viewsec:` owner references when a role is renamed.
pub(crate) fn rename_role(storage: &StorageEngine, old: &str, new: &str) -> Result<()> {
    let mut updates = Vec::new();
    for (name, bytes) in storage.meta_blobs_with_prefix(VIEW_PREFIX)? {
        let mut record = decode(&name, &bytes)?;
        if record.owner.as_deref() == Some(old) {
            record.owner = Some(new.to_string());
            updates.push((view_key(&name), encode(&record)?));
        }
    }
    if updates.is_empty() {
        return Ok(());
    }
    let mut ddl = crate::storage::DdlBatch::new(storage);
    for (key, encoded) in updates {
        ddl.put(key, &encoded)?;
    }
    ddl.on_commit_engine(|s| s.bump_schema_generation());
    ddl.commit()?.wait_replicated();
    Ok(())
}

/// Whose rights a view's tables are read with.
enum Rights {
    /// The reader's (`security_invoker = true`, the default).
    Reader,
    /// The view owner's; `None` is the bootstrap superuser.
    Owner(Option<String>),
}

/// Whose rights `view` is read with.
fn owner_rights(storage: &StorageEngine, view: &ViewMetadata) -> Result<Rights> {
    Ok(match current_record(storage, view)? {
        Some(record) if !record.reader_rights => Rights::Owner(record.owner),
        _ => Rights::Reader,
    })
}

/// The planned body of `view`, marked to be read with the owner's rights when
/// the view was created `WITH (security_invoker = false)`. Called where the
/// planner expands a view.
pub fn expanded_body(storage: &StorageEngine, view: &ViewMetadata, body: LogicalPlan) -> Result<LogicalPlan> {
    Ok(match owner_rights(storage, view)? {
        Rights::Owner(owner) => LogicalPlan::ViewAsOwner {
            input: Box::new(body),
            view: view.view_name.clone(),
            owner,
        },
        Rights::Reader => body,
    })
}

/// Does the database hold a view that is read with its owner's rights?
pub(crate) fn any_owner_rights_view(storage: &StorageEngine) -> Result<bool> {
    let views = storage.view_catalog();
    for (name, _) in storage.meta_blobs_with_prefix(VIEW_PREFIX)? {
        // A record whose view is gone, or was made again without the option,
        // is left for the next `DROP VIEW` of the name to remove.
        if views.view_exists(&name)? && matches!(owner_rights(storage, &views.get_view(&name)?)?, Rights::Owner(_)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The error for a plan that reached the executor with the view's body not
/// rewritten for its owner (SQLSTATE 0A000).
pub(crate) fn not_rewritten(view: &str) -> Error {
    Error::query_execution(format!(
        "reading view \"{view}\" (security_invoker = false) from this statement {}",
        super::UNSUPPORTED_MARKER
    ))
}

/// The statements a dump carries for the views with a record, per view: its
/// owner (`ALTER VIEW … OWNER TO`), then, for a view read with its owner's
/// rights, the view again with the option. They run after the views were
/// restored as written (with the reader's rights). The owner comes first:
/// the replacing `CREATE OR REPLACE` keeps it, so a restore that cannot set
/// it (the role does not exist there, or the restoring role is not a
/// superuser) fails before the view reads with any rights but the reader's.
pub fn dump_statements(storage: &StorageEngine) -> Result<Vec<(String, Vec<String>)>> {
    use crate::storage::dump::{sql_text, ViewDump};
    let views = storage.view_catalog();
    let mut out = Vec::new();
    let mut names: Vec<String> = storage
        .meta_blobs_with_prefix(VIEW_PREFIX)?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    names.sort();
    for name in names {
        if !views.view_exists(&name)? {
            continue;
        }
        let view = views.get_view(&name)?;
        let Some(record) = current_record(storage, &view)? else {
            continue;
        };
        let quoted = sql_text::quote_table_name(&name);
        let mut statements = Vec::new();
        if let Some(owner) = &record.owner {
            statements.push(format!(
                "ALTER VIEW {quoted} OWNER TO {};",
                super::dump::quote_ident(owner)
            ));
        }
        if record.reader_rights {
            if !statements.is_empty() {
                out.push((name, statements));
            }
            continue;
        }
        let plain = sql_text::view_ddl(&ViewDump {
            name: name.clone(),
            query_sql: view.query_sql,
        });
        let body = plain
            .strip_prefix(&format!("CREATE VIEW {quoted} AS "))
            .ok_or_else(|| Error::storage(format!("the definition of view \"{name}\" cannot be written to a dump")))?;
        statements.push(format!(
            "CREATE OR REPLACE VIEW {quoted} WITH (security_invoker = false) AS {body}"
        ));
        out.push((name, statements));
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn option_of(sql: &str) -> Result<Option<bool>> {
        let sqlparser::ast::Statement::CreateView { options, .. } = crate::sql::Parser::new().parse_one(sql).unwrap()
        else {
            panic!("{sql}: not a CREATE VIEW");
        };
        security_invoker_option(&options)
    }

    #[test]
    fn the_option_is_read_in_every_spelling() {
        assert_eq!(option_of("CREATE VIEW v AS SELECT 1").unwrap(), None);
        assert_eq!(
            option_of("CREATE VIEW v WITH (security_invoker = true) AS SELECT 1").unwrap(),
            Some(true)
        );
        assert_eq!(
            option_of("CREATE VIEW v WITH (security_invoker = 'on') AS SELECT 1").unwrap(),
            Some(true)
        );
        assert_eq!(
            option_of("CREATE VIEW v WITH (SECURITY_INVOKER = false) AS SELECT 1").unwrap(),
            Some(false)
        );
        assert_eq!(
            option_of("CREATE VIEW v WITH (security_invoker = off) AS SELECT 1").unwrap(),
            Some(false)
        );
        let e = option_of("CREATE VIEW v WITH (security_invoker = maybe) AS SELECT 1")
            .unwrap_err()
            .to_string();
        assert!(e.contains("security_invoker"), "{e}");
    }

    #[test]
    fn a_view_record_round_trips_and_another_format_is_an_error() {
        let record = ViewSecurity {
            owner: Some("alice".to_string()),
            created_at: 42,
            reader_rights: false,
        };
        let mut bytes = encode(&record).unwrap();
        assert_eq!(decode("v", &bytes).unwrap(), record);
        bytes[4] = 9;
        assert!(decode("v", &bytes)
            .unwrap_err()
            .to_string()
            .contains("format version 9"));
        assert!(decode("v", b"junk").is_err());
    }
}
