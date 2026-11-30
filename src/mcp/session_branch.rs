//! Governed agent session branches (`session_open`, `session_diff`,
//! `session_merge`, `session_close`, and `session_branch = "auto"`).
//!
//! Each agent session can isolate its reads and writes in a labelled, expiring
//! `_mcp_<role>_<id>` branch. Merging back into the parent requires:
//! 1. The `"branch"` statement class in the session's `StatementPolicy`;
//! 2. Zero three-way conflicts (conflicts are reported explicitly, never
//!    silently resolved);
//! 3. Object privileges (`INSERT`, `UPDATE`, `DELETE`, or schema `CREATE` for
//!    newly created tables) held by the session's role on the parent branch.

use serde::Deserialize;
use serde_json::{json, Value as JsonValue};

use crate::storage::branch_diff::BranchChangeKind;
use crate::storage::{
    BranchOptions, BranchState, MergeStrategy, BRANCH_CREATED_AT_UNIX_MS, BRANCH_EXPIRES_AT_UNIX_MS, BRANCH_LABEL,
};
use crate::{EmbeddedDatabase, Value};

use super::governed::{self, GovError};
use super::principal::McpSession;
use super::tools::ToolOutcome;

pub const META_MCP_ROLE: &str = "mcp_role";
pub const META_MCP_SESSION: &str = "mcp_session";
pub const META_MCP_PARENT: &str = "mcp_parent";

/// Default TTL of a governed session branch when none is supplied (1 hour).
pub const DEFAULT_SESSION_BRANCH_TTL_MS: u64 = 3_600_000;

/// Metadata of the branch currently bound to an `McpSession`.
#[derive(Debug, Clone)]
pub struct SessionBranchInfo {
    pub branch: String,
    pub parent: String,
    pub label: String,
    pub expires_at_unix_ms: Option<i64>,
}

#[derive(Debug, Deserialize, Default)]
struct SessionOpenInput {
    #[serde(default = "default_parent")]
    from_branch: String,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    expires_in_secs: Option<u64>,
    #[serde(default)]
    expires_in_ms: Option<u64>,
}

#[derive(Debug, Deserialize, Default)]
struct SessionDiffInput {
    #[serde(default)]
    table: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct SessionMergeInput {
    #[serde(default)]
    dry_run: bool,
}

#[derive(Debug, Deserialize)]
struct SessionCloseInput {
    #[serde(default = "default_true")]
    drop: bool,
}

impl Default for SessionCloseInput {
    fn default() -> Self {
        Self { drop: true }
    }
}

fn default_parent() -> String {
    "main".to_string()
}

fn default_true() -> bool {
    true
}

/// Drop any `_mcp_*` branches whose expiry timestamp has passed, freeing their
/// per-role quota slots.
pub fn sweep_expired_mcp_branches(db: &EmbeddedDatabase) {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let Ok(branches) = db.storage.list_branches() else {
        return;
    };
    for meta in branches {
        if meta.name.starts_with("_mcp_") && meta.state == BranchState::Active && meta.is_expired_at(now_ms) {
            let _ = db.storage.drop_branch(&meta.name, true);
        }
    }
}

fn count_live_branches_for_role(db: &EmbeddedDatabase, role: &str) -> usize {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let Ok(branches) = db.storage.list_branches() else {
        return 0;
    };
    branches
        .into_iter()
        .filter(|meta| {
            meta.state == BranchState::Active
                && !meta.is_expired_at(now_ms)
                && meta
                    .options
                    .metadata
                    .get(META_MCP_ROLE)
                    .is_some_and(|r| r.eq_ignore_ascii_case(role))
        })
        .count()
}

fn sanitize_role_fragment(role: &str) -> String {
    let clean: String = role
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(16)
        .collect::<String>()
        .to_ascii_lowercase();
    if clean.is_empty() {
        "session".to_string()
    } else {
        clean
    }
}

/// Open a governed `_mcp_...` branch for `session` (called by `session_open` or
/// automatically when `session_branch = "auto"`).
pub fn open_for_session(db: &EmbeddedDatabase, session: &McpSession, args: JsonValue) -> ToolOutcome {
    let input: SessionOpenInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let parent = match governed::branch_ident(&input.from_branch) {
        Ok(b) => b,
        Err(e) => return governed::refusal(&e),
    };

    if let Some(existing) = session.active_branch_info() {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let still_valid = db
            .storage
            .get_branch(&existing.branch)
            .is_ok_and(|m| m.state == BranchState::Active && !m.is_expired_at(now_ms));
        if still_valid {
            return ToolOutcome::ok(json!({
                "branch": existing.branch,
                "parent": existing.parent,
                "label": existing.label,
                "expires_at_unix_ms": existing.expires_at_unix_ms,
                "reused": true,
            }));
        }
        session.clear_active_branch(Some(db));
    }

    sweep_expired_mcp_branches(db);

    let role_name = session.role().unwrap_or("embedded");
    if let Some(max_live) = session.branch_quotas().max_branches_per_role {
        let live = count_live_branches_for_role(db, role_name);
        if live >= max_live {
            return governed::envelope(
                "branch_limit",
                "53400",
                "maximum live session branches for this role reached; close or merge an open session branch first",
                &format!("role {role_name} already has {live}/{max_live} live session branches"),
            );
        }
    }

    let short_uuid: String = uuid::Uuid::new_v4().simple().to_string().chars().take(10).collect();
    let branch_name = format!("_mcp_{}_{}", sanitize_role_fragment(role_name), short_uuid);
    let now_ms = chrono::Utc::now().timestamp_millis();
    let ttl_ms = input
        .expires_in_ms
        .or_else(|| input.expires_in_secs.map(|s| s.saturating_mul(1_000)))
        .or(session.branch_quotas().session_branch_ttl_ms)
        .unwrap_or(DEFAULT_SESSION_BRANCH_TTL_MS);
    let expires_at_ms = now_ms.saturating_add(i64::try_from(ttl_ms).unwrap_or(i64::MAX / 2));

    let label = input
        .label
        .unwrap_or_else(|| format!("mcp session {} ({role_name})", session.id()));

    let mut options = BranchOptions::default();
    options
        .metadata
        .insert(BRANCH_CREATED_AT_UNIX_MS.to_string(), now_ms.to_string());
    options
        .metadata
        .insert(BRANCH_EXPIRES_AT_UNIX_MS.to_string(), expires_at_ms.to_string());
    options.metadata.insert(BRANCH_LABEL.to_string(), label.clone());
    options
        .metadata
        .insert(META_MCP_ROLE.to_string(), role_name.to_string());
    options
        .metadata
        .insert(META_MCP_SESSION.to_string(), session.id().to_string());
    options.metadata.insert(META_MCP_PARENT.to_string(), parent.clone());

    if let Err(e) = db.storage.create_branch(&branch_name, Some(&parent), options) {
        return governed::engine_error("session_open failed", &e);
    }

    let info = SessionBranchInfo {
        branch: branch_name.clone(),
        parent: parent.clone(),
        label: label.clone(),
        expires_at_unix_ms: Some(expires_at_ms),
    };
    if let Err(e) = session.set_active_branch(db, info) {
        let _ = db.storage.drop_branch(&branch_name, true);
        return governed::engine_error("session_open bind failed", &e);
    }

    ToolOutcome::ok(json!({
        "branch": branch_name,
        "parent": parent,
        "label": label,
        "expires_at_unix_ms": expires_at_ms,
        "reused": false,
    }))
}

/// Inspect changes made on `session`'s active branch against its parent.
pub fn diff_for_session(db: &EmbeddedDatabase, session: &McpSession, args: JsonValue) -> ToolOutcome {
    let input: SessionDiffInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if let Some(tbl) = &input.table {
        if let Err(e) = governed::quote_ident(tbl) {
            return governed::refusal(&e);
        }
    }
    let Some(info) = session.active_branch_info() else {
        return governed::refusal(&GovError {
            code: "no_session_branch",
            sqlstate: "55000",
            message: "no governed session branch is open; call session_open first".into(),
        });
    };
    if let Err(outcome) = check_branch_not_expired(db, session, &info) {
        return outcome;
    }

    let mut comparison = match db
        .storage
        .compare_branches(&info.branch, &info.parent, input.table.as_deref())
    {
        Ok(c) => c,
        Err(e) => return governed::engine_error("session_diff failed", &e),
    };

    // Hide internal MCP storage tables unless explicitly requested, and for a
    // role-bound session hide tables the role holds no privilege on.
    let explicit_table = input.table.is_some();
    comparison.tables.retain(|t| {
        if !explicit_table && t.table.starts_with("_helios_mcp_") {
            return false;
        }
        if session.role().is_some() {
            return role_has_any_table_privilege(db, session, &info.branch, &t.table);
        }
        true
    });

    // Also include newly created tables on the session branch that do not yet
    // exist on main (which `compare_branches` over main tables does not list).
    let branch_only_tables = newly_created_tables_on_branch(db, &info.branch, &info.parent);
    let mut payload = crate::sql::branch_diff_functions::diff_json(&comparison);
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("branch".into(), json!(info.branch));
        obj.insert("parent".into(), json!(info.parent));
        if !branch_only_tables.is_empty() {
            obj.insert("created_tables".into(), json!(branch_only_tables));
        }
    }
    ToolOutcome::ok(payload)
}

/// Merge `session`'s active branch into its parent after checking `"branch"`
/// statement-class policy, conflicts, branch size quota, and object privileges.
pub fn merge_for_session(db: &EmbeddedDatabase, session: &McpSession, args: JsonValue) -> ToolOutcome {
    let input: SessionMergeInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    if !session.policy().allows_class("branch") {
        return governed::refusal(&GovError {
            code: "class_refused",
            sqlstate: "42501",
            message: "statement class not allowed for this role".into(),
        });
    }
    let Some(info) = session.active_branch_info() else {
        return governed::refusal(&GovError {
            code: "no_session_branch",
            sqlstate: "55000",
            message: "no governed session branch is open; call session_open first".into(),
        });
    };
    if let Err(outcome) = check_branch_not_expired(db, session, &info) {
        return outcome;
    }

    if let Some(max_bytes) = session.branch_quotas().max_branch_bytes {
        if let Ok(meta) = db.storage.get_branch(&info.branch) {
            if meta.stats.storage_bytes > max_bytes {
                return governed::envelope(
                    "branch_quota_exceeded",
                    "53400",
                    "session branch exceeds maximum allowed byte quota",
                    &format!(
                        "branch {} uses {} bytes (limit {max_bytes})",
                        info.branch, meta.stats.storage_bytes
                    ),
                );
            }
        }
    }

    let comparison = match db.storage.compare_branches(&info.branch, &info.parent, None) {
        Ok(c) => c,
        Err(e) => return governed::engine_error("session_merge diff failed", &e),
    };

    if !comparison.three_way {
        return governed::envelope(
            "merge_conflict",
            "55000",
            "cannot verify conflict-free merge when snapshot history is disabled",
            &format!(
                "three-way comparison unavailable for {} -> {}",
                info.branch, info.parent
            ),
        );
    }

    let conflict_count = comparison.conflict_count();
    if conflict_count > 0 {
        let mut conflict_tables: Vec<JsonValue> = Vec::new();
        for table in &comparison.tables {
            let table_conflicts = table.rows.iter().filter(|r| r.conflict == Some(true)).count();
            if table_conflicts > 0 {
                let visible = session
                    .role()
                    .is_none_or(|_| role_has_any_table_privilege(db, session, &info.parent, &table.table));
                if visible {
                    conflict_tables.push(json!({
                        "table": table.table,
                        "conflicting_rows": table_conflicts,
                    }));
                }
            }
        }
        return governed::envelope_with_extra(
            "merge_conflict",
            "40001",
            "session branch has conflicting changes on parent; inspect with session_diff",
            &format!(
                "branch {} has {conflict_count} conflicting row(s) against {}",
                info.branch, info.parent
            ),
            json!({
                "conflict_count": conflict_count,
                "conflicts": conflict_tables,
            }),
        );
    }

    if session.role().is_some() {
        if let Err(denied) = verify_merge_privileges(db, session, &info.branch, &info.parent, &comparison) {
            return denied;
        }
    }

    if input.dry_run {
        return ToolOutcome::ok(crate::sql::branch_diff_functions::diff_json(&comparison));
    }

    // Unbind session from the closing branch before draining & merging it.
    session.clear_active_branch(Some(db));

    match db.merge_branch_into_with(&info.branch, &info.parent, MergeStrategy::Manual) {
        Ok(result) => ToolOutcome::ok(json!({
            "branch": info.branch,
            "into": info.parent,
            "merged": result.completed,
            "merged_keys": result.merged_keys,
        })),
        Err(e) => governed::engine_error("session_merge failed", &e),
    }
}

/// Close `session`'s active branch, dropping it by default (or detaching and
/// leaving it to expire when `drop = false`).
pub fn close_for_session(db: &EmbeddedDatabase, session: &McpSession, args: JsonValue) -> ToolOutcome {
    let input: SessionCloseInput = match serde_json::from_value(args) {
        Ok(v) => v,
        Err(e) => return ToolOutcome::err(format!("invalid arguments: {e}")),
    };
    let Some(info) = session.active_branch_info() else {
        return ToolOutcome::ok(json!({
            "closed": true,
            "had_active_branch": false,
        }));
    };
    session.clear_active_branch(Some(db));

    let mut dropped = false;
    if input.drop {
        if let Ok(meta) = db.storage.get_branch(&info.branch) {
            if meta.state == BranchState::Active {
                if let Err(e) = db.storage.drop_branch(&info.branch, true) {
                    return governed::engine_error("session_close drop failed", &e);
                }
                dropped = true;
            }
        }
    }

    ToolOutcome::ok(json!({
        "branch": info.branch,
        "closed": true,
        "dropped": dropped,
    }))
}

fn check_branch_not_expired(
    db: &EmbeddedDatabase,
    session: &McpSession,
    info: &SessionBranchInfo,
) -> Result<(), ToolOutcome> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    match db.storage.get_branch(&info.branch) {
        Ok(meta) if meta.state == BranchState::Active && !meta.is_expired_at(now_ms) => Ok(()),
        Ok(meta) if meta.is_expired_at(now_ms) => {
            session.clear_active_branch(Some(db));
            let _ = db.storage.drop_branch(&info.branch, true);
            Err(governed::envelope(
                "branch_expired",
                "55000",
                "session branch has expired",
                &format!("session branch {} expired", info.branch),
            ))
        }
        _ => {
            session.clear_active_branch(Some(db));
            Err(governed::envelope(
                "no_session_branch",
                "55000",
                "session branch is no longer active",
                &format!("session branch {} is no longer active", info.branch),
            ))
        }
    }
}

fn newly_created_tables_on_branch(db: &EmbeddedDatabase, branch: &str, parent: &str) -> Vec<String> {
    let parent_tables = db
        .with_request_branch_scope(parent, || db.storage.catalog().list_tables())
        .unwrap_or_default();
    let branch_tables = db
        .with_request_branch_scope(branch, || db.storage.catalog().list_tables())
        .unwrap_or_default();
    branch_tables
        .into_iter()
        .filter(|t| {
            !crate::storage::internal_relations::is_hidden_storage_table(t)
                && !t.starts_with("_helios_mcp_")
                && !parent_tables.contains(t)
        })
        .collect()
}

fn verify_merge_privileges(
    db: &EmbeddedDatabase,
    session: &McpSession,
    branch: &str,
    parent: &str,
    comparison: &crate::storage::branch_diff::BranchComparison,
) -> Result<(), ToolOutcome> {
    // Check newly created tables require CREATE on schema public.
    let created = newly_created_tables_on_branch(db, branch, parent);
    if !created.is_empty() && !role_has_schema_create(db, session, parent) {
        return Err(governed::envelope(
            "permission_or_missing",
            "42501",
            "permission denied or object does not exist",
            &format!("role lacks CREATE on schema public for new tables {created:?}"),
        ));
    }

    for table in &comparison.tables {
        let mut needs_insert = false;
        let mut needs_update = false;
        let mut needs_delete = false;
        for row in &table.rows {
            match row.kind {
                BranchChangeKind::Insert => needs_insert = true,
                BranchChangeKind::Update => needs_update = true,
                BranchChangeKind::Delete => needs_delete = true,
            }
        }
        for (needed, priv_name) in [
            (needs_insert, "INSERT"),
            (needs_update, "UPDATE"),
            (needs_delete, "DELETE"),
        ] {
            if needed && !role_has_table_privilege(db, session, parent, &table.table, priv_name) {
                return Err(governed::envelope(
                    "permission_or_missing",
                    "42501",
                    "permission denied or object does not exist",
                    &format!("role lacks {priv_name} on table {}", table.table),
                ));
            }
        }
    }
    Ok(())
}

fn role_has_any_table_privilege(db: &EmbeddedDatabase, session: &McpSession, branch: &str, table: &str) -> bool {
    let Ok(quoted) = governed::quote_ident(table) else {
        return false;
    };
    let sql = "SELECT has_table_privilege($1, 'SELECT,INSERT,UPDATE,DELETE') \
               OR has_any_column_privilege($1, 'SELECT,INSERT,UPDATE')";
    session
        .query_params_on_branch(db, branch, sql, &[Value::String(quoted)])
        .ok()
        .and_then(|rows| rows.first().and_then(|t| t.values.first()).cloned())
        .is_some_and(|v| matches!(v, Value::Boolean(true)))
}

fn role_has_table_privilege(
    db: &EmbeddedDatabase,
    session: &McpSession,
    branch: &str,
    table: &str,
    priv_name: &str,
) -> bool {
    let Ok(quoted) = governed::quote_ident(table) else {
        return false;
    };
    let sql = "SELECT has_table_privilege($1, $2)";
    session
        .query_params_on_branch(
            db,
            branch,
            sql,
            &[Value::String(quoted), Value::String(priv_name.to_string())],
        )
        .ok()
        .and_then(|rows| rows.first().and_then(|t| t.values.first()).cloned())
        .is_some_and(|v| matches!(v, Value::Boolean(true)))
}

fn role_has_schema_create(db: &EmbeddedDatabase, session: &McpSession, branch: &str) -> bool {
    let sql = "SELECT has_schema_privilege('public', 'CREATE')";
    session
        .query_params_on_branch(db, branch, sql, &[])
        .ok()
        .and_then(|rows| rows.first().and_then(|t| t.values.first()).cloned())
        .is_some_and(|v| matches!(v, Value::Boolean(true)))
}
