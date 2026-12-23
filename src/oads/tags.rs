#![forbid(unsafe_code)]
//! `N-L11` Immutable named snapshot tags (`CREATE TAG` / `DROP TAG` / `SHOW TAGS` / `AS OF TAG`).
//!
//! Non-tag queries pay only a single relaxed atomic load (`has_tags()`).

use std::sync::atomic::{AtomicUsize, Ordering};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use super::core::error::OadsError;
use super::util::{current_scn, current_unix_secs, is_safe_ident, kv_delete, kv_load_prefix_json, kv_put_json};
use crate::storage::StorageEngine;
use crate::{EmbeddedDatabase, Tuple, Value};

const TAG_PREFIX: &str = "oads:tag:";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TagRecord {
    pub name: String,
    pub branch: String,
    pub scn: u64,
    pub created_at_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateTagRequest {
    pub name: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub scn: Option<u64>,
}

fn default_main() -> String {
    "main".to_string()
}

pub struct TagStore {
    tags: DashMap<String, TagRecord>,
    tag_count: AtomicUsize,
}

impl Default for TagStore {
    fn default() -> Self {
        Self::new()
    }
}

impl TagStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            tags: DashMap::new(),
            tag_count: AtomicUsize::new(0),
        }
    }

    pub fn load_from_storage(&self, storage: &StorageEngine) -> Result<(), OadsError> {
        let mut count = 0usize;
        for (_, rec) in kv_load_prefix_json::<TagRecord>(storage, TAG_PREFIX)? {
            self.tags.insert(rec.name.clone(), rec);
            count = count.saturating_add(1);
        }
        self.tag_count.store(count, Ordering::Release);
        Ok(())
    }

    #[inline]
    #[must_use]
    pub fn has_tags(&self) -> bool {
        self.tag_count.load(Ordering::Relaxed) > 0
    }

    pub fn create_tag(&self, db: &EmbeddedDatabase, req: CreateTagRequest) -> Result<TagRecord, OadsError> {
        let name = req.name.trim().to_string();
        if !is_safe_ident(&name) {
            return Err(OadsError::InvalidSyntax(format!("invalid tag name '{name}'")));
        }
        if self.tags.contains_key(&name) {
            return Err(OadsError::MergeConflict(format!(
                "immutable tag '{name}' already exists"
            )));
        }
        if req.branch != "main" && db.storage.resolve_active_branch(&req.branch).is_err() {
            return Err(OadsError::SnapshotNotFound(format!(
                "branch '{}' is not active",
                req.branch
            )));
        }
        let scn = req.scn.unwrap_or_else(|| current_scn(db));
        let rec = TagRecord {
            name: name.clone(),
            branch: req.branch,
            scn,
            created_at_secs: current_unix_secs(),
        };
        kv_put_json(&db.storage, &format!("{TAG_PREFIX}{name}"), &rec)?;
        self.tags.insert(name, rec.clone());
        self.tag_count.fetch_add(1, Ordering::Release);
        Ok(rec)
    }

    pub fn drop_tag(&self, storage: &StorageEngine, name: &str, if_exists: bool) -> Result<bool, OadsError> {
        if self.tags.remove(name).is_some() {
            kv_delete(storage, &format!("{TAG_PREFIX}{name}"))?;
            self.tag_count.store(self.tags.len(), Ordering::Release);
            Ok(true)
        } else if if_exists {
            Ok(false)
        } else {
            Err(OadsError::SnapshotNotFound(format!("tag '{name}' not found")))
        }
    }

    #[must_use]
    pub fn get_tag(&self, name: &str) -> Option<TagRecord> {
        self.tags.get(name).map(|e| e.value().clone())
    }

    #[must_use]
    pub fn list_tags(&self) -> Vec<TagRecord> {
        let mut out: Vec<TagRecord> = self.tags.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }
}

/// Fast zero-allocation rewrite of `AS OF TAG <name>` to `AS OF TRANSACTION <scn>`.
/// Returns `Ok(None)` when the store is empty or `sql` does not mention `AS OF TAG`.
pub fn rewrite_as_of_tag(store: &TagStore, sql: &str) -> Result<Option<String>, OadsError> {
    if !store.has_tags() {
        return Ok(None);
    }
    let upper = sql.to_ascii_uppercase();
    let Some(pos) = find_as_of_tag(&upper) else {
        return Ok(None);
    };
    let (start, after_kw) = pos;
    let rest = sql.get(after_kw..).unwrap_or("");
    let leading_ws = rest.len().saturating_sub(rest.trim_start().len());
    let trimmed = rest.trim_start();
    let (raw_tag, consumed) = if let Some(inner) = trimmed.strip_prefix('\'') {
        let Some(end_q) = inner.find('\'') else {
            return Err(OadsError::InvalidSyntax("unterminated tag literal in AS OF TAG".into()));
        };
        (inner.get(..end_q).unwrap_or(""), end_q.saturating_add(2))
    } else {
        let end_tok = trimmed
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.')))
            .unwrap_or(trimmed.len());
        (trimmed.get(..end_tok).unwrap_or(""), end_tok)
    };
    if raw_tag.is_empty() {
        return Err(OadsError::InvalidSyntax("missing tag name after AS OF TAG".into()));
    }
    let Some(rec) = store.get_tag(raw_tag) else {
        return Err(OadsError::SnapshotNotFound(format!("tag '{raw_tag}' not found")));
    };
    let prefix = sql.get(..start).unwrap_or("");
    let suffix = sql
        .get(after_kw.saturating_add(leading_ws).saturating_add(consumed)..)
        .unwrap_or("");
    Ok(Some(format!("{prefix}AS OF TRANSACTION {}{suffix}", rec.scn)))
}

fn find_as_of_tag(upper: &str) -> Option<(usize, usize)> {
    let mut search_from = 0usize;
    while let Some(rel) = upper.get(search_from..).and_then(|s| s.find("AS ")) {
        let idx = search_from.saturating_add(rel);
        let tail = upper.get(idx..).unwrap_or("");
        let mut cursor = 2usize; // after "AS"
        let ws1 = tail
            .get(cursor..)
            .map(|s| s.len().saturating_sub(s.trim_start().len()))
            .unwrap_or(0);
        if ws1 > 0 {
            cursor = cursor.saturating_add(ws1);
            if tail.get(cursor..).is_some_and(|s| s.starts_with("OF")) {
                cursor = cursor.saturating_add(2);
                let ws2 = tail
                    .get(cursor..)
                    .map(|s| s.len().saturating_sub(s.trim_start().len()))
                    .unwrap_or(0);
                if ws2 > 0 {
                    cursor = cursor.saturating_add(ws2);
                    if tail.get(cursor..).is_some_and(|s| s.starts_with("TAG")) {
                        let end = cursor.saturating_add(3);
                        let next_ok = tail
                            .get(end..)
                            .and_then(|s| s.chars().next())
                            .is_some_and(char::is_whitespace);
                        if next_ok {
                            return Some((idx, idx.saturating_add(end)));
                        }
                    }
                }
            }
        }
        search_from = idx.saturating_add(3);
    }
    None
}

/// Parse and execute `CREATE TAG`, `DROP TAG`, and `SHOW TAGS`.
pub fn try_execute_sql(db: &EmbeddedDatabase, sql: &str) -> Option<crate::Result<(Vec<String>, Vec<Tuple>)>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper == "SHOW TAGS" {
        let rows = db
            .oads_runtime
            .tags
            .list_tags()
            .into_iter()
            .map(|t| Tuple {
                values: vec![
                    Value::String(t.name),
                    Value::String(t.branch),
                    Value::Int8(t.scn as i64),
                ],
                row_id: None,
                branch_id: None,
            })
            .collect();
        return Some(Ok((vec!["name".into(), "branch".into(), "scn".into()], rows)));
    }
    if upper.starts_with("CREATE TAG ") {
        let toks: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        let name = toks.get(2).copied().unwrap_or("").trim_matches('\'').to_string();
        let branch = toks
            .iter()
            .position(|w| w.eq_ignore_ascii_case("FROM"))
            .and_then(|i| toks.get(i + 1))
            .copied()
            .unwrap_or("main")
            .trim_matches('\'')
            .to_string();
        let scn = toks
            .iter()
            .position(|w| w.eq_ignore_ascii_case("SCN"))
            .and_then(|i| toks.get(i + 1))
            .and_then(|s| s.parse::<u64>().ok());
        return Some(
            db.oads_runtime
                .tags
                .create_tag(db, CreateTagRequest { name, branch, scn })
                .map(|t| {
                    (
                        vec!["name".into(), "branch".into(), "scn".into()],
                        vec![Tuple {
                            values: vec![
                                Value::String(t.name),
                                Value::String(t.branch),
                                Value::Int8(t.scn as i64),
                            ],
                            row_id: None,
                            branch_id: None,
                        }],
                    )
                })
                .map_err(crate::Error::from),
        );
    }
    if upper.starts_with("DROP TAG ") {
        let toks: Vec<&str> = trimmed.split_ascii_whitespace().collect();
        let if_exists = toks.get(2).is_some_and(|w| w.eq_ignore_ascii_case("IF"))
            && toks.get(3).is_some_and(|w| w.eq_ignore_ascii_case("EXISTS"));
        let name_idx = if if_exists { 4 } else { 2 };
        let name = toks.get(name_idx).copied().unwrap_or("").trim_matches('\'');
        return Some(
            db.oads_runtime
                .tags
                .drop_tag(&db.storage, name, if_exists)
                .map(|dropped| {
                    (
                        vec!["name".into(), "dropped".into()],
                        vec![Tuple {
                            values: vec![Value::String(name.to_string()), Value::Boolean(dropped)],
                            row_id: None,
                            branch_id: None,
                        }],
                    )
                })
                .map_err(crate::Error::from),
        );
    }
    None
}
