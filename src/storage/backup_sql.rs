//! SQL statement dispatch for online `BACKUP DATABASE`, `RESTORE DATABASE`,
//! `COMPACT HISTORY`, `SHOW history_horizon`, per-table `history_retention`,
//! and envelope key rotation (`ALTER SYSTEM ROTATE KEY ENCRYPTION KEY` / `DATA KEY`).

use std::collections::HashMap;
use std::path::PathBuf;

use super::backup::{
    delete_confined_backup_file, execute_online_backup, execute_online_restore, read_confined_backup_chunk_hex,
    write_confined_backup_chunk_hex, OnlineBackupOptions, OnlineRestoreOptions,
};
use super::engine::StorageEngine;
use crate::config::KeySource;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

fn enforce_admin(storage: &StorageEngine, action: &str) -> Result<()> {
    crate::admin::require_admin_for_statement(
        action,
        |role| matches!(storage.catalog().get_role(role), Ok(Some(record)) if record.rolsuper),
    )?;
    if let Some(gate) = crate::privileges::gate::Gate::current(storage)? {
        if !gate.is_superuser() {
            return Err(crate::privileges::gate::denied_to(&format!(
                "{action}: must be superuser"
            )));
        }
    }
    Ok(())
}

#[inline]
fn starts_with_ascii_icase(s: &str, prefix: &[u8]) -> bool {
    s.as_bytes()
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

#[inline]
fn contains_ascii_icase(s: &str, needle: &[u8]) -> bool {
    !needle.is_empty()
        && s.as_bytes()
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Fast prefix check before normalizing or parsing `sql`.
pub fn might_be_backup_or_rotation_sql(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    if trimmed.len() < 4 {
        return false;
    }
    starts_with_ascii_icase(trimmed, b"BACKUP ")
        || starts_with_ascii_icase(trimmed, b"RESTORE ")
        || starts_with_ascii_icase(trimmed, b"COMPACT ")
        || starts_with_ascii_icase(trimmed, b"SHOW HISTORY_HORIZON")
        || (starts_with_ascii_icase(trimmed, b"ALTER SYSTEM") && contains_ascii_icase(trimmed, b"ROTATE "))
        || (starts_with_ascii_icase(trimmed, b"ALTER TABLE") && contains_ascii_icase(trimmed, b"history_retention"))
}

/// True when `sql` is a backup / key-rotation / history-budget statement handled by [`try_execute_sql`].
pub fn is_backup_or_rotation_statement(sql: &str) -> bool {
    if !might_be_backup_or_rotation_sql(sql) {
        return false;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim();
    trimmed.eq_ignore_ascii_case("SHOW HISTORY_HORIZON")
        || strip_kw_prefix(trimmed, "COMPACT HISTORY").is_some()
        || strip_kw_prefix(trimmed, "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY").is_some()
        || strip_kw_prefix(trimmed, "ALTER SYSTEM ROTATE DATA KEY").is_some()
        || strip_kw_prefix(trimmed, "BACKUP STREAM").is_some()
        || strip_kw_prefix(trimmed, "BACKUP DATABASE").is_some()
        || strip_kw_prefix(trimmed, "RESTORE DATABASE").is_some()
        || (strip_kw_prefix(trimmed, "ALTER TABLE").is_some()
            && trimmed.to_ascii_lowercase().contains("history_retention"))
}

/// Try to execute a backup / key-rotation / history-budget SQL statement.
/// Returns `Ok(None)` when `sql` is not one of these statements so the regular SQL planner handles it.
pub fn try_execute_sql(db: &EmbeddedDatabase, sql: &str) -> Result<Option<(Schema, Vec<Tuple>)>> {
    if !might_be_backup_or_rotation_sql(sql) {
        return Ok(None);
    }
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();

    if upper == "SHOW HISTORY_HORIZON" {
        let horizon = db.storage.version_gc().history_horizon();
        let schema = Schema::new(vec![Column::new("history_horizon", DataType::Text)]);
        let rows = vec![Tuple::new(vec![Value::String(horizon.to_string())])];
        return Ok(Some((schema, rows)));
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "COMPACT HISTORY") {
        enforce_admin(&db.storage, "COMPACT HISTORY")?;
        let table_opt = {
            let t = rest.trim().trim_matches('"');
            (!t.is_empty()).then_some(t)
        };
        if let Some(tbl) = table_opt {
            if !db.storage.catalog().table_exists(tbl)? {
                return Err(Error::query_execution(format!("Table '{tbl}' does not exist")));
            }
        }
        let stats = db.storage.version_gc().compact_history(table_opt)?;
        let schema = Schema::new(vec![
            Column::new("tables_compacted", DataType::Int8),
            Column::new("bytes_before", DataType::Int8),
            Column::new("bytes_after", DataType::Int8),
        ]);
        let rows = vec![Tuple::new(vec![
            Value::Int8(stats.tables_compacted as i64),
            Value::Int8(stats.bytes_before as i64),
            Value::Int8(stats.bytes_after as i64),
        ])];
        return Ok(Some((schema, rows)));
    }

    if upper.starts_with("ALTER TABLE ") && trimmed.to_ascii_lowercase().contains("history_retention") {
        if let Some(res) = try_alter_table_history_retention(db, trimmed)? {
            return Ok(Some(res));
        }
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY") {
        enforce_admin(&db.storage, "ALTER SYSTEM ROTATE KEY ENCRYPTION KEY")?;
        return handle_rotate_kek(db, rest).map(Some);
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "ALTER SYSTEM ROTATE DATA KEY") {
        enforce_admin(&db.storage, "ALTER SYSTEM ROTATE DATA KEY")?;
        return handle_rotate_dek(db, rest).map(Some);
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "BACKUP STREAM") {
        enforce_admin(&db.storage, "BACKUP STREAM")?;
        return handle_backup_stream(db, rest).map(Some);
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "BACKUP DATABASE") {
        enforce_admin(&db.storage, "BACKUP DATABASE")?;
        return handle_backup_database(db, rest).map(Some);
    }

    if let Some(rest) = strip_kw_prefix(trimmed, "RESTORE DATABASE") {
        enforce_admin(&db.storage, "RESTORE DATABASE")?;
        return handle_restore_database(db, rest).map(Some);
    }

    Ok(None)
}

fn strip_kw_prefix<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    if s.len() < kw.len() {
        return None;
    }
    let head = s.get(..kw.len())?;
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    let tail = s.get(kw.len()..)?;
    if tail.is_empty() || tail.starts_with(char::is_whitespace) {
        Some(tail.trim_start())
    } else {
        None
    }
}

fn take_single_quoted(input: &str) -> Result<(String, &str)> {
    let s = input.trim_start();
    let Some(after_open) = s.strip_prefix('\'') else {
        return Err(Error::query_execution(format!(
            "expected single-quoted string literal near '{s}'"
        )));
    };
    let mut out = String::new();
    let mut chars = after_open.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if chars.peek().is_some_and(|&(_, next)| next == '\'') {
                let _ = chars.next();
                out.push('\'');
            } else {
                let rest = after_open.get(idx + 1..).unwrap_or("");
                return Ok((out, rest.trim_start()));
            }
        } else {
            out.push(ch);
        }
    }
    Err(Error::query_execution("unterminated string literal"))
}

fn parse_with_options(input: &str) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    let s = input.trim();
    if s.is_empty() {
        return Ok(map);
    }
    let Some(after_with) = strip_kw_prefix(s, "WITH") else {
        return Err(Error::query_execution(format!(
            "unexpected clause '{s}' (expected WITH (...))"
        )));
    };
    let body = after_with
        .trim()
        .strip_prefix('(')
        .and_then(|b| b.strip_suffix(')'))
        .ok_or_else(|| Error::query_execution("WITH clause must be enclosed in parentheses: WITH (...)"))?;

    let mut rem = body.trim();
    while !rem.is_empty() {
        if let Some(comma_stripped) = rem.strip_prefix(',') {
            rem = comma_stripped.trim();
            if rem.is_empty() {
                break;
            }
        }
        // Key name up to `=`, `,`, or whitespace
        let end_key = rem
            .find(|c: char| c == '=' || c == ',' || c.is_whitespace())
            .unwrap_or(rem.len());
        let key = rem.get(..end_key).unwrap_or("").trim().to_ascii_lowercase();
        if key.is_empty() {
            return Err(Error::query_execution(format!("invalid WITH option near '{rem}'")));
        }
        rem = rem.get(end_key..).unwrap_or("").trim_start();
        if let Some(after_eq) = rem.strip_prefix('=') {
            rem = after_eq.trim_start();
            if rem.starts_with('\'') {
                let (val, next) = take_single_quoted(rem)?;
                map.insert(key, val);
                rem = next.trim_start();
            } else {
                let end_val = rem.find(',').unwrap_or(rem.len());
                let val = rem.get(..end_val).unwrap_or("").trim().to_string();
                map.insert(key, val);
                rem = rem.get(end_val..).unwrap_or("").trim_start();
            }
        } else {
            // Bare boolean flag, e.g. `WITH (branches, encrypt = true)`
            map.insert(key, "true".to_string());
        }
    }
    Ok(map)
}

fn parse_bool_opt(name: &str, raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "1" | "yes" => Ok(true),
        "false" | "off" | "0" | "no" => Ok(false),
        other => Err(Error::config(format!(
            "option '{name}' expects a boolean (true/false), got '{other}'"
        ))),
    }
}

fn handle_backup_database(db: &EmbeddedDatabase, rest: &str) -> Result<(Schema, Vec<Tuple>)> {
    let Some(after_to) = strip_kw_prefix(rest, "TO") else {
        return Err(Error::query_execution(
            "expected BACKUP DATABASE TO '<path>' [WITH (...)]",
        ));
    };
    let (raw_path, after_path) = take_single_quoted(after_to)?;
    let kv = parse_with_options(after_path)?;
    let mut opts = OnlineBackupOptions::default();

    for (k, v) in kv {
        match k.as_str() {
            "format" => opts.format = v,
            "compression" => opts.compression = Some(v),
            "branches" => opts.with_branches = parse_bool_opt("branches", &v)?,
            "with_settings" | "settings" => opts.with_settings = parse_bool_opt(&k, &v)?,
            "refresh_mvs" => opts.refresh_mvs_on_restore = parse_bool_opt("refresh_mvs", &v)?,
            "encrypt" => opts.encrypt = Some(parse_bool_opt("encrypt", &v)?),
            "allow_plaintext" => opts.allow_plaintext = parse_bool_opt("allow_plaintext", &v)?,
            "passphrase" => opts.passphrase = Some(v),
            "history" => {
                if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("all") {
                    opts.history_since = Some(0);
                } else if v.eq_ignore_ascii_case("false") {
                    opts.history_since = None;
                } else if let Some(since_raw) = v.strip_prefix("since=") {
                    let scn = since_raw.trim().parse::<u64>().unwrap_or(0);
                    opts.history_since = Some(scn);
                } else if let Ok(scn) = v.trim().parse::<u64>() {
                    opts.history_since = Some(scn);
                } else {
                    opts.history_since = Some(0);
                }
            }
            other => {
                return Err(Error::config(format!("unknown BACKUP DATABASE option '{other}'")));
            }
        }
    }

    let rec = execute_online_backup(db, &raw_path, &opts)?;
    let schema = Schema::new(vec![
        Column::new("backup_id", DataType::Int8),
        Column::new("format", DataType::Text),
        Column::new("path", DataType::Text),
        Column::new("bytes", DataType::Int8),
        Column::new("wal_lsn", DataType::Int8),
        Column::new("encrypted", DataType::Boolean),
    ]);
    let rows = vec![Tuple::new(vec![
        Value::Int8(rec.backup_id as i64),
        Value::String(rec.format),
        Value::String(rec.path),
        Value::Int8(rec.bytes as i64),
        Value::Int8(rec.wal_lsn as i64),
        Value::Boolean(rec.encrypted),
    ])];
    Ok((schema, rows))
}

fn handle_restore_database(db: &EmbeddedDatabase, rest: &str) -> Result<(Schema, Vec<Tuple>)> {
    let Some(after_from) = strip_kw_prefix(rest, "FROM") else {
        return Err(Error::query_execution(
            "expected RESTORE DATABASE FROM '<path>' WITH (as_branch = '<name>')",
        ));
    };
    let (raw_path, after_path) = take_single_quoted(after_from)?;
    let kv = parse_with_options(after_path)?;
    let mut opts = OnlineRestoreOptions::default();
    for (k, v) in kv {
        match k.as_str() {
            "as_branch" | "branch" => opts.as_branch = Some(v),
            "passphrase" => opts.passphrase = Some(v),
            other => {
                return Err(Error::config(format!("unknown RESTORE DATABASE option '{other}'")));
            }
        }
    }

    let (branch, rows_restored) = execute_online_restore(db, &raw_path, &opts)?;
    let schema = Schema::new(vec![
        Column::new("branch", DataType::Text),
        Column::new("rows_restored", DataType::Int8),
    ]);
    let rows = vec![Tuple::new(vec![
        Value::String(branch),
        Value::Int8(rows_restored as i64),
    ])];
    Ok((schema, rows))
}

fn handle_backup_stream(db: &EmbeddedDatabase, rest: &str) -> Result<(Schema, Vec<Tuple>)> {
    if let Some(r) = strip_kw_prefix(rest, "READ") {
        let (file, rem) = take_single_quoted(r)?;
        let Some(after_off) = strip_kw_prefix(rem, "OFFSET") else {
            return Err(Error::query_execution("expected OFFSET <n> LIMIT <m>"));
        };
        let parts: Vec<&str> = after_off.split_whitespace().collect();
        let offset = parts
            .first()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| Error::query_execution("invalid OFFSET"))?;
        let limit = parts.get(2).and_then(|s| s.parse::<usize>().ok()).unwrap_or(512 * 1024);
        let hex = read_confined_backup_chunk_hex(&db.storage, &file, offset, limit)?;
        let schema = Schema::new(vec![Column::new("chunk_hex", DataType::Text)]);
        return Ok((schema, vec![Tuple::new(vec![Value::String(hex)])]));
    }
    if let Some(r) = strip_kw_prefix(rest, "WRITE") {
        let (file, rem) = take_single_quoted(r)?;
        let Some(after_hex) = strip_kw_prefix(rem, "HEX") else {
            return Err(Error::query_execution("expected HEX '<hex>'"));
        };
        let (hex_str, tail) = take_single_quoted(after_hex)?;
        let append = tail.trim().eq_ignore_ascii_case("APPEND");
        let written = write_confined_backup_chunk_hex(&db.storage, &file, &hex_str, append)?;
        let schema = Schema::new(vec![Column::new("bytes_written", DataType::Int8)]);
        return Ok((schema, vec![Tuple::new(vec![Value::Int8(written as i64)])]));
    }
    if let Some(r) = strip_kw_prefix(rest, "DELETE") {
        let (file, _) = take_single_quoted(r)?;
        delete_confined_backup_file(&db.storage, &file)?;
        let schema = Schema::new(vec![Column::new("deleted", DataType::Boolean)]);
        return Ok((schema, vec![Tuple::new(vec![Value::Boolean(true)])]));
    }
    Err(Error::query_execution("unknown BACKUP STREAM command"))
}

enum ParsedKeySpec {
    Source(KeySource),
    Passphrase(String),
}

impl ParsedKeySpec {
    fn load_manager(&self) -> Result<crate::crypto::KeyManager> {
        match self {
            Self::Source(src) => crate::crypto::KeyManager::from_source(src),
            Self::Passphrase(pass) => crate::crypto::KeyManager::from_password(pass, b"heliosdb-kek-v1!"),
        }
    }
}

fn parse_key_source_spec(input: &str) -> Result<(ParsedKeySpec, &str)> {
    let s = input.trim_start();
    if let Some(after_file) = strip_kw_prefix(s, "FILE") {
        let (p, rest) = take_single_quoted(after_file)?;
        return Ok((ParsedKeySpec::Source(KeySource::File(PathBuf::from(p))), rest));
    }
    if let Some(after_env) = strip_kw_prefix(s, "ENV").or_else(|| strip_kw_prefix(s, "ENVIRONMENT")) {
        let (var, rest) = take_single_quoted(after_env)?;
        return Ok((ParsedKeySpec::Source(KeySource::Environment(var)), rest));
    }
    if let Some(after_pass) = strip_kw_prefix(s, "PASSPHRASE") {
        let (pass, rest) = take_single_quoted(after_pass)?;
        return Ok((ParsedKeySpec::Passphrase(pass), rest));
    }
    if s.starts_with('\'') {
        let (p, rest) = take_single_quoted(s)?;
        return Ok((ParsedKeySpec::Source(KeySource::File(PathBuf::from(p))), rest));
    }
    Err(Error::query_execution(format!(
        "expected key source (FILE '<path>', ENV '<var>', or PASSPHRASE '<secret>') near '{s}'"
    )))
}

fn handle_rotate_kek(db: &EmbeddedDatabase, rest: &str) -> Result<(Schema, Vec<Tuple>)> {
    let mut rem = rest.trim();
    let check_only = if let Some(after_check) = strip_kw_prefix(rem, "CHECK") {
        rem = after_check;
        true
    } else {
        false
    };

    if db.storage.key_manager_ref().is_none() {
        return Err(Error::encryption(
            "encryption at rest is disabled on this database; cannot rotate key-encryption key",
        ));
    }
    let standing = db.storage.key_rotation_standing();
    if let Some(reason) = standing.refusal() {
        return Err(Error::encryption(reason));
    }

    if rem.is_empty() && check_only {
        let schema = Schema::new(vec![
            Column::new("can_rotate", DataType::Boolean),
            Column::new("detail", DataType::Text),
        ]);
        return Ok((
            schema,
            vec![Tuple::new(vec![
                Value::Boolean(true),
                Value::String("key-encryption key rotation ready".to_string()),
            ])],
        ));
    }

    let from_source = if let Some(after_from) = strip_kw_prefix(rem, "FROM") {
        let (src, next) = parse_key_source_spec(after_from)?;
        rem = next;
        Some(src)
    } else {
        None
    };

    let Some(after_to) = strip_kw_prefix(rem, "TO") else {
        return Err(Error::query_execution(
            "expected ALTER SYSTEM ROTATE KEY ENCRYPTION KEY [CHECK] [FROM <source>] TO <source>",
        ));
    };
    let (to_source, tail) = parse_key_source_spec(after_to)?;
    if matches!(to_source, ParsedKeySpec::Passphrase(_)) {
        return Err(Error::encryption(
            "ROTATE KEY ENCRYPTION KEY TO PASSPHRASE refused: [encryption] key_source cannot name a passphrase, so \
             neither this database nor a backup of it could be opened again; use TO FILE '<path>' or TO ENV '<var>'",
        ));
    }
    let check_tail = strip_kw_prefix(tail, "CHECK").is_some();
    let to_km = to_source.load_manager()?;
    let from_km = match &from_source {
        Some(fsrc) => Some(fsrc.load_manager()?),
        None => None,
    };
    if check_only || check_tail {
        let schema = Schema::new(vec![
            Column::new("can_rotate", DataType::Boolean),
            Column::new("detail", DataType::Text),
        ]);
        return Ok((
            schema,
            vec![Tuple::new(vec![
                Value::Boolean(true),
                Value::String("key-encryption key sources verified".to_string()),
            ])],
        ));
    }

    db.storage
        .rotate_key_encryption_key(from_km.as_ref().map(|k| k.key()), *to_km.key())?;
    let (kek_fp, active_id) = db
        .storage
        .key_manager_ref()
        .map(|km| (km.kek_fingerprint(), km.active_key_id()))
        .unwrap_or_default();
    let schema = Schema::new(vec![
        Column::new("rotated", DataType::Boolean),
        Column::new("kek_fingerprint", DataType::Text),
        Column::new("active_key_id", DataType::Int4),
    ]);
    Ok((
        schema,
        vec![Tuple::new(vec![
            Value::Boolean(true),
            Value::String(kek_fp),
            Value::Int4(i32::from(active_id)),
        ])],
    ))
}

fn handle_rotate_dek(db: &EmbeddedDatabase, rest: &str) -> Result<(Schema, Vec<Tuple>)> {
    let check_only = strip_kw_prefix(rest.trim(), "CHECK").is_some();
    if db.storage.key_manager_ref().is_none() {
        return Err(Error::encryption(
            "encryption at rest is disabled on this database; cannot rotate data key",
        ));
    }
    let standing = db.storage.key_rotation_standing();
    if let Some(reason) = standing.refusal_for_data_key() {
        return Err(Error::encryption(reason));
    }
    if check_only {
        let schema = Schema::new(vec![
            Column::new("can_rotate", DataType::Boolean),
            Column::new("detail", DataType::Text),
        ]);
        return Ok((
            schema,
            vec![Tuple::new(vec![
                Value::Boolean(true),
                Value::String("data key rotation ready".to_string()),
            ])],
        ));
    }

    let new_key_id = db.storage.rotate_data_encryption_key(0)?;
    // Run throttled re-encryption slices in a background worker thread so large stores
    // re-encrypt asynchronously while new writes immediately seal under `new_key_id`!
    let storage_clone = std::sync::Arc::clone(&db.storage);
    let _ = std::thread::Builder::new()
        .name("dek-reencrypt".into())
        .spawn(move || loop {
            match storage_clone.reencrypt_sealed_values_step(512) {
                Ok(finished) => {
                    if finished {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(e) => {
                    tracing::warn!("background DEK re-encryption paused: {e}");
                    break;
                }
            }
        });

    let schema = Schema::new(vec![
        Column::new("rotated", DataType::Boolean),
        Column::new("active_key_id", DataType::Int4),
    ]);
    Ok((
        schema,
        vec![Tuple::new(vec![
            Value::Boolean(true),
            Value::Int4(i32::from(new_key_id)),
        ])],
    ))
}

fn try_alter_table_history_retention(db: &EmbeddedDatabase, trimmed: &str) -> Result<Option<(Schema, Vec<Tuple>)>> {
    let Some(after_alter) = strip_kw_prefix(trimmed, "ALTER TABLE") else {
        return Ok(None);
    };
    let lower = after_alter.to_ascii_lowercase();
    if let Some(set_idx) = lower.find(" set ") {
        let table = after_alter.get(..set_idx).unwrap_or("").trim().trim_matches('"');
        let rest = after_alter.get(set_idx + 5..).unwrap_or("").trim();
        let Some(inner) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
            return Ok(None);
        };
        let Some((k, v)) = inner.split_once('=') else {
            return Ok(None);
        };
        if !k.trim().eq_ignore_ascii_case("history_retention") {
            return Ok(None);
        }
        if !db.storage.catalog().table_exists(table)? {
            return Err(Error::query_execution(format!("Table '{table}' does not exist")));
        }
        let val_str = v.trim().trim_matches('\'').trim_matches('"');
        let retention = if val_str.eq_ignore_ascii_case("none") || val_str.eq_ignore_ascii_case("infinite") {
            None
        } else {
            Some(crate::config::parse_retention_duration_secs(val_str)?)
        };
        db.storage.version_gc().set_table_history_retention(table, retention)?;
        let schema = Schema::new(vec![Column::new("altered", DataType::Boolean)]);
        return Ok(Some((schema, vec![Tuple::new(vec![Value::Boolean(true)])])));
    }
    if let Some(reset_idx) = lower.find(" reset ") {
        let table = after_alter.get(..reset_idx).unwrap_or("").trim().trim_matches('"');
        let rest = after_alter.get(reset_idx + 7..).unwrap_or("").trim();
        let Some(inner) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
            return Ok(None);
        };
        if !inner.trim().eq_ignore_ascii_case("history_retention") {
            return Ok(None);
        }
        if !db.storage.catalog().table_exists(table)? {
            return Err(Error::query_execution(format!("Table '{table}' does not exist")));
        }
        db.storage.version_gc().set_table_history_retention(table, None)?;
        let schema = Schema::new(vec![Column::new("altered", DataType::Boolean)]);
        return Ok(Some((schema, vec![Tuple::new(vec![Value::Boolean(true)])])));
    }
    Ok(None)
}
