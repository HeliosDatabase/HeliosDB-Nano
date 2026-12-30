//! Refusal table (`SQLSTATE 25001`) for statements that cannot execute inside a
//! transaction block (`BEGIN ... COMMIT`, RAII transaction handle, or multi-statement
//! implicit simple-query block).

use crate::sql::logical_plan::{IndexOption, LogicalPlan};
use crate::{Error, Result};

/// Return `Err(25001)` if `plan` is a statement that cannot run inside a transaction block.
pub fn check_plan_allowed_in_transaction_block(plan: &LogicalPlan) -> Result<()> {
    match plan {
        LogicalPlan::CreateDatabase { .. } => Err(refuse("CREATE DATABASE", "database creation commits on its own")),
        LogicalPlan::DropDatabase { .. } => Err(refuse("DROP DATABASE", "database removal commits on its own")),
        LogicalPlan::CreateBranch { .. } => Err(refuse("CREATE BRANCH", "a branch operation is committed on its own")),
        LogicalPlan::DropBranch { .. } => Err(refuse("DROP BRANCH", "a branch operation is committed on its own")),
        LogicalPlan::AlterBranch { .. } => Err(refuse("ALTER BRANCH", "a branch operation is committed on its own")),
        LogicalPlan::ResetBranch { .. } => Err(refuse("RESET BRANCH", "a branch operation is committed on its own")),
        LogicalPlan::MergeBranch { .. } => Err(refuse("MERGE BRANCH", "a branch operation is committed on its own")),
        LogicalPlan::UseBranch { .. } => Err(refuse(
            "USE BRANCH",
            "switching branch cannot run inside an open transaction",
        )),
        LogicalPlan::RefreshMaterializedView { concurrent, .. } => {
            if *concurrent {
                Err(refuse(
                    "REFRESH MATERIALIZED VIEW CONCURRENTLY",
                    "concurrent refresh commits in multiple steps",
                ))
            } else {
                Err(refuse(
                    "REFRESH MATERIALIZED VIEW",
                    "materialized view refresh writes data outside transaction rollback",
                ))
            }
        }
        LogicalPlan::AlterMaterializedView { .. } => Err(refuse(
            "ALTER MATERIALIZED VIEW",
            "materialized view metadata updates commit on their own",
        )),
        LogicalPlan::CreateIndex {
            index_type, options, ..
        } => {
            let is_hnsw = matches!(
                index_type.as_deref(),
                Some("hnsw") | Some("hnsw_pq") | Some("persistent_hnsw")
            );
            let is_persistent = matches!(index_type.as_deref(), Some("persistent_hnsw"))
                || options.iter().any(|o| matches!(o, IndexOption::Persistent(true)));
            if is_hnsw && is_persistent {
                return Err(refuse(
                    "CREATE INDEX",
                    "persistent HNSW index builds write graph batches outside the transaction",
                ));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Pre-parse / utility statement check for statements intercepted before `LogicalPlan`
/// construction (`VACUUM`, `ALTER SYSTEM`, `REINDEX CONCURRENTLY`, `REFRESH MATERIALIZED
/// VIEW CONCURRENTLY`, `BACKUP DATABASE`, `RESTORE DATABASE`, HA/key-rotation commands).
pub fn check_sql_allowed_in_transaction_block(sql: &str) -> Result<()> {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() && bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
        i += 1;
    }
    if let Some(&first) = bytes.get(i) {
        if first.is_ascii_alphabetic() {
            let start = i;
            i += 1;
            while i < bytes.len() && bytes.get(i).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_') {
                i += 1;
            }
            if let Some(word) = sql.get(start..i) {
                if word.eq_ignore_ascii_case("SELECT")
                    || word.eq_ignore_ascii_case("INSERT")
                    || word.eq_ignore_ascii_case("UPDATE")
                    || word.eq_ignore_ascii_case("DELETE")
                    || word.eq_ignore_ascii_case("VALUES")
                    || word.eq_ignore_ascii_case("SAVEPOINT")
                    || word.eq_ignore_ascii_case("RELEASE")
                {
                    return Ok(());
                }
            }
        }
    }
    if crate::sql::Parser::is_create_branch(sql) {
        return Err(refuse("CREATE BRANCH", "a branch operation is committed on its own"));
    }
    if crate::sql::Parser::is_alter_branch(sql) {
        return Err(refuse("ALTER BRANCH", "a branch operation is committed on its own"));
    }
    if let Some(command) = crate::partition_vector_exec::vector_command(sql)
        .or_else(|| crate::sql::partition::rebalance_command_name(sql))
    {
        return Err(refuse(
            command,
            "moves rows between partitions in several steps that are committed one by one",
        ));
    }
    let tokens = leading_upper_tokens(sql, 6);
    let t0 = tokens.first().map(String::as_str).unwrap_or("");
    let t1 = tokens.get(1).map(String::as_str).unwrap_or("");
    let t2 = tokens.get(2).map(String::as_str).unwrap_or("");
    let t3 = tokens.get(3).map(String::as_str).unwrap_or("");

    match (t0, t1) {
        ("VACUUM", _) => Err(refuse("VACUUM", "VACUUM cannot run inside a transaction block")),
        ("DISCARD", "ALL") => Err(refuse(
            "DISCARD ALL",
            "DISCARD ALL cannot run inside a transaction block",
        )),
        ("COMPACT", "HISTORY") => Err(refuse("COMPACT HISTORY", "history compaction commits on its own")),
        ("ALTER", "SYSTEM") => Err(refuse(
            "ALTER SYSTEM",
            "system configuration changes take effect outside transactions",
        )),
        ("ALTER", "SHARD") => Err(refuse(
            "ALTER SHARD",
            "shard administrative statements commit on their own outside transactions",
        )),
        ("BACKUP", "DATABASE") => Err(refuse(
            "BACKUP DATABASE",
            "reads committed database state outside a transaction block",
        )),
        ("RESTORE", "DATABASE") => Err(refuse(
            "RESTORE DATABASE",
            "replaces or imports state outside a transaction block",
        )),
        ("CREATE", "DATABASE") => Err(refuse("CREATE DATABASE", "database creation commits on its own")),
        ("DROP", "DATABASE") => Err(refuse("DROP DATABASE", "database removal commits on its own")),
        ("CREATE", "TABLESPACE") => Err(refuse(
            "CREATE TABLESPACE",
            "tablespace operations cannot run inside a transaction block",
        )),
        ("DROP", "TABLESPACE") => Err(refuse(
            "DROP TABLESPACE",
            "tablespace operations cannot run inside a transaction block",
        )),
        ("CREATE", "BRANCH") => Err(refuse("CREATE BRANCH", "a branch operation is committed on its own")),
        ("DROP", "BRANCH") => Err(refuse("DROP BRANCH", "a branch operation is committed on its own")),
        ("MERGE", "BRANCH") => Err(refuse("MERGE BRANCH", "a branch operation is committed on its own")),
        ("USE", "BRANCH") => Err(refuse(
            "USE BRANCH",
            "switching branch cannot run inside an open transaction",
        )),
        ("CREATE", "AST") if t2 == "INDEX" => Err(refuse(
            "CREATE AST INDEX",
            "derived code-graph indexes build in multiple groups",
        )),
        ("CREATE", "INDEX") if t2 == "CONCURRENTLY" => Err(refuse(
            "CREATE INDEX CONCURRENTLY",
            "builds in several steps that are committed one by one",
        )),
        ("CREATE", "UNIQUE") if t2 == "INDEX" && t3 == "CONCURRENTLY" => Err(refuse(
            "CREATE INDEX CONCURRENTLY",
            "builds in several steps that are committed one by one",
        )),
        ("DROP", "INDEX") if t2 == "CONCURRENTLY" => Err(refuse(
            "DROP INDEX CONCURRENTLY",
            "drops in several steps that are committed one by one",
        )),
        ("REINDEX", "CONCURRENTLY") => Err(refuse(
            "REINDEX CONCURRENTLY",
            "rebuilds in several steps that are committed one by one",
        )),
        ("REINDEX", _) if t2 == "CONCURRENTLY" => Err(refuse(
            "REINDEX CONCURRENTLY",
            "rebuilds in several steps that are committed one by one",
        )),
        ("REFRESH", "MATERIALIZED") if t2 == "VIEW" && t3 == "CONCURRENTLY" => Err(refuse(
            "REFRESH MATERIALIZED VIEW CONCURRENTLY",
            "concurrent refresh commits in multiple steps",
        )),
        ("REFRESH", "MATERIALIZED") if t2 == "VIEW" => Err(refuse(
            "REFRESH MATERIALIZED VIEW",
            "materialized view refresh writes data outside transaction rollback",
        )),
        ("ALTER", "MATERIALIZED") if t2 == "VIEW" => Err(refuse(
            "ALTER MATERIALIZED VIEW",
            "materialized view metadata updates commit on their own",
        )),
        ("SWITCHOVER", _) | ("FENCE", _) | ("UNFENCE", _) | ("DEMOTE", _) => Err(refuse(
            t0,
            "cluster role transitions cannot run inside a transaction block",
        )),
        ("ALTER", "TABLE") => {
            let all = leading_upper_tokens(sql, 12);
            if let Some(pos) = all.windows(2).position(|w| w.first().map(String::as_str) == Some("DETACH") && w.get(1).map(String::as_str) == Some("PARTITION")) {
                if let Some(tail) = all.get(pos + 3) {
                    if tail == "CONCURRENTLY" || tail == "FINALIZE" {
                        return Err(refuse(
                            &format!("ALTER TABLE ... DETACH PARTITION {tail}"),
                            "it commits in steps and waits for other transactions",
                        ));
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Construct the canonical `SQLSTATE 25001` error for a statement refused in a transaction block.
pub fn refuse(statement: &str, reason: &str) -> Error {
    Error::query_execution(format!(
        "{statement} {}: {reason}",
        crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER
    ))
}

fn leading_upper_tokens(sql: &str, max_tokens: usize) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = Vec::with_capacity(max_tokens);

    while i < len && out.len() < max_tokens {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < len && bytes.get(i) != Some(&b'\n') {
                i += 1;
            }
            continue;
        }
        // Block comment (including nested)
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len {
                let c = bytes.get(i).copied().unwrap_or(0);
                if c.is_ascii_alphanumeric() || c == b'_' {
                    i += 1;
                } else {
                    break;
                }
            }
            if let Some(slice) = sql.get(start..i) {
                out.push(slice.to_ascii_uppercase());
            }
        } else {
            break;
        }
    }
    out
}
