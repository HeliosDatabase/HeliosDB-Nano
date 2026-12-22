#![forbid(unsafe_code)]
//! Evaluation engine for all 6 v0.1 SpecTX guard clauses (branch-scoped and in-transaction).

use std::time::Instant;

use super::core::error::OadsError;
use super::core::spectx::{GuardKind, GuardSeverity, GuardSpec, GuardVerdict, ProposalRecord};
use crate::storage::branch_diff::BranchChangeKind;
use crate::storage::dump::sql_text::quote_table_name;
use crate::{EmbeddedDatabase, SessionNotice, Tuple, Value};

/// Evaluate all registered guards (plus inline guards attached to `record`) against either
/// the proposal branch (`in_txn = None`) or an uncommitted rebase transaction (`in_txn = Some(tx)`).
pub fn evaluate_guards(
    db: &EmbeddedDatabase,
    record: &ProposalRecord,
    guards: &[GuardSpec],
    in_txn: Option<&crate::Transaction<'_>>,
    emit_warn_notices: bool,
) -> std::result::Result<Vec<GuardVerdict>, OadsError> {
    if guards.is_empty() {
        return Ok(Vec::new());
    }

    let comparison = db
        .storage
        .compare_branches(&record.branch_name, &record.parent_branch, None)
        .map_err(|e| OadsError::Internal(format!("compare_branches failed: {e}")))?;
    let schema_changes = db
        .storage
        .compare_branch_schemas(&record.branch_name, &record.parent_branch)
        .unwrap_or_default();

    let mut verdicts = Vec::with_capacity(guards.len());
    for guard in guards {
        let start = Instant::now();
        let (passed, observed, msg) = match &guard.kind {
            GuardKind::NoDdlDrop => {
                let drops = schema_changes
                    .iter()
                    .filter(|c| c.change_kind.eq_ignore_ascii_case("DROP"))
                    .filter(|c| {
                        guard.target_table.as_deref().is_none_or(|t| {
                            c.object_name.eq_ignore_ascii_case(t)
                                || c.object_name
                                    .to_ascii_lowercase()
                                    .starts_with(&format!("{}.", t.to_ascii_lowercase()))
                        })
                    })
                    .count()
                    .saturating_add(record.ddl_drop_count as usize);
                if drops == 0 {
                    (true, "drops=0".to_string(), None)
                } else {
                    (
                        false,
                        format!("drops={drops}"),
                        Some(format!("guard '{}' detected {drops} DDL DROP(s)", guard.name)),
                    )
                }
            }
            GuardKind::NoTruncate => {
                if record.has_truncate {
                    (
                        false,
                        "truncated=true".to_string(),
                        Some(format!("guard '{}' detected TRUNCATE in proposal", guard.name)),
                    )
                } else {
                    (true, "truncated=false".to_string(), None)
                }
            }
            GuardKind::MaxRowsAffected { limit, table } => {
                let count: u64 = comparison
                    .tables
                    .iter()
                    .filter(|t| {
                        table
                            .as_deref()
                            .is_none_or(|want| t.table.eq_ignore_ascii_case(want))
                    })
                    .map(|t| t.rows.len() as u64)
                    .sum();
                if count <= *limit {
                    (true, format!("rows_affected={count} <= {limit}"), None)
                } else {
                    (
                        false,
                        format!("rows_affected={count} > {limit}"),
                        Some(format!(
                            "guard '{}' exceeded MAX_ROWS_AFFECTED ({count} > {limit})",
                            guard.name
                        )),
                    )
                }
            }
            GuardKind::MaxDeleteRatio { max_ratio, table } => {
                let deleted: u64 = comparison
                    .tables
                    .iter()
                    .filter(|t| t.table.eq_ignore_ascii_case(table))
                    .flat_map(|t| t.rows.iter())
                    .filter(|r| r.kind == BranchChangeKind::Delete)
                    .count() as u64;
                let parent_total =
                    count_table_rows_on_branch(db, &record.parent_branch, table, None)
                        .unwrap_or(0);
                let ratio = if parent_total == 0 {
                    if deleted > 0 { 1.0 } else { 0.0 }
                } else {
                    (deleted as f64) / (parent_total as f64)
                };
                if ratio <= *max_ratio {
                    (true, format!("delete_ratio={ratio:.4} <= {max_ratio:.4}"), None)
                } else {
                    (
                        false,
                        format!("delete_ratio={ratio:.4} > {max_ratio:.4}"),
                        Some(format!(
                            "guard '{}' exceeded MAX_DELETE_RATIO on '{table}' ({ratio:.4} > {max_ratio:.4})",
                            guard.name
                        )),
                    )
                }
            }
            GuardKind::Check { table, expr_sql } => {
                let qtbl = quote_table_name(table);
                let sql = format!("SELECT COUNT(*) FROM {qtbl} WHERE NOT ({expr_sql})");
                let rows = run_guard_query(db, &record.branch_name, &sql, in_txn, guard.timeout_ms)?;
                let violations = extract_i64(&rows).unwrap_or(1);
                if violations == 0 {
                    (true, "violations=0".to_string(), None)
                } else {
                    (
                        false,
                        format!("violations={violations}"),
                        Some(format!(
                            "guard '{}' CHECK({expr_sql}) failed with {violations} violating row(s) on '{table}'",
                            guard.name
                        )),
                    )
                }
            }
            GuardKind::AssertInvariant { query_sql, .. } => {
                let rows =
                    run_guard_query(db, &record.branch_name, query_sql, in_txn, guard.timeout_ms)?;
                let ok = extract_truthy(&rows);
                let observed = rows
                    .first()
                    .and_then(|r| r.values.first())
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "EMPTY".to_string());
                if ok {
                    (true, observed, None)
                } else {
                    (
                        false,
                        observed.clone(),
                        Some(format!(
                            "guard '{}' ASSERT_INVARIANT failed (observed={observed})",
                            guard.name
                        )),
                    )
                }
            }
        };

        let elapsed_us = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
        if !passed && guard.severity == GuardSeverity::Warn && emit_warn_notices {
            if let Some(ref text) = msg {
                db.emit_session_notice_for_oads("WARNING", "01S01", text);
            }
        }
        verdicts.push(GuardVerdict {
            guard_name: guard.name.clone(),
            passed,
            severity: guard.severity,
            observed,
            message: msg,
            elapsed_us,
        });
    }

    Ok(verdicts)
}

/// Fast-fail check when a `DROP` or `TRUNCATE` executes inside an open proposal branch.
pub fn fast_fail_ddl_in_proposal(
    guards: &[GuardSpec],
    sql: &str,
) -> std::result::Result<(bool /* is_drop */, bool /* is_truncate */), OadsError> {
    let trimmed = sql.trim();
    let mut words = trimmed.split_ascii_whitespace();
    let first = words.next().unwrap_or("");
    let is_drop = first.eq_ignore_ascii_case("DROP")
        && words
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("TABLE") || w.eq_ignore_ascii_case("COLUMN"));
    let is_truncate = first.eq_ignore_ascii_case("TRUNCATE");

    if is_drop {
        for g in guards {
            if g.severity == GuardSeverity::Block && matches!(g.kind, GuardKind::NoDdlDrop) {
                return Err(OadsError::GuardViolation(format!(
                    "guard '{}' blocks DDL DROP inside proposal",
                    g.name
                )));
            }
        }
    }
    if is_truncate {
        for g in guards {
            if g.severity == GuardSeverity::Block && matches!(g.kind, GuardKind::NoTruncate) {
                return Err(OadsError::GuardViolation(format!(
                    "guard '{}' blocks TRUNCATE inside proposal",
                    g.name
                )));
            }
        }
    }
    Ok((is_drop, is_truncate))
}

fn count_table_rows_on_branch(
    db: &EmbeddedDatabase,
    branch: &str,
    table: &str,
    in_txn: Option<&crate::Transaction<'_>>,
) -> std::result::Result<u64, OadsError> {
    let sql = format!("SELECT COUNT(*) FROM {}", quote_table_name(table));
    let rows = run_guard_query(db, branch, &sql, in_txn, 5_000)?;
    Ok(u64::try_from(extract_i64(&rows).unwrap_or(0).max(0)).unwrap_or(0))
}

fn run_guard_query(
    db: &EmbeddedDatabase,
    branch: &str,
    sql: &str,
    in_txn: Option<&crate::Transaction<'_>>,
    timeout_ms: u64,
) -> std::result::Result<Vec<Tuple>, OadsError> {
    let res = match in_txn {
        Some(tx) => {
            // Query directly against uncommitted writes inside the active rebase txn.
            tx.query(sql, &[])
        }
        None => db.query_on_branch_with_timeout(branch, sql, timeout_ms),
    };
    res.map_err(|e| {
        let msg = e.to_string();
        let lower = msg.to_ascii_lowercase();
        if lower.contains("timeout") || lower.contains("canceled") || lower.contains("cancelled") {
            OadsError::GuardTimeout(msg)
        } else {
            OadsError::Internal(format!("guard query failed: {msg}"))
        }
    })
}

fn extract_i64(rows: &[Tuple]) -> Option<i64> {
    match rows.first()?.values.first()? {
        Value::Int2(v) => Some(i64::from(*v)),
        Value::Int4(v) => Some(i64::from(*v)),
        Value::Int8(v) => Some(*v),
        Value::Float4(v) => Some(*v as i64),
        Value::Float8(v) => Some(*v as i64),
        Value::Numeric(s) | Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn extract_truthy(rows: &[Tuple]) -> bool {
    let Some(val) = rows.first().and_then(|r| r.values.first()) else {
        return false;
    };
    match val {
        Value::Boolean(b) => *b,
        Value::Int2(v) => *v != 0,
        Value::Int4(v) => *v != 0,
        Value::Int8(v) => *v != 0,
        Value::Float4(v) => *v != 0.0,
        Value::Float8(v) => *v != 0.0,
        Value::String(s) | Value::Numeric(s) => {
            let t = s.trim().to_ascii_lowercase();
            matches!(t.as_str(), "t" | "true" | "1")
        }
        _ => false,
    }
}

pub(crate) fn make_proposal_notice(severity: &str, code: &str, message: &str) -> SessionNotice {
    SessionNotice {
        severity: severity.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}
