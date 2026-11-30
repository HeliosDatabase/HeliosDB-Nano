//! Single funnel for resolving and tracking session & per-transaction isolation levels
//! and access modes (`READ ONLY`, `READ WRITE`, `DEFERRABLE`).

use crate::config::TransactionIsolation;
use crate::session::IsolationLevel;

/// Transaction characteristics parsed from `BEGIN` / `START TRANSACTION` or `SET TRANSACTION`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TransactionModes {
    pub isolation: Option<IsolationLevel>,
    /// True when the client requested `READ UNCOMMITTED` (served as `ReadCommitted`, reported as requested).
    pub requested_read_uncommitted: bool,
    pub read_only: Option<bool>,
    pub deferrable: Option<bool>,
}

impl TransactionModes {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.isolation.is_none() && self.read_only.is_none() && self.deferrable.is_none()
    }
}

/// Fully resolved transaction characteristics for a new transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedTransactionModes {
    pub isolation: IsolationLevel,
    pub read_uncommitted: bool,
    pub read_only: bool,
    pub deferrable: bool,
}

/// Resolve full transaction modes from `(session_defaults, begin_clause, next_txn_override)`.
#[inline]
pub fn resolve_modes(
    defaults: &TransactionModes,
    begin_clause: &TransactionModes,
    next_override: &TransactionModes,
) -> ResolvedTransactionModes {
    let (isolation, read_uncommitted) = if let Some(iso) = begin_clause.isolation {
        (iso, begin_clause.requested_read_uncommitted)
    } else if let Some(iso) = next_override.isolation {
        (iso, next_override.requested_read_uncommitted)
    } else {
        (
            defaults.isolation.unwrap_or(IsolationLevel::ReadCommitted),
            defaults.requested_read_uncommitted,
        )
    };
    let read_only = begin_clause
        .read_only
        .or(next_override.read_only)
        .or(defaults.read_only)
        .unwrap_or(false);
    let deferrable = begin_clause
        .deferrable
        .or(next_override.deferrable)
        .or(defaults.deferrable)
        .unwrap_or(false);
    ResolvedTransactionModes {
        isolation,
        read_uncommitted,
        read_only,
        deferrable,
    }
}

/// Parse an isolation level name from config or GUC text.
pub fn from_name(raw: &str) -> Result<(IsolationLevel, bool), &'static str> {
    let norm = raw
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    match norm.as_str() {
        "read uncommitted" | "read-uncommitted" | "read_uncommitted" => Ok((IsolationLevel::ReadCommitted, true)),
        "read committed" | "read-committed" | "read_committed" => Ok((IsolationLevel::ReadCommitted, false)),
        "repeatable read" | "repeatable-read" | "repeatable_read" => Ok((IsolationLevel::RepeatableRead, false)),
        "serializable" => Ok((IsolationLevel::Serializable, false)),
        _ => Err("invalid transaction isolation level"),
    }
}

/// Parse transaction modes strictly, returning `Err` on unknown tokens.
pub fn parse_transaction_modes_strict(sql: &str) -> Result<TransactionModes, String> {
    let upper: String = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let trimmed = upper.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(TransactionModes::default());
    }
    let tokens: Vec<&str> = trimmed
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .collect();
    let mut modes = TransactionModes::default();
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens.get(i).copied().unwrap_or("");
        if tok == "ISOLATION" && tokens.get(i + 1) == Some(&"LEVEL") {
            match (tokens.get(i + 2).copied(), tokens.get(i + 3).copied()) {
                (Some("SERIALIZABLE"), _) => {
                    modes.isolation = Some(IsolationLevel::Serializable);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                }
                (Some("REPEATABLE"), Some("READ")) => {
                    modes.isolation = Some(IsolationLevel::RepeatableRead);
                    modes.requested_read_uncommitted = false;
                    i += 4;
                }
                (Some("REPEATABLE-READ"), _) => {
                    modes.isolation = Some(IsolationLevel::RepeatableRead);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                }
                (Some("READ"), Some("COMMITTED")) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = false;
                    i += 4;
                }
                (Some("READ-COMMITTED"), _) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                }
                (Some("READ"), Some("UNCOMMITTED")) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = true;
                    i += 4;
                }
                (Some("READ-UNCOMMITTED"), _) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = true;
                    i += 3;
                }
                _ => return Err("invalid transaction isolation level".to_string()),
            }
        } else if tok == "READ" {
            match tokens.get(i + 1).copied() {
                Some("ONLY") => {
                    modes.read_only = Some(true);
                    i += 2;
                }
                Some("WRITE") => {
                    modes.read_only = Some(false);
                    i += 2;
                }
                _ => return Err("invalid transaction access mode".to_string()),
            }
        } else if tok == "NOT" && tokens.get(i + 1) == Some(&"DEFERRABLE") {
            modes.deferrable = Some(false);
            i += 2;
        } else if tok == "DEFERRABLE" {
            modes.deferrable = Some(true);
            i += 1;
        } else {
            return Err(format!("unrecognized transaction mode \"{tok}\""));
        }
    }
    Ok(modes)
}

/// Resolve the effective isolation level for a new transaction from:
/// 1. explicit `BEGIN ISOLATION LEVEL ...` clause,
/// 2. one-shot `SET TRANSACTION ISOLATION LEVEL ...` pending override (`next_txn_override`),
/// 3. the session's `default_isolation`.
#[inline]
pub fn resolve(
    session_default: IsolationLevel,
    begin_clause: Option<IsolationLevel>,
    next_transaction_override: Option<IsolationLevel>,
) -> IsolationLevel {
    begin_clause.or(next_transaction_override).unwrap_or(session_default)
}

/// Map `Config`'s `TransactionIsolation` enum to runtime `IsolationLevel` + `requested_read_uncommitted`.
#[inline]
pub fn from_config(cfg: TransactionIsolation) -> (IsolationLevel, bool) {
    match cfg {
        TransactionIsolation::ReadUncommitted => (IsolationLevel::ReadCommitted, true),
        TransactionIsolation::ReadCommitted => (IsolationLevel::ReadCommitted, false),
        TransactionIsolation::RepeatableRead => (IsolationLevel::RepeatableRead, false),
        TransactionIsolation::Serializable => (IsolationLevel::Serializable, false),
    }
}

/// Canonical PostgreSQL `SHOW transaction_isolation` string.
#[inline]
pub fn pg_level_name(level: IsolationLevel, requested_read_uncommitted: bool) -> &'static str {
    if requested_read_uncommitted && level == IsolationLevel::ReadCommitted {
        return "read uncommitted";
    }
    match level {
        IsolationLevel::ReadCommitted => "read committed",
        IsolationLevel::RepeatableRead => "repeatable read",
        IsolationLevel::Serializable => "serializable",
    }
}

/// Canonical MySQL `@@transaction_isolation` / `@@tx_isolation` string.
#[inline]
pub fn mysql_level_name(level: IsolationLevel, requested_read_uncommitted: bool) -> &'static str {
    if requested_read_uncommitted && level == IsolationLevel::ReadCommitted {
        return "READ-UNCOMMITTED";
    }
    match level {
        IsolationLevel::ReadCommitted => "READ-COMMITTED",
        IsolationLevel::RepeatableRead => "REPEATABLE-READ",
        IsolationLevel::Serializable => "SERIALIZABLE",
    }
}

/// Parse transaction modes (`ISOLATION LEVEL ...`, `READ ONLY`, `READ WRITE`, `[NOT] DEFERRABLE`)
/// from a `BEGIN`, `START TRANSACTION`, `SET TRANSACTION`, or `SET SESSION CHARACTERISTICS AS TRANSACTION`
/// SQL string.
pub fn parse_transaction_modes(sql: &str) -> TransactionModes {
    let upper: String = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let tokens: Vec<&str> = upper
        .trim_end_matches(';')
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .collect();

    let mut modes = TransactionModes::default();
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens.get(i).copied().unwrap_or("");
        if tok == "ISOLATION" && tokens.get(i + 1) == Some(&"LEVEL") {
            match (tokens.get(i + 2).copied(), tokens.get(i + 3).copied()) {
                (Some("SERIALIZABLE"), _) => {
                    modes.isolation = Some(IsolationLevel::Serializable);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                    continue;
                }
                (Some("REPEATABLE"), Some("READ")) => {
                    modes.isolation = Some(IsolationLevel::RepeatableRead);
                    modes.requested_read_uncommitted = false;
                    i += 4;
                    continue;
                }
                (Some("REPEATABLE-READ"), _) => {
                    modes.isolation = Some(IsolationLevel::RepeatableRead);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                    continue;
                }
                (Some("READ"), Some("COMMITTED")) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = false;
                    i += 4;
                    continue;
                }
                (Some("READ-COMMITTED"), _) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = false;
                    i += 3;
                    continue;
                }
                (Some("READ"), Some("UNCOMMITTED")) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = true;
                    i += 4;
                    continue;
                }
                (Some("READ-UNCOMMITTED"), _) => {
                    modes.isolation = Some(IsolationLevel::ReadCommitted);
                    modes.requested_read_uncommitted = true;
                    i += 3;
                    continue;
                }
                _ => {}
            }
        } else if tok == "READ" {
            if tokens.get(i + 1) == Some(&"ONLY") {
                modes.read_only = Some(true);
                i += 2;
                continue;
            }
            if tokens.get(i + 1) == Some(&"WRITE") {
                modes.read_only = Some(false);
                i += 2;
                continue;
            }
        } else if tok == "NOT" && tokens.get(i + 1) == Some(&"DEFERRABLE") {
            modes.deferrable = Some(false);
            i += 2;
            continue;
        } else if tok == "DEFERRABLE" {
            modes.deferrable = Some(true);
            i += 1;
            continue;
        }
        i += 1;
    }
    modes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_non_sticky_begin_and_parses_modes() {
        assert_eq!(
            resolve(IsolationLevel::ReadCommitted, Some(IsolationLevel::Serializable), None),
            IsolationLevel::Serializable
        );
        assert_eq!(
            resolve(IsolationLevel::ReadCommitted, None, None),
            IsolationLevel::ReadCommitted
        );
        let m = parse_transaction_modes("BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE;");
        assert_eq!(m.isolation, Some(IsolationLevel::Serializable));
        assert_eq!(m.read_only, Some(true));
        assert_eq!(m.deferrable, Some(true));
    }
}
