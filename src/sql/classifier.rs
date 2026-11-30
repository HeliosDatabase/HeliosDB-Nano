//! Single-pass, zero-allocation SQL head classifier.
//!
//! Skips leading ASCII whitespace, `--` line comments, and nested `/* ... */`
//! block comments once, returning the trimmed SQL body and the statement's
//! primary keyword class so hot entry funnels (`execute`, `query`, PG/MySQL
//! wire dispatch) skip irrelevant utility/DDL/fast-path prefix scans.

/// Coarse first-keyword statement class.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlHeadKind {
    Select,
    Insert,
    Update,
    Delete,
    Merge,
    TransactionBegin,
    TransactionCommit,
    TransactionRollback,
    Savepoint,
    Set,
    Show,
    Reset,
    Discard,
    Prepare,
    Execute,
    Deallocate,
    Pragma,
    Use,
    Explain,
    Copy,
    DdlOrUtility,
    Other,
}

/// Result of a single-pass head scan over `sql`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlClassification<'a> {
    /// `sql` after leading whitespace and leading line/block comments.
    pub body: &'a str,
    /// First-keyword class (resolving `WITH ...` CTEs to their body keyword when plain).
    pub kind: SqlHeadKind,
}

impl<'a> SqlClassification<'a> {
    /// True for `INSERT`, `UPDATE`, `DELETE`, or `MERGE` (never a utility/tx-control/pragma statement).
    #[inline]
    pub fn is_pure_dml(self) -> bool {
        matches!(
            self.kind,
            SqlHeadKind::Insert | SqlHeadKind::Update | SqlHeadKind::Delete | SqlHeadKind::Merge
        )
    }

    /// True when the statement is transaction control (`BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`, `RELEASE`).
    #[inline]
    pub fn is_transaction_control(self) -> bool {
        matches!(
            self.kind,
            SqlHeadKind::TransactionBegin
                | SqlHeadKind::TransactionCommit
                | SqlHeadKind::TransactionRollback
                | SqlHeadKind::Savepoint
        )
    }
}

/// Classify `sql` in one zero-allocation byte pass.
#[inline]
pub fn classify_sql(sql: &str) -> SqlClassification<'_> {
    let offset = skip_leading_ws_and_comments(sql.as_bytes(), 0);
    let body = sql.get(offset..).unwrap_or("").trim_end();
    let (word, next_pos) = read_ascii_word(body.as_bytes(), 0);
    let kind = classify_word(body.as_bytes(), word, next_pos);
    SqlClassification { body, kind }
}

#[inline]
fn skip_leading_ws_and_comments(bytes: &[u8], mut i: usize) -> usize {
    let len = bytes.len();
    while i < len {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < len && bytes.get(i) != Some(&b'\n') {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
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
            if depth > 0 {
                // Unterminated block comment: hand back from `/*` so the SQL parser raises its syntax error.
                return start;
            }
            continue;
        }
        break;
    }
    i
}

#[inline]
fn read_ascii_word(bytes: &[u8], start: usize) -> (&[u8], usize) {
    let mut end = start;
    while let Some(&b) = bytes.get(end) {
        if b.is_ascii_alphabetic() || b == b'_' {
            end += 1;
        } else {
            break;
        }
    }
    (bytes.get(start..end).unwrap_or(&[]), end)
}

#[inline]
fn classify_word(bytes: &[u8], word: &[u8], after_word: usize) -> SqlHeadKind {
    if word.is_empty() {
        return SqlHeadKind::Other;
    }
    match word.len() {
        2 if word.eq_ignore_ascii_case(b"DO") => SqlHeadKind::DdlOrUtility,
        3 => {
            if word.eq_ignore_ascii_case(b"SET") {
                SqlHeadKind::Set
            } else if word.eq_ignore_ascii_case(b"END") {
                SqlHeadKind::TransactionCommit
            } else if word.eq_ignore_ascii_case(b"USE") {
                SqlHeadKind::Use
            } else {
                SqlHeadKind::Other
            }
        }
        4 => {
            if word.eq_ignore_ascii_case(b"SHOW") {
                SqlHeadKind::Show
            } else if word.eq_ignore_ascii_case(b"WITH") {
                classify_after_with_clause(bytes, after_word)
            } else if word.eq_ignore_ascii_case(b"COPY") {
                SqlHeadKind::Copy
            } else if word.eq_ignore_ascii_case(b"DROP") || word.eq_ignore_ascii_case(b"CALL") {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        5 => {
            if word.eq_ignore_ascii_case(b"BEGIN") || word.eq_ignore_ascii_case(b"START") {
                SqlHeadKind::TransactionBegin
            } else if word.eq_ignore_ascii_case(b"ABORT") {
                SqlHeadKind::TransactionRollback
            } else if word.eq_ignore_ascii_case(b"RESET") {
                SqlHeadKind::Reset
            } else if word.eq_ignore_ascii_case(b"MERGE") {
                // Distinguish `MERGE INTO` (DML) from `MERGE BRANCH` (utility/DDL).
                let next_i = skip_leading_ws_and_comments(bytes, after_word);
                let (w2, _) = read_ascii_word(bytes, next_i);
                if w2.eq_ignore_ascii_case(b"BRANCH") {
                    SqlHeadKind::DdlOrUtility
                } else {
                    SqlHeadKind::Merge
                }
            } else if word.eq_ignore_ascii_case(b"TABLE") {
                SqlHeadKind::Select
            } else if word.eq_ignore_ascii_case(b"ALTER")
                || word.eq_ignore_ascii_case(b"GRANT")
                || word.eq_ignore_ascii_case(b"FETCH")
                || word.eq_ignore_ascii_case(b"CLOSE")
                || word.eq_ignore_ascii_case(b"FENCE")
            {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        6 => {
            if word.eq_ignore_ascii_case(b"SELECT") || word.eq_ignore_ascii_case(b"VALUES") {
                SqlHeadKind::Select
            } else if word.eq_ignore_ascii_case(b"INSERT") {
                SqlHeadKind::Insert
            } else if word.eq_ignore_ascii_case(b"UPDATE") {
                SqlHeadKind::Update
            } else if word.eq_ignore_ascii_case(b"DELETE") {
                SqlHeadKind::Delete
            } else if word.eq_ignore_ascii_case(b"COMMIT") {
                SqlHeadKind::TransactionCommit
            } else if word.eq_ignore_ascii_case(b"PRAGMA") {
                SqlHeadKind::Pragma
            } else if word.eq_ignore_ascii_case(b"CREATE")
                || word.eq_ignore_ascii_case(b"REVOKE")
                || word.eq_ignore_ascii_case(b"VACUUM")
                || word.eq_ignore_ascii_case(b"LISTEN")
                || word.eq_ignore_ascii_case(b"NOTIFY")
                || word.eq_ignore_ascii_case(b"BACKUP")
                || word.eq_ignore_ascii_case(b"DEMOTE")
            {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        7 => {
            if word.eq_ignore_ascii_case(b"PREPARE") {
                SqlHeadKind::Prepare
            } else if word.eq_ignore_ascii_case(b"EXECUTE") {
                SqlHeadKind::Execute
            } else if word.eq_ignore_ascii_case(b"DISCARD") {
                SqlHeadKind::Discard
            } else if word.eq_ignore_ascii_case(b"RELEASE") {
                SqlHeadKind::Savepoint
            } else if word.eq_ignore_ascii_case(b"EXPLAIN") {
                SqlHeadKind::Explain
            } else if word.eq_ignore_ascii_case(b"ANALYZE")
                || word.eq_ignore_ascii_case(b"DECLARE")
                || word.eq_ignore_ascii_case(b"COMMENT")
                || word.eq_ignore_ascii_case(b"REINDEX")
                || word.eq_ignore_ascii_case(b"UNFENCE")
            {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        8 => {
            if word.eq_ignore_ascii_case(b"ROLLBACK") {
                SqlHeadKind::TransactionRollback
            } else if word.eq_ignore_ascii_case(b"TRUNCATE") || word.eq_ignore_ascii_case(b"UNLISTEN") {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        9 if word.eq_ignore_ascii_case(b"SAVEPOINT") => SqlHeadKind::Savepoint,
        10 => {
            if word.eq_ignore_ascii_case(b"DEALLOCATE") {
                SqlHeadKind::Deallocate
            } else if word.eq_ignore_ascii_case(b"CHECKPOINT") || word.eq_ignore_ascii_case(b"SWITCHOVER") {
                SqlHeadKind::DdlOrUtility
            } else {
                SqlHeadKind::Other
            }
        }
        _ => SqlHeadKind::Other,
    }
}

fn classify_after_with_clause(bytes: &[u8], mut i: usize) -> SqlHeadKind {
    let len = bytes.len();
    let mut depth = 0usize;
    let mut saw_cte_paren = false;
    while i < len {
        i = skip_leading_ws_and_comments(bytes, i);
        let Some(&b) = bytes.get(i) else { break };
        match b {
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        if bytes.get(i) == Some(&b'\'') {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < len {
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                        if bytes.get(i) == Some(&b'"') {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'(' => {
                depth += 1;
                saw_cte_paren = true;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
                if depth == 0 && saw_cte_paren {
                    let next = skip_leading_ws_and_comments(bytes, i);
                    if bytes.get(next) == Some(&b',') {
                        i = next + 1;
                        saw_cte_paren = false;
                        continue;
                    }
                    let (kw, after_kw) = read_ascii_word(bytes, next);
                    return classify_word(bytes, kw, after_kw);
                }
            }
            _ => {
                i += 1;
            }
        }
    }
    SqlHeadKind::Select
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_comments_ctes_and_keywords_in_single_pass() {
        let c = classify_sql("  -- header\n /* outer /* nested */ comment */ SELECT 1");
        assert_eq!(c.kind, SqlHeadKind::Select);
        assert_eq!(c.body, "SELECT 1");

        let cte_upd = classify_sql("WITH x AS (SELECT 1) UPDATE t SET a = 2");
        assert_eq!(cte_upd.kind, SqlHeadKind::Update);
        assert!(cte_upd.is_pure_dml());

        assert_eq!(
            classify_sql("MERGE INTO t USING s ON t.id = s.id").kind,
            SqlHeadKind::Merge
        );
        assert_eq!(
            classify_sql("MERGE BRANCH dev INTO main").kind,
            SqlHeadKind::DdlOrUtility
        );
        assert!(classify_sql("ROLLBACK TO sp1").is_transaction_control());
    }
}
