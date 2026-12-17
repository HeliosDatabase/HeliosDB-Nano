//! PostgreSQL command tags for utility and DDL statements that carry no row count.
//!
//! One function, [`utility_tag`], answers for every statement class that PostgreSQL tags with
//! the bare statement name. Row-count tags (`INSERT`, `UPDATE`, `DELETE`, `COPY`, `SELECT`)
//! stay with the caller.

/// The first `n` whitespace-separated words of `stmt`, upper-cased.
fn words(stmt: &str, n: usize) -> Vec<String> {
    stmt.split(|c: char| c.is_whitespace() || c == ';')
        .filter(|w| !w.is_empty())
        .take(n)
        .map(str::to_ascii_uppercase)
        .collect()
}

/// Object kinds PostgreSQL names in a `CREATE` / `DROP` / `ALTER` tag, longest first.
const OBJECT_KINDS: &[&str] = &[
    "MATERIALIZED VIEW",
    "FOREIGN TABLE",
    "EVENT TRIGGER",
    "TEXT SEARCH CONFIGURATION",
    "TEXT SEARCH DICTIONARY",
    "TABLE",
    "VIEW",
    "INDEX",
    "SEQUENCE",
    "SCHEMA",
    "FUNCTION",
    "PROCEDURE",
    "TRIGGER",
    "TYPE",
    "DOMAIN",
    "EXTENSION",
    "ROLE",
    "DATABASE",
    "POLICY",
    "RULE",
    "STATISTICS",
    "AGGREGATE",
    "COLLATION",
    "OPERATOR",
    "PUBLICATION",
    "SUBSCRIPTION",
    "SERVER",
    "TABLESPACE",
];

/// The tag of a utility statement, or `None` when the statement is not one of the classes
/// handled here (the caller then falls back to its row-count rules).
pub(super) fn utility_tag(stmt: &str) -> Option<String> {
    let w = words(stmt, 8);
    let first = w.first()?.as_str();
    match first {
        "SET" => return Some("SET".into()),
        "RESET" => return Some("RESET".into()),
        "PREPARE" => return Some("PREPARE".into()),
        "DEALLOCATE" => return Some("DEALLOCATE".into()),
        "TRUNCATE" => return Some("TRUNCATE TABLE".into()),
        "VACUUM" => return Some("VACUUM".into()),
        "ANALYZE" | "ANALYSE" => return Some("ANALYZE".into()),
        "CLUSTER" => return Some("CLUSTER".into()),
        "REINDEX" => return Some("REINDEX".into()),
        "REFRESH" => return Some("REFRESH MATERIALIZED VIEW".into()),
        "LOCK" => return Some("LOCK TABLE".into()),
        "CHECKPOINT" => return Some("CHECKPOINT".into()),
        "LOAD" => return Some("LOAD".into()),
        "EXPLAIN" => return Some("EXPLAIN".into()),
        "DISCARD" => {
            // PostgreSQL: DISCARD ALL / PLANS / SEQUENCES / TEMP are tagged by the target.
            return Some(
                match w.get(1).map(String::as_str) {
                    Some("ALL") => "DISCARD ALL",
                    Some("PLANS") => "DISCARD PLANS",
                    Some("SEQUENCES") => "DISCARD SEQUENCES",
                    Some("TEMP") | Some("TEMPORARY") => "DISCARD TEMP",
                    _ => "DISCARD ALL",
                }
                .into(),
            );
        }
        "CREATE" | "DROP" | "ALTER" => {}
        _ => return None,
    }
    // Skip modifiers that PostgreSQL leaves out of the tag.
    let rest: Vec<&str> = w
        .iter()
        .skip(1)
        .map(String::as_str)
        .filter(|m| {
            !matches!(
                *m,
                "OR" | "REPLACE" | "UNIQUE" | "TEMP" | "TEMPORARY" | "UNLOGGED" | "GLOBAL" | "LOCAL" | "RECURSIVE"
            )
        })
        .collect();
    let joined = rest.join(" ");
    for kind in OBJECT_KINDS {
        if joined == *kind || joined.starts_with(&format!("{kind} ")) {
            return Some(format!("{first} {kind}"));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::utility_tag;

    #[test]
    fn tags_match_postgresql() {
        let cases = [
            ("RESET ALL", "RESET"),
            ("reset work_mem;", "RESET"),
            ("SET x = 1", "SET"),
            ("DISCARD ALL", "DISCARD ALL"),
            ("DISCARD PLANS", "DISCARD PLANS"),
            ("PREPARE p AS SELECT 1", "PREPARE"),
            ("DEALLOCATE ALL", "DEALLOCATE"),
            ("CREATE UNIQUE INDEX i ON t(a)", "CREATE INDEX"),
            ("CREATE OR REPLACE VIEW v AS SELECT 1", "CREATE VIEW"),
            ("CREATE TEMP TABLE t(a int)", "CREATE TABLE"),
            ("CREATE MATERIALIZED VIEW m AS SELECT 1", "CREATE MATERIALIZED VIEW"),
            ("DROP SEQUENCE s", "DROP SEQUENCE"),
            ("ALTER SEQUENCE s RESTART", "ALTER SEQUENCE"),
            ("TRUNCATE t", "TRUNCATE TABLE"),
            ("VACUUM", "VACUUM"),
            ("REFRESH MATERIALIZED VIEW m", "REFRESH MATERIALIZED VIEW"),
        ];
        for (sql, want) in cases {
            assert_eq!(utility_tag(sql).as_deref(), Some(want), "{sql}");
        }
        assert_eq!(utility_tag("SELECT 1"), None);
        assert_eq!(utility_tag("CREATE BOGUS x"), None);
    }
}
