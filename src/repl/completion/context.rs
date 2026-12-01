//! Context-aware SQL and Pipe-SQL (`|>`) completion engine.
//!
//! Understands cursor position across multi-line statements, offering:
//! - Immediate column + type completions after `FROM <table> |> WHERE|SELECT|EXTEND|...`
//! - Pipe stage operators right after `|>`
//! - Qualified `alias.col` / `table.col` column completions
//! - Relation completions after `FROM`, `JOIN`, `UPDATE`, `INTO`, `TABLE`, `\d`, `\export`
//! - Branch completions after `USE BRANCH`, `\use`, `\diff`, `\branch`
//! - Setting completions after `SET`, `SHOW`, `ALTER SYSTEM SET`
//! - Backslash meta-command completions from [`crate::repl::registry`]

use std::collections::BTreeSet;

use rustyline::completion::Pair;

use super::catalog::CompletionCatalog;
use crate::repl::pipe_syntax::extract_relations_in_scope;
use crate::repl::registry;

/// Pipe stage operators offered right after `|>`.
pub const PIPE_STAGE_OPERATORS: &[(&str, &str)] = &[
    ("WHERE ", "WHERE <predicate>  (filter rows)"),
    ("SELECT ", "SELECT <cols>  (project columns)"),
    ("EXTEND ", "EXTEND <expr AS alias>  (add computed columns)"),
    ("AGGREGATE ", "AGGREGATE <agg> [GROUP BY <cols>]  (summarize)"),
    ("ORDER BY ", "ORDER BY <cols>  (sort rows)"),
    ("LIMIT ", "LIMIT <n>  (cap rows)"),
    ("JOIN ", "JOIN <table> ON <cond>  (inner join)"),
    ("LEFT JOIN ", "LEFT JOIN <table> ON <cond>  (left outer join)"),
    ("DISTINCT", "DISTINCT  (deduplicate rows)"),
    ("SET ", "SET <col = expr>  (replace column values)"),
    ("DROP ", "DROP <cols>  (omit columns)"),
    ("RENAME ", "RENAME <old AS new>  (rename columns)"),
    ("WINDOW ", "WINDOW <fn OVER (...) AS alias>  (analytic)"),
    ("OFFSET ", "OFFSET <n>  (skip rows)"),
    ("AS ", "AS <alias>  (name intermediate table)"),
    ("UNION ", "UNION [ALL] <query>  (combine rows)"),
    ("INTERSECT ", "INTERSECT [ALL] <query>  (intersect rows)"),
    ("EXCEPT ", "EXCEPT [ALL] <query>  (subtract rows)"),
    ("SEARCH ", "SEARCH <col>, '<query>'  (full-text search)"),
];

const SQL_KEYWORDS: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "JOIN",
    "LEFT JOIN",
    "INNER JOIN",
    "RIGHT JOIN",
    "FULL JOIN",
    "CROSS JOIN",
    "ON",
    "USING",
    "GROUP BY",
    "HAVING",
    "ORDER BY",
    "LIMIT",
    "OFFSET",
    "INSERT INTO",
    "VALUES",
    "UPDATE",
    "SET",
    "DELETE FROM",
    "RETURNING",
    "MERGE INTO",
    "CREATE TABLE",
    "CREATE INDEX",
    "CREATE VIEW",
    "CREATE MATERIALIZED VIEW",
    "CREATE BRANCH",
    "ALTER TABLE",
    "ALTER SYSTEM SET",
    "DROP TABLE",
    "DROP INDEX",
    "DROP VIEW",
    "DROP BRANCH",
    "USE BRANCH",
    "SHOW BRANCHES",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT",
    "EXPLAIN",
    "EXPLAIN ANALYZE",
    "WITH",
    "DISTINCT",
    "AS",
    "AND",
    "OR",
    "NOT",
    "IN",
    "EXISTS",
    "BETWEEN",
    "LIKE",
    "ILIKE",
    "IS NULL",
    "IS NOT NULL",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "ASC",
    "DESC",
    "NULLS FIRST",
    "NULLS LAST",
    "PRIMARY KEY",
    "REFERENCES",
    "UNIQUE",
    "NOT NULL",
    "DEFAULT",
    "CHECK",
];

/// Compute completions for `(open_prefix, line, pos)` against `catalog`.
pub fn complete_in_context(
    catalog: &CompletionCatalog,
    open_prefix: &str,
    line: &str,
    pos: usize,
    pipe_mode: bool,
) -> (usize, Vec<Pair>) {
    let safe_pos = clamp_char_boundary(line, pos);
    let before_line = line.get(..safe_pos).unwrap_or(line);

    // 1. Backslash meta-commands (only when no multi-line SQL statement is open).
    if open_prefix.trim().is_empty() && before_line.trim_start().starts_with('\\') {
        return complete_meta_command(catalog, before_line, safe_pos);
    }

    // Never complete inside an unclosed string literal or comment.
    let full_before = if open_prefix.is_empty() {
        before_line.to_string()
    } else {
        format!("{open_prefix}{before_line}")
    };
    if inside_quote_or_comment(&full_before) {
        return (safe_pos, Vec::new());
    }

    // Check for `qualifier.partial` right before the cursor.
    if let Some((word_start, qualifier, col_prefix)) = split_qualified_token(before_line, safe_pos) {
        let pairs = complete_qualified_column(catalog, &full_before, qualifier, col_prefix);
        return (word_start, pairs);
    }

    let (word_start, prefix) = current_word(before_line, safe_pos);
    let context_before_word = full_before
        .get(..full_before.len().saturating_sub(prefix.len()))
        .unwrap_or("");

    let kind = classify_sql_context(context_before_word, pipe_mode);
    let pairs = match kind {
        CursorKind::PipeOperator => complete_pipe_operators(prefix),
        CursorKind::Relation => complete_relations(catalog, prefix),
        CursorKind::Branch => filter_plain(&catalog.branches, prefix, "(branch)"),
        CursorKind::Setting => filter_plain(&catalog.settings, prefix, "(setting)"),
        CursorKind::ExpressionOrColumn => complete_columns_and_sql(catalog, &full_before, prefix, pipe_mode),
        CursorKind::StatementStart => complete_statement_start(catalog, prefix, pipe_mode),
    };

    (word_start, pairs)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorKind {
    PipeOperator,
    Relation,
    Branch,
    Setting,
    ExpressionOrColumn,
    StatementStart,
}

fn classify_sql_context(before_word: &str, _pipe_mode: bool) -> CursorKind {
    let trimmed = before_word.trim_end();
    if trimmed.is_empty() || trimmed.ends_with(';') {
        return CursorKind::StatementStart;
    }
    if trimmed.ends_with("|>") {
        return CursorKind::PipeOperator;
    }

    let words = tail_words(trimmed, 4);
    let last1 = words.last().copied().unwrap_or("");
    let last2 = if words.len() >= 2 {
        words.get(words.len() - 2).copied().unwrap_or("")
    } else {
        ""
    };
    let last3 = if words.len() >= 3 {
        words.get(words.len() - 3).copied().unwrap_or("")
    } else {
        ""
    };

    if (last2.eq_ignore_ascii_case("USE") && last1.eq_ignore_ascii_case("BRANCH"))
        || (last2.eq_ignore_ascii_case("DROP") && last1.eq_ignore_ascii_case("BRANCH"))
        || (last2.eq_ignore_ascii_case("MERGE") && last1.eq_ignore_ascii_case("BRANCH"))
    {
        return CursorKind::Branch;
    }

    if last1.eq_ignore_ascii_case("SHOW")
        || (last1.eq_ignore_ascii_case("SET")
            && (words.len() == 1 || (last3.eq_ignore_ascii_case("ALTER") && last2.eq_ignore_ascii_case("SYSTEM"))))
    {
        return CursorKind::Setting;
    }

    if last1.eq_ignore_ascii_case("FROM")
        || last1.eq_ignore_ascii_case("JOIN")
        || last1.eq_ignore_ascii_case("UPDATE")
        || last1.eq_ignore_ascii_case("TABLE")
        || (last1.eq_ignore_ascii_case("INTO")
            && (last2.eq_ignore_ascii_case("INSERT") || last2.eq_ignore_ascii_case("MERGE")))
    {
        return CursorKind::Relation;
    }

    // If any relation is already in scope (especially `FROM tbl |> ...`!), offer columns first!
    if !extract_relations_in_scope(before_word).is_empty() {
        return CursorKind::ExpressionOrColumn;
    }

    CursorKind::ExpressionOrColumn
}

fn complete_pipe_operators(prefix: &str) -> Vec<Pair> {
    let upper = prefix.to_ascii_uppercase();
    PIPE_STAGE_OPERATORS
        .iter()
        .filter(|(op, _)| op.trim().starts_with(&upper))
        .map(|(op, display)| Pair {
            display: (*display).to_string(),
            replacement: (*op).to_string(),
        })
        .collect()
}

fn complete_relations(catalog: &CompletionCatalog, prefix: &str) -> Vec<Pair> {
    let lower = prefix.to_ascii_lowercase();
    let mut out = Vec::new();
    for rel in &catalog.relations {
        if rel.to_ascii_lowercase().starts_with(&lower) {
            let col_count = catalog.columns_of(rel).map(|c| c.len()).unwrap_or(0);
            let display = if col_count > 0 {
                format!("{rel}  ({col_count} cols)")
            } else {
                rel.clone()
            };
            out.push(Pair {
                display,
                replacement: rel.clone(),
            });
        }
    }
    for dv in &catalog.dictionary_views {
        if dv.to_ascii_lowercase().starts_with(&lower) {
            out.push(Pair {
                display: format!("{dv}  (dictionary)"),
                replacement: dv.clone(),
            });
        }
    }
    out
}

fn complete_qualified_column(
    catalog: &CompletionCatalog,
    full_before: &str,
    qualifier: &str,
    col_prefix: &str,
) -> Vec<Pair> {
    let in_scope = extract_relations_in_scope(full_before);
    let resolved_rel = in_scope
        .iter()
        .find(|(rel, alias)| {
            alias.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(qualifier)) || rel.eq_ignore_ascii_case(qualifier)
        })
        .map(|(rel, _)| rel.as_str())
        .unwrap_or(qualifier);

    let lower_prefix = col_prefix.to_ascii_lowercase();
    let mut out = Vec::new();
    if let Some(cols) = catalog.columns_of(resolved_rel) {
        for col in cols {
            if col.name.to_ascii_lowercase().starts_with(&lower_prefix) {
                out.push(Pair {
                    display: format!("{}  ({})", col.name, col.data_type),
                    replacement: col.name.clone(),
                });
            }
        }
    }
    out
}

fn complete_columns_and_sql(
    catalog: &CompletionCatalog,
    full_before: &str,
    prefix: &str,
    pipe_mode: bool,
) -> Vec<Pair> {
    let lower = prefix.to_ascii_lowercase();
    let upper = prefix.to_ascii_uppercase();
    let is_lower_typed = prefix.chars().next().is_some_and(|c| c.is_ascii_lowercase());

    let in_scope = extract_relations_in_scope(full_before);
    let multi_rel = in_scope.len() > 1;
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();

    // 1. Columns of relations already in scope (immediate in Pipe SQL!).
    for (rel, alias) in &in_scope {
        if let Some(cols) = catalog.columns_of(rel) {
            for col in cols {
                if col.name.to_ascii_lowercase().starts_with(&lower) && seen.insert(col.name.clone()) {
                    let qual_hint = if multi_rel {
                        format!(" [{}.]", alias.as_deref().unwrap_or(rel))
                    } else {
                        String::new()
                    };
                    out.push(Pair {
                        display: format!("{}  ({}){}", col.name, col.data_type, qual_hint),
                        replacement: col.name.clone(),
                    });
                }
            }
        }
        if let Some(a) = alias {
            if a.to_ascii_lowercase().starts_with(&lower) && seen.insert(format!("{a}.")) {
                out.push(Pair {
                    display: format!("{a}.  (alias of {rel})"),
                    replacement: format!("{a}."),
                });
            }
        }
    }

    // 2. Pipe stage aliases introduced earlier via `AS <alias>` in `EXTEND` / `AGGREGATE` / `WINDOW`.
    for alias in extract_computed_aliases(full_before) {
        if alias.to_ascii_lowercase().starts_with(&lower) && seen.insert(alias.clone()) {
            out.push(Pair {
                display: format!("{alias}  (pipe column)"),
                replacement: alias,
            });
        }
    }

    if prefix.is_empty() && !out.is_empty() {
        // When user hits Tab right after `WHERE ` or `SELECT `, keep the list focused on columns + `|>`.
        if pipe_mode {
            out.push(Pair {
                display: "|>  (next pipe stage)".to_string(),
                replacement: "|> ".to_string(),
            });
        }
        return out;
    }

    // 3. SQL functions.
    for func in &catalog.functions {
        if func.to_ascii_uppercase().starts_with(&upper) {
            let rep = if is_lower_typed {
                format!("{}(", func.to_ascii_lowercase())
            } else {
                format!("{func}(")
            };
            if seen.insert(rep.clone()) {
                out.push(Pair {
                    display: format!("{func}(…)"),
                    replacement: rep,
                });
            }
        }
    }

    // 4. SQL keywords.
    for kw in SQL_KEYWORDS {
        if kw.starts_with(&upper) {
            let rep = if is_lower_typed {
                kw.to_ascii_lowercase()
            } else {
                (*kw).to_string()
            };
            if seen.insert(rep.clone()) {
                out.push(Pair {
                    display: rep.clone(),
                    replacement: rep,
                });
            }
        }
    }

    out
}

fn complete_statement_start(catalog: &CompletionCatalog, prefix: &str, pipe_mode: bool) -> Vec<Pair> {
    let upper = prefix.to_ascii_uppercase();
    let is_lower = prefix.chars().next().is_some_and(|c| c.is_ascii_lowercase());
    let mut out = Vec::new();

    if pipe_mode && "FROM".starts_with(&upper) {
        let rep = if is_lower { "from " } else { "FROM " };
        out.push(Pair {
            display: format!("{}<table> |> …  (Pipe SQL)", rep.trim_end().to_owned() + " "),
            replacement: rep.to_string(),
        });
    }

    const STARTERS: &[&str] = &[
        "SELECT",
        "FROM",
        "INSERT INTO",
        "UPDATE",
        "DELETE FROM",
        "CREATE TABLE",
        "CREATE INDEX",
        "CREATE VIEW",
        "CREATE BRANCH",
        "ALTER TABLE",
        "DROP TABLE",
        "USE BRANCH",
        "SHOW BRANCHES",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "EXPLAIN",
        "EXPLAIN ANALYZE",
        "WITH",
        "MERGE INTO",
    ];
    for kw in STARTERS {
        if kw.starts_with(&upper) && !(pipe_mode && *kw == "FROM") {
            let rep = if is_lower {
                kw.to_ascii_lowercase()
            } else {
                (*kw).to_string()
            };
            out.push(Pair {
                display: rep.clone(),
                replacement: rep,
            });
        }
    }
    let _ = catalog;
    out
}

fn complete_meta_command(catalog: &CompletionCatalog, before_line: &str, safe_pos: usize) -> (usize, Vec<Pair>) {
    let trimmed_start = before_line.trim_start();
    let lead_ws = before_line.len() - trimmed_start.len();
    let after_slash = trimmed_start.strip_prefix('\\').unwrap_or("");

    // Still typing the command word (`\d`, `\pi`, …).
    if !after_slash.chars().any(char::is_whitespace) {
        let lower = after_slash.to_ascii_lowercase();
        let pairs: Vec<Pair> = registry::command_words()
            .into_iter()
            .filter(|w| w.to_ascii_lowercase().starts_with(&lower))
            .map(|w| {
                let summary = registry::find(w).map(|s| s.summary).unwrap_or("");
                let display = if summary.is_empty() {
                    format!("\\{w}")
                } else {
                    format!("\\{w}  — {summary}")
                };
                Pair {
                    display,
                    replacement: w.to_string(),
                }
            })
            .collect();
        return (lead_ws + 1, pairs);
    }

    // Argument completion for key developer meta-commands!
    let cmd_word = after_slash.split_whitespace().next().unwrap_or("");
    let (word_start, prefix) = current_word(before_line, safe_pos);
    let pairs = match cmd_word {
        "d" | "dt" | "export" => complete_relations(catalog, prefix),
        "use" | "diff" => filter_plain(&catalog.branches, prefix, "(branch)"),
        "pipe" => filter_static(&["on", "off", "sql"], prefix),
        "x" => filter_static(&["on", "off", "auto"], prefix),
        "pset" => filter_static(
            &[
                "format",
                "null",
                "border",
                "maxrows",
                "maxwidth",
                "pager",
                "tuples_only",
                "aligned",
                "expanded",
            ],
            prefix,
        ),
        _ => Vec::new(),
    };
    (word_start, pairs)
}

fn filter_plain(items: &[String], prefix: &str, badge: &str) -> Vec<Pair> {
    let lower = prefix.to_ascii_lowercase();
    items
        .iter()
        .filter(|item| item.to_ascii_lowercase().starts_with(&lower))
        .map(|item| Pair {
            display: format!("{item}  {badge}"),
            replacement: item.clone(),
        })
        .collect()
}

fn filter_static(items: &[&str], prefix: &str) -> Vec<Pair> {
    let lower = prefix.to_ascii_lowercase();
    items
        .iter()
        .filter(|item| item.starts_with(&lower))
        .map(|item| Pair {
            display: (*item).to_string(),
            replacement: (*item).to_string(),
        })
        .collect()
}

fn extract_computed_aliases(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let words: Vec<&str> = sql
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|s| !s.is_empty())
        .collect();
    for window in words.windows(2) {
        if let [w0, w1] = window {
            if w0.eq_ignore_ascii_case("AS") && !w1.starts_with("_pipe_") {
                out.push((*w1).to_string());
            }
        }
    }
    out
}

fn split_qualified_token(line: &str, pos: usize) -> Option<(usize, &str, &str)> {
    let before = line.get(..pos)?;
    let bytes = before.as_bytes();
    let mut i = bytes.len();
    while i > 0 && is_ident_byte(bytes.get(i - 1).copied().unwrap_or(0)) {
        i -= 1;
    }
    let col_start = i;
    if i == 0 || bytes.get(i - 1) != Some(&b'.') {
        return None;
    }
    let dot_pos = i - 1;
    let mut q = dot_pos;
    while q > 0 && is_ident_byte(bytes.get(q - 1).copied().unwrap_or(0)) {
        q -= 1;
    }
    if q == dot_pos {
        return None;
    }
    Some((col_start, before.get(q..dot_pos)?, before.get(col_start..pos)?))
}

fn current_word(line: &str, pos: usize) -> (usize, &str) {
    let before = line.get(..pos).unwrap_or(line);
    let bytes = before.as_bytes();
    let mut start = bytes.len();
    while start > 0 && is_ident_byte(bytes.get(start - 1).copied().unwrap_or(0)) {
        start -= 1;
    }
    (start, before.get(start..pos).unwrap_or(""))
}

fn tail_words(text: &str, max_count: usize) -> Vec<&str> {
    let all: Vec<&str> = text
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|w| !w.is_empty())
        .collect();
    let skip = all.len().saturating_sub(max_count);
    all.into_iter().skip(skip).collect()
}

fn inside_quote_or_comment(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_line_comment = false;
    let mut block_depth = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if block_depth > 0 {
            if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
                block_depth += 1;
                i += 2;
                continue;
            }
            if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                block_depth -= 1;
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if in_single {
            if b == b'\\' {
                i = (i + 2).min(bytes.len());
                continue;
            }
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
        } else if b == b'"' {
            in_double = true;
        } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            in_line_comment = true;
            i += 2;
            continue;
        } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            block_depth = 1;
            i += 2;
            continue;
        }
        i += 1;
    }

    in_single || in_double || in_line_comment || block_depth > 0
}

fn clamp_char_boundary(s: &str, pos: usize) -> usize {
    let mut p = pos.min(s.len());
    while p > 0 && !s.is_char_boundary(p) {
        p -= 1;
    }
    p
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}
