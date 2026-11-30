//! Governance helpers for MCP tools: inputs are rebuilt rather than trusted,
//! statement classes are checked against a per-role policy, errors reach the
//! agent in a stable, non-leaking envelope, and results are capped.

use std::collections::BTreeSet;

use serde_json::{json, Value as JsonValue};

use super::tools::ToolOutcome;

/// A refusal raised before any SQL is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GovError {
    pub code: &'static str,
    pub sqlstate: &'static str,
    pub message: String,
}

impl GovError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_input",
            sqlstate: "22023",
            message: message.into(),
        }
    }
}

/// Validate one identifier part: `[A-Za-z_][A-Za-z0-9_]*`, at most 63 bytes.
fn ident_part(part: &str) -> Result<(), GovError> {
    let mut chars = part.chars();
    let ok_first = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if !ok_first || part.len() > 63 || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(GovError::invalid("invalid identifier"));
    }
    Ok(())
}

/// Validate an identifier (optionally `schema.name`) and re-emit it quoted.
///
/// Only the shape of an unquoted identifier is admitted, so the name is
/// folded to lower case first, as the engine folds an unquoted identifier:
/// `Orders` keeps naming the table `orders`, and a reserved word is usable.
///
/// # Errors
/// Returns an `invalid_input` refusal for anything outside the allowlist.
pub fn quote_ident(name: &str) -> Result<String, GovError> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.is_empty() || parts.len() > 2 {
        return Err(GovError::invalid("invalid identifier"));
    }
    let mut out = Vec::with_capacity(parts.len());
    for p in parts {
        ident_part(p)?;
        out.push(format!("\"{}\"", p.to_ascii_lowercase()));
    }
    Ok(out.join("."))
}

/// Validate a branch identifier (`[A-Za-z0-9_][A-Za-z0-9_-]{0,62}`).
///
/// # Errors
/// Returns an `invalid_input` refusal for anything outside the allowlist.
pub fn branch_ident(name: &str) -> Result<String, GovError> {
    let trimmed = name.trim();
    let mut chars = trimmed.chars();
    let ok_first = chars.next().is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
    if !ok_first || trimmed.len() > 63 || !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-')) {
        return Err(GovError::invalid("invalid branch name"));
    }
    Ok(trimmed.to_string())
}

const TYPE_ALLOW: &[&str] = &[
    "int",
    "int2",
    "int4",
    "int8",
    "integer",
    "smallint",
    "bigint",
    "serial",
    "bigserial",
    "real",
    "float4",
    "float8",
    "double precision",
    "float",
    "numeric",
    "decimal",
    "bool",
    "boolean",
    "text",
    "varchar",
    "char",
    "character varying",
    "uuid",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "json",
    "jsonb",
    "bytea",
    "vector",
];

/// Validate a column type against a fixed allowlist: base name, optional
/// `(n)` or `(n,m)` of digits, optional `[]`.
///
/// # Errors
/// Returns an `invalid_input` refusal for any other type text.
pub fn column_type(ty: &str) -> Result<String, GovError> {
    let t = ty.trim().to_ascii_lowercase();
    let (body, array) = t.strip_suffix("[]").map_or((t.as_str(), false), |b| (b, true));
    let (base, args) = match body.split_once('(') {
        Some((base, rest)) => {
            let inner = rest
                .strip_suffix(')')
                .ok_or_else(|| GovError::invalid("invalid type"))?;
            if inner.is_empty() || !inner.chars().all(|c| c.is_ascii_digit() || c == ',') {
                return Err(GovError::invalid("invalid type"));
            }
            (base.trim(), Some(inner))
        }
        None => (body.trim(), None),
    };
    if !TYPE_ALLOW.contains(&base) {
        return Err(GovError::invalid("type not allowed"));
    }
    let mut out = base.to_string();
    if let Some(a) = args {
        out.push('(');
        out.push_str(a);
        out.push(')');
    }
    if array {
        out.push_str("[]");
    }
    Ok(out)
}

/// Validate a vector distance metric against a fixed allowlist, returning the
/// SQL scalar function name.
///
/// # Errors
/// Returns an `invalid_input` refusal for unknown metrics.
pub fn distance_function(metric: Option<&str>) -> Result<&'static str, GovError> {
    match metric.unwrap_or("l2").trim().to_ascii_lowercase().as_str() {
        "l2" | "euclidean" | "l2_distance" => Ok("l2_distance"),
        "cosine" | "cosine_distance" => Ok("cosine_distance"),
        _ => Err(GovError::invalid("invalid distance metric")),
    }
}

/// An ISO-8601-looking timestamp: digits, `-`, `:`, `.`, `T`, `Z`, `+`, space.
///
/// # Errors
/// Returns an `invalid_input` refusal for anything else.
pub fn timestamp_literal(ts: &str) -> Result<&str, GovError> {
    let ok = !ts.is_empty()
        && ts.len() <= 40
        && ts
            .chars()
            .all(|c| c.is_ascii_digit() || matches!(c, '-' | ':' | '.' | 'T' | 'Z' | '+' | ' '));
    if ok {
        Ok(ts)
    } else {
        Err(GovError::invalid("invalid timestamp"))
    }
}

/// Parse an ISO-8601 / RFC-3339 timestamp string into a UTC `DateTime` for
/// bound-parameter time-travel queries.
///
/// # Errors
/// Returns an `invalid_input` refusal for non-ISO-8601 inputs.
pub fn parse_timestamp_param(ts: &str) -> Result<chrono::DateTime<chrono::Utc>, GovError> {
    let clean = timestamp_literal(ts.trim())?;
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(clean) {
        return Ok(dt.with_timezone(&chrono::Utc));
    }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d"] {
        if fmt == "%Y-%m-%d" {
            if let Ok(date) = chrono::NaiveDate::parse_from_str(clean, fmt) {
                if let Some(naive) = date.and_hms_opt(0, 0, 0) {
                    return Ok(naive.and_utc());
                }
            }
        } else if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(clean, fmt) {
            return Ok(naive.and_utc());
        }
    }
    Err(GovError::invalid("invalid timestamp"))
}

/// Validate a read-only `SELECT` statement and attach `AS OF TIMESTAMP $<param_index>`
/// onto each `FROM` / `JOIN` table reference with quoted identifiers, never
/// splicing timestamp text into SQL.
///
/// # Errors
/// Returns a [`GovError`] if `sql` contains comments, multiple statements,
/// non-`SELECT` constructs, existing `AS OF` clauses, or invalid table names.
pub fn rewrite_time_travel_with_param(sql: &str, param_index: usize) -> Result<String, GovError> {
    if sql.contains("--") || sql.contains("/*") {
        return Err(GovError::invalid("comments are not allowed in a time-travel query"));
    }
    StatementPolicy::with_classes(["select"]).check(sql)?;
    let words = bare_words(sql);
    for pair in words.windows(2) {
        if matches!(pair, [a, b] if (a == "as" && b == "of") || (a == "versions" && b == "between")) {
            return Err(GovError::invalid(
                "query already carries a time-travel clause; pass a plain SELECT",
            ));
        }
    }

    let trimmed = sql.trim().trim_end_matches(';').trim();
    let tokens = scan_sql_tokens(trimmed);
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut idx = 0usize;
    while let Some(tok) = tokens.get(idx) {
        let word = trimmed.get(tok.start..tok.end).unwrap_or_default();
        if tok.is_word && (word.eq_ignore_ascii_case("FROM") || word.eq_ignore_ascii_case("JOIN")) {
            if let Some(tbl_tok) = tokens.get(idx + 1) {
                let raw_first = trimmed.get(tbl_tok.start..tbl_tok.end).unwrap_or_default();
                if raw_first == "(" {
                    idx += 1;
                    continue;
                }
                // Handle optional `schema.table`
                let (end_pos, raw_table, consumed) = match (tokens.get(idx + 2), tokens.get(idx + 3)) {
                    (Some(dot), Some(part2))
                        if trimmed.get(dot.start..dot.end) == Some(".") && dot.start == tbl_tok.end =>
                    {
                        let p2 = trimmed
                            .get(part2.start..part2.end)
                            .unwrap_or_default()
                            .trim_matches('"');
                        let p1 = raw_first.trim_matches('"');
                        (part2.end, format!("{p1}.{p2}"), 3usize)
                    }
                    _ => (tbl_tok.end, raw_first.trim_matches('"').to_string(), 1usize),
                };
                let quoted = quote_ident(&raw_table)?;
                edits.push((
                    tbl_tok.start,
                    end_pos,
                    format!("{quoted} AS OF TIMESTAMP ${param_index}"),
                ));
                idx += consumed;
            }
        }
        idx += 1;
    }

    if edits.is_empty() {
        return Err(GovError::invalid("time-travel query must reference at least one table"));
    }

    let mut out = String::with_capacity(trimmed.len() + edits.len() * 24);
    let mut cursor = 0usize;
    for (start, end, replacement) in edits {
        if let Some(prefix) = trimmed.get(cursor..start) {
            out.push_str(prefix);
        }
        out.push_str(&replacement);
        cursor = end;
    }
    if let Some(rest) = trimmed.get(cursor..) {
        out.push_str(rest);
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy)]
struct SqlTok {
    start: usize,
    end: usize,
    is_word: bool,
}

fn scan_sql_tokens(sql: &str) -> Vec<SqlTok> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let at = |i: usize| bytes.get(i).copied().unwrap_or(0);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < len {
        let c = at(i);
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'\'' || c == b'"' {
            let start = i;
            i += 1;
            while i < len {
                if at(i) == c {
                    if at(i + 1) == c {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push(SqlTok {
                start,
                end: i,
                is_word: c == b'"',
            });
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' {
            let start = i;
            i += 1;
            while i < len && (at(i).is_ascii_alphanumeric() || at(i) == b'_' || at(i) == b'$') {
                i += 1;
            }
            out.push(SqlTok {
                start,
                end: i,
                is_word: true,
            });
        } else {
            out.push(SqlTok {
                start: i,
                end: i + 1,
                is_word: false,
            });
            i += 1;
        }
    }
    out
}

/// Strip leading whitespace and comments; returns the rest.
fn skip_noise(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(r) = s.strip_prefix("--") {
            s = r.find('\n').and_then(|i| r.get(i + 1..)).unwrap_or("");
        } else if let Some(r) = s.strip_prefix("/*") {
            s = r.find("*/").and_then(|i| r.get(i + 2..)).unwrap_or("");
        } else {
            return s;
        }
    }
}

/// True when `sql` holds exactly one statement (a trailing `;` is fine).
/// Semicolons inside quotes, quoted identifiers, dollar quotes and comments
/// do not count.
#[must_use]
pub fn is_single_statement(sql: &str) -> bool {
    let chars: Vec<char> = sql.chars().collect();
    match first_terminator(&chars) {
        // Only blanks and comments may follow the first terminator.
        Ok(Some(end)) => {
            let rest: String = chars.iter().skip(end + 1).collect();
            skip_noise(&rest).is_empty()
        }
        Ok(None) => true,
        Err(Unterminated) => false,
    }
}

/// A dollar quote that never closes: where its statement ends is not known.
struct Unterminated;

/// Where the first statement of `chars` ends: the position of the first `;`
/// outside quotes, quoted identifiers, dollar quotes and comments, if any.
#[allow(clippy::many_single_char_names)]
fn first_terminator(chars: &[char]) -> Result<Option<usize>, Unterminated> {
    let at = |i: usize| chars.get(i).copied();
    let mut i = 0;
    while let Some(c) = at(i) {
        match c {
            '\'' | '"' => {
                // To the closing quote; a doubled quote stays inside.
                i += 1;
                loop {
                    match at(i) {
                        // Unterminated: nothing follows it.
                        None => return Ok(None),
                        Some(q) if q == c => {
                            if at(i + 1) == Some(c) {
                                i += 2;
                            } else {
                                break;
                            }
                        }
                        Some(_) => i += 1,
                    }
                }
            }
            '$' => {
                // dollar quote: $tag$ ... $tag$
                let mut j = i + 1;
                while at(j).is_some_and(|t| t.is_ascii_alphanumeric() || t == '_') {
                    j += 1;
                }
                if at(j) == Some('$') {
                    let tag_len = j + 1 - i;
                    let closing = (j + 1..chars.len()).find(|&k| (0..tag_len).all(|d| at(k + d) == at(i + d)));
                    match closing {
                        Some(k) => i = k + tag_len - 1,
                        None => return Err(Unterminated),
                    }
                }
            }
            '-' if at(i + 1) == Some('-') => {
                while at(i).is_some_and(|t| t != '\n') {
                    i += 1;
                }
            }
            '/' if at(i + 1) == Some('*') => {
                i += 2;
                while at(i).is_some() && !(at(i) == Some('*') && at(i + 1) == Some('/')) {
                    i += 1;
                }
                i += 1;
            }
            ';' => return Ok(Some(i)),
            _ => {}
        }
        i += 1;
    }
    Ok(None)
}

/// The statements of `sql`, without their terminators; pieces that hold only
/// blanks and comments are left out.
fn statements(sql: &str) -> Vec<String> {
    let mut rest: Vec<char> = sql.chars().collect();
    let mut out: Vec<String> = Vec::new();
    while let Ok(Some(end)) = first_terminator(&rest) {
        out.push(rest.iter().take(end).collect());
        rest = rest.split_off(end + 1);
    }
    out.push(rest.iter().collect());
    out.retain(|statement| !skip_noise(statement).is_empty());
    out
}

/// The words of `sql` outside quotes and comments, lower-cased: what a
/// statement is made of as far as its class goes.
fn bare_words(sql: &str) -> Vec<String> {
    let chars: Vec<char> = sql.chars().collect();
    let at = |i: usize| chars.get(i).copied();
    let mut words = Vec::new();
    let mut word = String::new();
    let mut i = 0;
    while let Some(c) = at(i) {
        if c.is_ascii_alphanumeric() || c == '_' {
            word.push(c.to_ascii_lowercase());
            i += 1;
            continue;
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
        match c {
            '\'' | '"' => {
                i += 1;
                while let Some(q) = at(i) {
                    if q == c {
                        if at(i + 1) == Some(c) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
            }
            '-' if at(i + 1) == Some('-') => {
                while at(i).is_some_and(|t| t != '\n') {
                    i += 1;
                }
            }
            '/' if at(i + 1) == Some('*') => {
                i += 2;
                while at(i).is_some() && !(at(i) == Some('*') && at(i + 1) == Some('/')) {
                    i += 1;
                }
                i += 1;
            }
            _ => {}
        }
        i += 1;
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// The class of a word that changes data or definitions, wherever it stands.
fn writing_class(word: &str) -> Option<&'static str> {
    match word {
        "insert" | "merge" | "copy" => Some("insert"),
        "update" => Some("update"),
        "delete" | "truncate" => Some("delete"),
        "create" | "alter" | "drop" | "grant" | "revoke" => Some("ddl"),
        _ => None,
    }
}

/// Statement classes a role policy can allow.
///
/// A statement that starts as a read but carries a write is classed by the
/// write: `WITH ... DELETE`, a data-modifying CTE, `EXPLAIN ANALYZE UPDATE`
/// (which runs the statement). Branch statements (`CREATE BRANCH`,
/// `MERGE BRANCH`, `DROP BRANCH`, `USE BRANCH`) are the class `branch`, not
/// `ddl` or `insert`.
#[must_use]
pub fn statement_class(sql: &str) -> &'static str {
    let words = bare_words(sql);
    let mut rest = words.iter().map(String::as_str);
    let Some(first) = rest.next() else {
        return "other";
    };
    let rest: Vec<&str> = rest.collect();
    // `CREATE [DATABASE] BRANCH`, `DROP [DATABASE] BRANCH`, `MERGE [DATABASE] BRANCH`.
    let names_branch = match rest.first() {
        Some(&"branch") => true,
        Some(&"database") => rest.get(1) == Some(&"branch"),
        _ => false,
    };
    match first {
        "select" | "show" | "values" | "table" => "select",
        "with" | "explain" => rest.iter().find_map(|word| writing_class(word)).unwrap_or("select"),
        "create" | "drop" | "merge" if names_branch => "branch",
        "use" | "branch" => "branch",
        "comment" => "ddl",
        other => writing_class(other).unwrap_or("other"),
    }
}

/// Per-role statement-class policy (`[mcp.role.<name>] allow = [...]`).
#[derive(Debug, Clone, Default)]
pub struct StatementPolicy {
    allow: Option<BTreeSet<String>>,
    pub allow_batches: bool,
}

impl StatementPolicy {
    #[must_use]
    pub fn allow_all() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_classes<I: IntoIterator<Item = S>, S: Into<String>>(classes: I) -> Self {
        Self {
            allow: Some(classes.into_iter().map(Into::into).collect()),
            allow_batches: false,
        }
    }

    /// True if `class` (e.g. `"branch"`, `"select"`, `"insert"`) is permitted.
    #[must_use]
    pub fn allows_class(&self, class: &str) -> bool {
        self.allow.as_ref().is_none_or(|set| set.contains(class))
    }

    /// Check one statement against the policy.
    ///
    /// # Errors
    /// `batch_refused` for multi-statement text, `class_refused` when the
    /// statement class is not allowed.
    pub fn check(&self, sql: &str) -> Result<(), GovError> {
        if !self.allow_batches && !is_single_statement(sql) {
            return Err(GovError {
                code: "batch_refused",
                sqlstate: "42601",
                message: "multiple statements are not allowed".into(),
            });
        }
        if let Some(allow) = &self.allow {
            // Every statement of an allowed batch, not only the first.
            for statement in statements(sql) {
                if !allow.contains(statement_class(&statement)) {
                    return Err(GovError {
                        code: "class_refused",
                        sqlstate: "42501",
                        message: "statement class not allowed for this role".into(),
                    });
                }
            }
        }
        Ok(())
    }
}

/// Build the stable error envelope. The full detail goes to the log and the
/// active audit sink under the correlation id; the agent sees only `code`,
/// `sqlstate`, `sqlstate_class`, a safe `message` (and `error` alias), and
/// `correlation_id`.
#[must_use]
pub fn envelope(code: &str, sqlstate: &str, safe: &str, detail: &str) -> ToolOutcome {
    envelope_with_extra(code, sqlstate, safe, detail, JsonValue::Null)
}

/// Build the stable error envelope and merge any safe structured fields from
/// `extra` (when `extra` is a JSON object).
#[must_use]
pub fn envelope_with_extra(code: &str, sqlstate: &str, safe: &str, detail: &str, extra: JsonValue) -> ToolOutcome {
    let id = uuid::Uuid::new_v4().simple().to_string();
    tracing::warn!(correlation_id = %id, code, sqlstate, detail, "mcp tool error");
    super::principal::record_mcp_audit_error(&id, sqlstate, detail);
    let mut payload = json!({
        "error": safe,
        "message": safe,
        "code": code,
        "sqlstate": sqlstate,
        "sqlstate_class": sqlstate.get(..2).unwrap_or("XX"),
        "correlation_id": id,
    });
    if let (Some(dst), Some(src)) = (payload.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    ToolOutcome {
        is_error: true,
        payload,
    }
}

/// Error from a refusal.
#[must_use]
pub fn refusal(e: &GovError) -> ToolOutcome {
    envelope(e.code, e.sqlstate, &e.message, &e.message)
}

/// Map an engine error to an envelope. Permission and missing-object
/// failures (`42501` / `42P01`) collapse into one identical response so hidden
/// object existence is never revealed to an unprivileged caller.
#[must_use]
pub fn engine_error(context: &str, err: &dyn std::fmt::Display) -> ToolOutcome {
    let detail = err.to_string();
    if detail.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) {
        return envelope(
            "configuration_limit_exceeded",
            "53400",
            "role resource or connection limit exceeded",
            &format!("{context}: {detail}"),
        );
    }
    if detail.contains(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE) {
        return envelope(
            "admin_shutdown",
            "57P01",
            "session terminated by administrator",
            &format!("{context}: {detail}"),
        );
    }
    if detail.contains("audit log is not writable") {
        return envelope(
            "audit_unavailable",
            "58030",
            "audit log unavailable; statement refused",
            &format!("{context}: {detail}"),
        );
    }
    let lower = detail.to_ascii_lowercase();
    if lower.contains("permission denied")
        || lower.contains("must be owner")
        || lower.contains("row-level security policy")
        || lower.contains("does not exist")
        || lower.contains("not found")
        || lower.contains("no such")
        || lower.contains("unknown table")
    {
        return envelope(
            "permission_or_missing",
            "42501",
            "permission denied or object does not exist",
            &format!("{context}: {detail}"),
        );
    }
    if lower.contains("statement timeout") || lower.contains("query timeout") || lower.contains("timed out") {
        return envelope(
            "statement_timeout",
            "57014",
            "statement timed out",
            &format!("{context}: {detail}"),
        );
    }
    if lower.contains("invalid branch name") || lower.contains("invalid identifier") || lower.contains("invalid input")
    {
        return envelope(
            "invalid_input",
            "22023",
            "invalid input",
            &format!("{context}: {detail}"),
        );
    }
    if lower.contains("read-only transaction") || lower.contains("cannot execute") && lower.contains("read-only") {
        return envelope(
            "read_only_violation",
            "25006",
            "cannot execute write statement in a read-only transaction",
            &format!("{context}: {detail}"),
        );
    }
    let short: String = detail.chars().take(200).collect();
    envelope("statement_failed", "XX000", &format!("{context}: {short}"), &detail)
}

/// Per-call result caps.
#[derive(Debug, Clone, Copy)]
pub struct Caps {
    pub max_rows: usize,
    pub max_bytes: usize,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            max_rows: 10_000,
            max_bytes: 8 * 1024 * 1024,
        }
    }
}

/// Cut `rows` to the caps. Returns the kept rows and a `truncated` flag.
#[must_use]
pub fn cap_rows(rows: Vec<JsonValue>, caps: Caps) -> (Vec<JsonValue>, bool) {
    let total = rows.len();
    let mut bytes = 0usize;
    let mut kept = Vec::new();
    for r in rows.into_iter().take(caps.max_rows) {
        let row_bytes = r.to_string().len();
        bytes = bytes.saturating_add(row_bytes);
        if bytes > caps.max_bytes {
            break;
        }
        kept.push(r);
    }
    let truncated = kept.len() < total;
    (kept, truncated)
}

/// Add `truncated` and a continuation hint to a result payload.
pub fn mark_truncated(payload: &mut JsonValue, truncated: bool, kept: usize) {
    if let Some(o) = payload.as_object_mut() {
        o.insert("truncated".into(), json!(truncated));
        if truncated {
            o.insert(
                "continuation".into(),
                json!(format!(
                    "result cut after {kept} rows; add LIMIT/OFFSET to page through the rest"
                )),
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn ident_allowlist() {
        assert_eq!(quote_ident("Orders").unwrap(), "\"orders\"");
        assert_eq!(quote_ident("t").unwrap(), "\"t\"");
        assert_eq!(quote_ident("s.t").unwrap(), "\"s\".\"t\"");
        assert!(quote_ident("t\"; DROP TABLE x; --").is_err());
        assert!(quote_ident("a.b.c").is_err());
        assert!(quote_ident("1a").is_err());
        assert!(quote_ident("").is_err());
        assert_eq!(branch_ident("_mcp_agent_123").unwrap(), "_mcp_agent_123");
        assert!(branch_ident("bad\"; DROP").is_err());
    }

    #[test]
    fn types() {
        assert_eq!(column_type("VARCHAR(20)").unwrap(), "varchar(20)");
        assert_eq!(column_type("int4[]").unwrap(), "int4[]");
        assert!(column_type("int); DROP TABLE x; --").is_err());
        assert!(column_type("text(1;2)").is_err());
    }

    #[test]
    fn single_statement() {
        assert!(is_single_statement("SELECT 1;"));
        assert!(is_single_statement("SELECT ';' ; -- c"));
        assert!(is_single_statement("SELECT $a$;$a$"));
        assert!(!is_single_statement("SELECT 1; DROP TABLE x"));
        assert!(!is_single_statement("SELECT 1;SELECT 2;"));
        assert!(is_single_statement("SELECT 'it''s' /* ; */ ; /* c */ -- d"));
        assert!(is_single_statement("SELECT $1, $2"));
        assert!(!is_single_statement("SELECT $a$ x $a$; SELECT 2"));
        assert!(!is_single_statement("SELECT $a$ never closed"));
    }

    #[test]
    fn policy() {
        let p = StatementPolicy::with_classes(["select"]);
        assert!(p.check("SELECT 1").is_ok());
        assert_eq!(p.check("DROP TABLE t").unwrap_err().code, "class_refused");
        assert_eq!(p.check("SELECT 1; SELECT 2").unwrap_err().code, "batch_refused");
        assert!(StatementPolicy::allow_all().check("DROP TABLE t").is_ok());
    }

    #[test]
    fn an_allowed_batch_is_classed_statement_by_statement() {
        let mut p = StatementPolicy::with_classes(["select"]);
        p.allow_batches = true;
        assert!(p.check("SELECT 1; SELECT ';' ; -- done").is_ok());
        assert_eq!(p.check("SELECT 1; DROP TABLE t").unwrap_err().code, "class_refused");
        assert_eq!(
            statements("SELECT 1 ; ; /* c */ SELECT 2;"),
            vec!["SELECT 1 ".to_string(), " /* c */ SELECT 2".to_string()]
        );
    }

    #[test]
    fn a_write_inside_a_read_is_classed_by_the_write() {
        assert_eq!(statement_class("SELECT 1"), "select");
        assert_eq!(statement_class("-- c\n  select 'delete' AS \"update\""), "select");
        assert_eq!(statement_class("WITH x AS (SELECT 1) SELECT * FROM x"), "select");
        assert_eq!(statement_class("WITH x AS (SELECT 1) DELETE FROM t"), "delete");
        assert_eq!(
            statement_class("WITH gone AS (DELETE FROM t RETURNING *) SELECT * FROM gone"),
            "delete"
        );
        assert_eq!(statement_class("EXPLAIN ANALYZE UPDATE t SET a = 1"), "update");
        assert_eq!(statement_class("EXPLAIN SELECT 1"), "select");
        assert_eq!(statement_class("INSERT INTO t VALUES (1)"), "insert");
        assert_eq!(
            statement_class("MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE"),
            "insert"
        );
        assert_eq!(statement_class("MERGE BRANCH dev INTO main"), "branch");
        assert_eq!(statement_class("CREATE DATABASE BRANCH dev FROM main"), "branch");
        assert_eq!(statement_class("DROP BRANCH dev"), "branch");
        assert_eq!(statement_class("CREATE TABLE branch (a INT)"), "ddl");
        assert_eq!(statement_class("SET ROLE boss"), "other");
        assert_eq!(statement_class(""), "other");
        let p = StatementPolicy::with_classes(["select"]);
        assert_eq!(
            p.check("WITH gone AS (DELETE FROM t RETURNING *) SELECT * FROM gone")
                .unwrap_err()
                .code,
            "class_refused"
        );
    }

    #[test]
    fn timestamps_and_time_travel_rewrite() {
        assert!(timestamp_literal("2026-01-01T00:00:00Z").is_ok());
        assert!(timestamp_literal("x' OR 1=1 --").is_err());
        assert!(parse_timestamp_param("2026-01-01T00:00:00Z").is_ok());
        assert!(parse_timestamp_param("2026-01-01'; DROP TABLE x; --").is_err());

        let rw = rewrite_time_travel_with_param("SELECT val FROM items WHERE id = 1", 1).unwrap();
        assert_eq!(rw, "SELECT val FROM \"items\" AS OF TIMESTAMP $1 WHERE id = 1");
    }

    #[test]
    fn envelope_hides_detail() {
        let o = engine_error("query", &"relation \"secret\" does not exist");
        assert!(o.is_error);
        assert!(!o.payload.to_string().contains("secret"));
        assert!(o.payload["correlation_id"].is_string());
        assert_eq!(o.payload["sqlstate"], "42501");
        let o2 = engine_error("query", &"permission denied for table secret");
        assert_eq!(o.payload["error"], o2.payload["error"]);
        assert_eq!(o.payload["message"], o2.payload["message"]);
        assert_eq!(o.payload["sqlstate"], o2.payload["sqlstate"]);
    }

    #[test]
    fn caps() {
        let rows: Vec<JsonValue> = (0..10).map(|i| json!({ "i": i })).collect();
        let (k, t) = cap_rows(
            rows.clone(),
            Caps {
                max_rows: 3,
                max_bytes: 1 << 20,
            },
        );
        assert_eq!((k.len(), t), (3, true));
        let (k, t) = cap_rows(
            rows,
            Caps {
                max_rows: 100,
                max_bytes: 20,
            },
        );
        assert!(t && k.len() < 10);
    }
}
