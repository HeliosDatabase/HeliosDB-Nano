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
        out.push(format!("\"{p}\""));
    }
    Ok(out.join("."))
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
    let (base, args) = match body.find('(') {
        Some(i) => {
            let rest = &body[i..];
            let inner = rest
                .strip_prefix('(')
                .and_then(|r| r.strip_suffix(')'))
                .ok_or_else(|| GovError::invalid("invalid type"))?;
            if inner.is_empty() || !inner.chars().all(|c| c.is_ascii_digit() || c == ',') {
                return Err(GovError::invalid("invalid type"));
            }
            (body[..i].trim(), Some(inner))
        }
        None => (body.trim(), None),
    };
    if !TYPE_ALLOW.contains(&base) {
        return Err(GovError::invalid("type not allowed"));
    }
    let mut out = base.to_string();
    if let Some(a) = args {
        out.push_str(&format!("({a})"));
    }
    if array {
        out.push_str("[]");
    }
    Ok(out)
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

/// Strip leading whitespace and comments; returns the rest.
fn skip_noise(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(r) = s.strip_prefix("--") {
            s = r.find('\n').map_or("", |i| &r[i + 1..]);
        } else if let Some(r) = s.strip_prefix("/*") {
            s = r.find("*/").map_or("", |i| &r[i + 2..]);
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
    let b: Vec<char> = sql.chars().collect();
    let mut i = 0;
    let mut seen_semi = false;
    while i < b.len() {
        let c = b[i];
        if seen_semi && !c.is_whitespace() {
            // anything after the first terminator (other than comments)
            let rest: String = b[i..].iter().collect();
            return skip_noise(&rest).is_empty();
        }
        match c {
            '\'' | '"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == c {
                        if b.get(i + 1) == Some(&c) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    i += 1;
                }
            }
            '$' => {
                // dollar quote: $tag$ ... $tag$
                let mut j = i + 1;
                while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == '_') {
                    j += 1;
                }
                if b.get(j) == Some(&'$') {
                    let tag: String = b[i..=j].iter().collect();
                    let rest: String = b[j + 1..].iter().collect();
                    match rest.find(&tag) {
                        Some(k) => i = j + 1 + rest[..k].chars().count() + tag.chars().count() - 1,
                        None => return false,
                    }
                }
            }
            '-' if b.get(i + 1) == Some(&'-') => {
                while i < b.len() && b[i] != '\n' {
                    i += 1;
                }
            }
            '/' if b.get(i + 1) == Some(&'*') => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == '*' && b[i + 1] == '/') {
                    i += 1;
                }
                i += 1;
            }
            ';' => seen_semi = true,
            _ => {}
        }
        i += 1;
    }
    true
}

/// Statement classes a role policy can allow.
#[must_use]
pub fn statement_class(sql: &str) -> &'static str {
    let s = skip_noise(sql);
    let word: String = s.chars().take_while(|c| c.is_ascii_alphabetic()).collect();
    match word.to_ascii_lowercase().as_str() {
        "select" | "with" | "show" | "explain" | "values" | "table" => "select",
        "insert" | "merge" | "copy" => "insert",
        "update" => "update",
        "delete" | "truncate" => "delete",
        "create" | "alter" | "drop" | "comment" | "grant" | "revoke" => "ddl",
        "use" | "branch" => "branch",
        _ => "other",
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
            if !allow.contains(statement_class(sql)) {
                return Err(GovError {
                    code: "class_refused",
                    sqlstate: "42501",
                    message: "statement class not allowed for this role".into(),
                });
            }
        }
        Ok(())
    }
}

/// Build the stable error envelope. The full detail goes to the log under the
/// correlation id; the agent sees only the code, SQLSTATE class, a short safe
/// message and the id.
#[must_use]
pub fn envelope(code: &str, sqlstate: &str, safe: &str, detail: &str) -> ToolOutcome {
    let id = uuid::Uuid::new_v4().simple().to_string();
    tracing::warn!(correlation_id = %id, code, sqlstate, detail, "mcp tool error");
    ToolOutcome {
        is_error: true,
        payload: json!({
            "error": safe,
            "code": code,
            "sqlstate_class": sqlstate.get(..2).unwrap_or("XX"),
            "correlation_id": id,
        }),
    }
}

/// Error from a refusal.
#[must_use]
pub fn refusal(e: &GovError) -> ToolOutcome {
    envelope(e.code, e.sqlstate, &e.message, &e.message)
}

/// Map an engine error to an envelope. Permission and missing-object
/// failures collapse into one message so existence is not revealed.
#[must_use]
pub fn engine_error(context: &str, err: &dyn std::fmt::Display) -> ToolOutcome {
    let detail = err.to_string();
    let lower = detail.to_ascii_lowercase();
    if lower.contains("permission denied")
        || lower.contains("does not exist")
        || lower.contains("not found")
        || lower.contains("no such")
    {
        return envelope(
            "permission_or_missing",
            "42501",
            "permission denied or object does not exist",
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
        bytes += r.to_string().len();
        if bytes > caps.max_bytes && !kept.is_empty() {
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
mod tests {
    use super::*;

    #[test]
    fn ident_allowlist() {
        assert_eq!(quote_ident("t").unwrap(), "\"t\"");
        assert_eq!(quote_ident("s.t").unwrap(), "\"s\".\"t\"");
        assert!(quote_ident("t\"; DROP TABLE x; --").is_err());
        assert!(quote_ident("a.b.c").is_err());
        assert!(quote_ident("1a").is_err());
        assert!(quote_ident("").is_err());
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
    fn timestamps() {
        assert!(timestamp_literal("2026-01-01T00:00:00Z").is_ok());
        assert!(timestamp_literal("x' OR 1=1 --").is_err());
    }

    #[test]
    fn envelope_hides_detail() {
        let o = engine_error("query", &"relation \"secret\" does not exist");
        assert!(o.is_error);
        assert!(!o.payload.to_string().contains("secret"));
        assert!(o.payload["correlation_id"].is_string());
        let o2 = engine_error("query", &"permission denied for table secret");
        assert_eq!(o.payload["error"], o2.payload["error"]);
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
