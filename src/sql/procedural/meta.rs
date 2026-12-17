//! Extended routine metadata persisted inline inside a routine's body comment header.
//!
//! `StoredFunction` and `StoredProcedure` keep a fixed positional bincode layout on disk
//! so existing databases and snapshots decode unchanged. Any routine that declares
//! set-returning output (`RETURNS TABLE`, `RETURNS SETOF`), `OUT`/`INOUT` composite
//! output, `SECURITY DEFINER`, `STRICT` (`RETURNS NULL ON NULL INPUT`), a routine-scoped
//! `SET search_path`, or MySQL stored-program characteristics records a structured JSON
//! comment header at the start of its stored body text. `FunctionRegistry::get_function`
//! and `get_procedure` strip that header before returning the routine to callers and
//! catalog views, while `get_function_with_meta` and `get_procedure_with_meta` return both.

use super::ast::{ProceduralBlock, ProceduralStatement};
use crate::sql::logical_plan::{FunctionParam, ParamMode};
use crate::{DataType, Error, Result};
use serde::{Deserialize, Serialize};

/// Prefix and suffix of the SQL block comment carrying [`RoutineMeta`].
/// Deliberately starts with `/* ` (never `<ident>:` or `__`) so keyspace scanners
/// treat it as ordinary SQL text, and `ProceduralParser` skips it as whitespace.
const META_HEADER_OPEN: &str = "/* hdb-routine-meta-v1 ";
const META_HEADER_CLOSE: &str = " */\n";

/// Return shape of a user-defined function beyond a plain scalar `DataType`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum RoutineReturnShape {
    /// Ordinary scalar (or `RETURNS TRIGGER` when `return_type` is `None`).
    #[default]
    Scalar,
    /// `RETURNS VOID`.
    Void,
    /// `RETURNS SETOF <scalar_type>`.
    SetOfScalar(DataType),
    /// `RETURNS SETOF <table_name>` (columns resolved from catalog at query time).
    SetOfTable(String),
    /// `RETURNS SETOF RECORD` (columns resolved from `OUT`/`INOUT` params or column alias list).
    SetOfRecord,
    /// `RETURNS TABLE (col1 type1, col2 type2, ...)`.
    Table(Vec<(String, DataType)>),
    /// Non-set composite return synthesized from 2+ `OUT`/`INOUT` parameters or `RETURNS RECORD`.
    CompositeOut(Vec<(String, DataType)>),
    /// Non-set named composite/table return (`RETURNS <type_name>`).
    CompositeType(String),
    /// `RETURNS refcursor`: keep the returned portal open when the function exits.
    RefCursor,
}

impl RoutineReturnShape {
    /// Whether this function is a set-returning function (`SETOF` or `RETURNS TABLE`).
    pub fn is_set_returning(&self) -> bool {
        matches!(
            self,
            Self::SetOfScalar(_) | Self::SetOfTable(_) | Self::SetOfRecord | Self::Table(_)
        )
    }
}

/// MySQL stored-program metadata for `SHOW CREATE` and `SHOW ... STATUS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MysqlRoutineMeta {
    /// Recorded definer (`user@host`), defaulting to `root@localhost`.
    pub definer: String,
    /// `CONTAINS SQL`, `NO SQL`, `READS SQL DATA`, or `MODIFIES SQL DATA`.
    pub sql_data_access: String,
    /// Whether `DETERMINISTIC` was specified.
    pub deterministic: bool,
    /// Routine `COMMENT '...'` text.
    pub comment: String,
    /// Original MySQL routine body (`BEGIN ... END` or single statement).
    #[serde(default)]
    pub raw_body: String,
    /// Original or normalized MySQL `CREATE` statement for `SHOW CREATE`.
    pub create_sql: String,
}

/// Extended metadata attached to a `StoredFunction` or `StoredProcedure`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RoutineMeta {
    /// Return shape (functions only).
    #[serde(default)]
    pub return_shape: RoutineReturnShape,
    /// `SECURITY DEFINER` (`true`) vs `SECURITY INVOKER` (`false`).
    #[serde(default)]
    pub security_definer: bool,
    /// `STRICT` / `RETURNS NULL ON NULL INPUT`.
    #[serde(default)]
    pub strict_on_null: bool,
    /// Routine-level `SET search_path = ...` schemas.
    #[serde(default)]
    pub search_path: Option<Vec<String>>,
    /// Present when the routine was created in MySQL stored-program dialect.
    #[serde(default)]
    pub mysql: Option<MysqlRoutineMeta>,
    /// Positional `(param_index, lowercase_poly_type)` for PG polymorphic parameters (`anyelement`, `anyarray`, ...).
    #[serde(default)]
    pub polymorphic_params: Vec<(usize, String)>,
    /// Declared polymorphic return type (`anyelement`, `anyarray`, ...), if any.
    #[serde(default)]
    pub polymorphic_return: Option<String>,
    /// Positional `(param_index, lowercase_composite_type)` for composite-array parameters (`comp_t[]`).
    #[serde(default)]
    pub composite_array_params: Vec<(usize, String)>,
    /// Element composite type name when the routine `RETURNS comp_t[]`.
    #[serde(default)]
    pub composite_array_return: Option<String>,
}

impl RoutineMeta {
    /// True when every field is at its default, so no header comment is needed.
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Prepend [`RoutineMeta`] to `raw_body` when `meta` is non-default.
pub fn pack_body(raw_body: &str, meta: &RoutineMeta) -> String {
    let clean = unpack_body(raw_body).0;
    if meta.is_default() {
        return clean.to_string();
    }
    match serde_json::to_string(meta) {
        Ok(json) => {
            // Escape any accidental `*/` inside JSON strings via `\u002a/` so the
            // outer SQL block comment can never terminate early.
            let safe_json = json.replace("*/", "\\u002a/");
            let mut out =
                String::with_capacity(META_HEADER_OPEN.len() + safe_json.len() + META_HEADER_CLOSE.len() + clean.len());
            out.push_str(META_HEADER_OPEN);
            out.push_str(&safe_json);
            out.push_str(META_HEADER_CLOSE);
            out.push_str(clean);
            out
        }
        Err(_) => clean.to_string(),
    }
}

/// Split a stored body into `(clean_body, meta)`. Plain bodies with no header
/// return `(stored_body, RoutineMeta::default())` with zero allocations for the slice.
pub fn unpack_body(stored_body: &str) -> (&str, RoutineMeta) {
    let Some(after_open) = stored_body.strip_prefix(META_HEADER_OPEN) else {
        return (stored_body, RoutineMeta::default());
    };
    let Some(close_pos) = after_open.find(META_HEADER_CLOSE) else {
        return (stored_body, RoutineMeta::default());
    };
    let json_part = after_open.get(..close_pos).unwrap_or("");
    let rest = after_open.get(close_pos + META_HEADER_CLOSE.len()..).unwrap_or("");
    let meta = serde_json::from_str::<RoutineMeta>(json_part).unwrap_or_default();
    (rest, meta)
}

/// Validate `RETURN` vs `RETURN NEXT` / `RETURN QUERY` consistency for a PL/pgSQL function.
pub fn validate_function_return_shape(
    func_name: &str,
    params: &[FunctionParam],
    meta: &RoutineMeta,
    block: &ProceduralBlock,
) -> Result<()> {
    let is_srf = meta.return_shape.is_set_returning();
    let has_out_params = params
        .iter()
        .any(|p| matches!(p.mode, ParamMode::Out | ParamMode::InOut));

    if is_srf {
        if block_returns_value(&block.statements)
            || block.exception_handlers.iter().any(|h| block_returns_value(&h.body))
        {
            return Err(Error::sql_state(
                "42804",
                format!(
                    "Function '{func_name}': RETURN cannot have a parameter in function returning set; \
                     use RETURN NEXT or RETURN QUERY"
                ),
            ));
        }
    } else {
        if let Some(kind) = block_uses_srf_return(&block.statements).or_else(|| {
            block
                .exception_handlers
                .iter()
                .find_map(|h| block_uses_srf_return(&h.body))
        }) {
            return Err(Error::sql_state(
                "42804",
                format!("Function '{func_name}': cannot use {kind} in a non-SETOF function"),
            ));
        }
        if has_out_params
            && (block_returns_value(&block.statements)
                || block.exception_handlers.iter().any(|h| block_returns_value(&h.body)))
        {
            return Err(Error::sql_state(
                "42804",
                format!("Function '{func_name}': RETURN cannot have a parameter in function with OUT parameters"),
            ));
        }
        if matches!(meta.return_shape, RoutineReturnShape::Void)
            && (block_returns_value(&block.statements)
                || block.exception_handlers.iter().any(|h| block_returns_value(&h.body)))
        {
            return Err(Error::sql_state(
                "42804",
                format!("Function '{func_name}': RETURN cannot have a parameter in function returning void"),
            ));
        }
    }
    Ok(())
}

/// Does any statement in `stmts` use `RETURN <expr>` with a value?
fn block_returns_value(stmts: &[ProceduralStatement]) -> bool {
    stmts.iter().any(|stmt| match stmt {
        ProceduralStatement::Return { value } => value.is_some(),
        ProceduralStatement::If {
            then_block,
            elsif_branches,
            else_block,
            ..
        } => {
            block_returns_value(then_block)
                || elsif_branches.iter().any(|(_, b)| block_returns_value(b))
                || else_block.as_deref().is_some_and(block_returns_value)
        }
        ProceduralStatement::Case {
            when_branches,
            else_block,
        }
        | ProceduralStatement::SimpleCase {
            when_branches,
            else_block,
            ..
        } => {
            when_branches.iter().any(|(_, b)| block_returns_value(b))
                || else_block.as_deref().is_some_and(block_returns_value)
        }
        ProceduralStatement::Loop { body, .. }
        | ProceduralStatement::While { body, .. }
        | ProceduralStatement::Repeat { body, .. }
        | ProceduralStatement::ForNumeric { body, .. }
        | ProceduralStatement::ForQuery { body, .. }
        | ProceduralStatement::ForExecute { body, .. }
        | ProceduralStatement::ForEachArray { body, .. } => block_returns_value(body),
        ProceduralStatement::Block(b) => {
            block_returns_value(&b.statements) || b.exception_handlers.iter().any(|h| block_returns_value(&h.body))
        }
        _ => false,
    })
}

/// Does any statement in `stmts` use `RETURN NEXT` or `RETURN QUERY`?
fn block_uses_srf_return(stmts: &[ProceduralStatement]) -> Option<&'static str> {
    for stmt in stmts {
        match stmt {
            ProceduralStatement::ReturnNext { .. } => return Some("RETURN NEXT"),
            ProceduralStatement::ReturnQuery { .. } | ProceduralStatement::ReturnQueryExecute { .. } => {
                return Some("RETURN QUERY")
            }
            ProceduralStatement::If {
                then_block,
                elsif_branches,
                else_block,
                ..
            } => {
                if let Some(k) = block_uses_srf_return(then_block) {
                    return Some(k);
                }
                for (_, b) in elsif_branches {
                    if let Some(k) = block_uses_srf_return(b) {
                        return Some(k);
                    }
                }
                if let Some(b) = else_block {
                    if let Some(k) = block_uses_srf_return(b) {
                        return Some(k);
                    }
                }
            }
            ProceduralStatement::Case {
                when_branches,
                else_block,
            }
            | ProceduralStatement::SimpleCase {
                when_branches,
                else_block,
                ..
            } => {
                for (_, b) in when_branches {
                    if let Some(k) = block_uses_srf_return(b) {
                        return Some(k);
                    }
                }
                if let Some(b) = else_block {
                    if let Some(k) = block_uses_srf_return(b) {
                        return Some(k);
                    }
                }
            }
            ProceduralStatement::Loop { body, .. }
            | ProceduralStatement::While { body, .. }
            | ProceduralStatement::Repeat { body, .. }
            | ProceduralStatement::ForNumeric { body, .. }
            | ProceduralStatement::ForQuery { body, .. }
            | ProceduralStatement::ForExecute { body, .. }
            | ProceduralStatement::ForEachArray { body, .. } => {
                if let Some(k) = block_uses_srf_return(body) {
                    return Some(k);
                }
            }
            ProceduralStatement::Block(b) => {
                if let Some(k) = block_uses_srf_return(&b.statements) {
                    return Some(k);
                }
                for h in &b.exception_handlers {
                    if let Some(k) = block_uses_srf_return(&h.body) {
                        return Some(k);
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// SQL transaction-control boundary inside a routine body (`COMMIT` or full `ROLLBACK`, excluding `ROLLBACK TO [SAVEPOINT]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutineTxnControl {
    Commit,
    Rollback,
}

/// Classify a routine body statement as an intra-routine transaction boundary (`COMMIT`/`ROLLBACK`).
/// Returns `None` for ordinary statements and savepoint rollbacks (`ROLLBACK TO [SAVEPOINT]`).
pub fn classify_routine_txn_control(sql: &str) -> Option<RoutineTxnControl> {
    let body = crate::sql::sql_scan::statement_text(sql);
    let toks = crate::sql::sql_scan::tokens(body);
    let first = toks.first()?;
    if first.is_word(body, "COMMIT") {
        let mut idx = 1usize;
        if toks
            .get(idx)
            .is_some_and(|t| t.is_word(body, "WORK") || t.is_word(body, "TRANSACTION"))
        {
            idx += 1;
        }
        if toks.get(idx).is_some_and(|t| t.is_word(body, "AND")) {
            idx += 1;
            if toks.get(idx).is_some_and(|t| t.is_word(body, "NO")) {
                idx += 1;
            }
            if !toks.get(idx).is_some_and(|t| t.is_word(body, "CHAIN")) {
                return None;
            }
            idx += 1;
        }
        return (idx == toks.len()).then_some(RoutineTxnControl::Commit);
    }
    if first.is_word(body, "ROLLBACK") {
        let mut idx = 1usize;
        if toks
            .get(idx)
            .is_some_and(|t| t.is_word(body, "WORK") || t.is_word(body, "TRANSACTION"))
        {
            idx += 1;
        }
        if toks.get(idx).is_some_and(|t| t.is_word(body, "TO")) {
            return None;
        }
        if toks.get(idx).is_some_and(|t| t.is_word(body, "AND")) {
            idx += 1;
            if toks.get(idx).is_some_and(|t| t.is_word(body, "NO")) {
                idx += 1;
            }
            if !toks.get(idx).is_some_and(|t| t.is_word(body, "CHAIN")) {
                return None;
            }
            idx += 1;
        }
        return (idx == toks.len()).then_some(RoutineTxnControl::Rollback);
    }
    None
}

/// Does a procedural block possibly invoke transaction control (`COMMIT`/`ROLLBACK`, dynamic `EXECUTE`, or nested `CALL`)?
pub fn block_may_perform_txn_control(block: &ProceduralBlock) -> bool {
    stmts_may_perform_txn_control(&block.statements)
}

fn stmts_may_perform_txn_control(stmts: &[ProceduralStatement]) -> bool {
    stmts.iter().any(|stmt| match stmt {
        ProceduralStatement::Execute { sql, .. } => classify_routine_txn_control(sql).is_some(),
        ProceduralStatement::ExecuteDynamic { .. } | ProceduralStatement::Call { .. } => true,
        ProceduralStatement::Block(b) => block_may_perform_txn_control(b),
        ProceduralStatement::If {
            then_block,
            elsif_branches,
            else_block,
            ..
        } => {
            stmts_may_perform_txn_control(then_block)
                || elsif_branches
                    .iter()
                    .any(|(_, b)| stmts_may_perform_txn_control(b))
                || else_block.as_deref().is_some_and(stmts_may_perform_txn_control)
        }
        ProceduralStatement::Case {
            when_branches,
            else_block,
        }
        | ProceduralStatement::SimpleCase {
            when_branches,
            else_block,
            ..
        } => {
            when_branches
                .iter()
                .any(|(_, b)| stmts_may_perform_txn_control(b))
                || else_block.as_deref().is_some_and(stmts_may_perform_txn_control)
        }
        ProceduralStatement::Loop { body, .. }
        | ProceduralStatement::While { body, .. }
        | ProceduralStatement::Repeat { body, .. }
        | ProceduralStatement::ForNumeric { body, .. }
        | ProceduralStatement::ForQuery { body, .. }
        | ProceduralStatement::ForExecute { body, .. }
        | ProceduralStatement::ForEachArray { body, .. } => stmts_may_perform_txn_control(body),
        _ => false,
    })
}

/// Does a procedural block perform DML, dynamic SQL, or exception savepoints,
/// meaning an autocommit UDF invocation should bind a statement-scoped transaction?
pub fn block_needs_statement_txn(block: &ProceduralBlock) -> bool {
    !block.exception_handlers.is_empty() || !block.continue_handlers.is_empty() || stmts_need_txn(&block.statements)
}

fn stmts_need_txn(stmts: &[ProceduralStatement]) -> bool {
    stmts.iter().any(|stmt| match stmt {
        ProceduralStatement::Execute { sql, .. } => {
            let trimmed = sql.trim_start();
            !(crate::starts_with_icase(trimmed, "SELECT")
                || crate::starts_with_icase(trimmed, "VALUES")
                || crate::starts_with_icase(trimmed, "SHOW"))
        }
        ProceduralStatement::ExecuteDynamic { .. }
        | ProceduralStatement::ReturnQueryExecute { .. }
        | ProceduralStatement::ForExecute { .. }
        | ProceduralStatement::OpenCursor { .. }
        | ProceduralStatement::FetchCursor { .. }
        | ProceduralStatement::CloseCursor { .. }
        | ProceduralStatement::Call { .. } => true,
        ProceduralStatement::Block(b) => block_needs_statement_txn(b),
        ProceduralStatement::If {
            then_block,
            elsif_branches,
            else_block,
            ..
        } => {
            stmts_need_txn(then_block)
                || elsif_branches.iter().any(|(_, b)| stmts_need_txn(b))
                || else_block.as_deref().is_some_and(stmts_need_txn)
        }
        ProceduralStatement::Case {
            when_branches,
            else_block,
        }
        | ProceduralStatement::SimpleCase {
            when_branches,
            else_block,
            ..
        } => when_branches.iter().any(|(_, b)| stmts_need_txn(b)) || else_block.as_deref().is_some_and(stmts_need_txn),
        ProceduralStatement::Loop { body, .. }
        | ProceduralStatement::While { body, .. }
        | ProceduralStatement::Repeat { body, .. }
        | ProceduralStatement::ForNumeric { body, .. }
        | ProceduralStatement::ForQuery { body, .. }
        | ProceduralStatement::ForEachArray { body, .. } => stmts_need_txn(body),
        _ => false,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn default_meta_packs_to_unchanged_body() {
        let raw = "SELECT $1 + 1";
        assert_eq!(pack_body(raw, &RoutineMeta::default()), raw);
        let (clean, meta) = unpack_body(raw);
        assert_eq!(clean, raw);
        assert!(meta.is_default());
    }

    #[test]
    fn non_default_meta_round_trips_even_with_block_comment_close() {
        let meta = RoutineMeta {
            return_shape: RoutineReturnShape::Table(vec![
                ("id".to_string(), DataType::Int4),
                ("note".to_string(), DataType::Text),
            ]),
            security_definer: true,
            strict_on_null: false,
            search_path: Some(vec!["app".to_string(), "public".to_string()]),
            mysql: Some(MysqlRoutineMeta {
                definer: "admin@%".to_string(),
                sql_data_access: "READS SQL DATA".to_string(),
                deterministic: true,
                comment: "tricky */ comment".to_string(),
                raw_body: "RETURN 1".to_string(),
                create_sql: "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1".to_string(),
            }),
            polymorphic_params: Vec::new(),
            polymorphic_return: None,
            composite_array_params: Vec::new(),
            composite_array_return: None,
        };
        let packed = pack_body("BEGIN RETURN NEXT; END", &meta);
        let (clean, decoded) = unpack_body(&packed);
        assert_eq!(clean, "BEGIN RETURN NEXT; END");
        assert_eq!(decoded, meta);
    }
}
