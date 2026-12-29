#![forbid(unsafe_code)]
//! Execution and planning helpers for PostgreSQL 18 table inheritance (`INHERITS`,
//! `ONLY`) and rewrite rules (`CREATE RULE`).

use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;

use crate::sql::logical_plan::{ColumnDef, LogicalExpr, LogicalPlan, ReturningItem};
use crate::sql::{Evaluator, Parser, Planner};
use crate::storage::pg_objects::RuleDef;
use crate::storage::{self, Catalog};
use crate::{EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

const MAX_RULE_RECURSION_DEPTH: usize = 4;

thread_local! {
    static RULE_EXEC_DEPTH: Cell<usize> = const { Cell::new(0) };
    static BYPASS_RULES_DEPTH: Cell<usize> = const { Cell::new(0) };
    static SELECT_RULE_DEPTH: Cell<usize> = const { Cell::new(0) };
}

pub struct DepthGuard(&'static std::thread::LocalKey<Cell<usize>>);

impl Drop for DepthGuard {
    fn drop(&mut self) {
        self.0.with(|c| c.set(c.get().saturating_sub(1)));
    }
}

fn enter_select_rule_guard() -> Result<DepthGuard> {
    let next = SELECT_RULE_DEPTH.with(|c| {
        let n = c.get().saturating_add(1);
        c.set(n);
        n
    });
    let guard = DepthGuard(&SELECT_RULE_DEPTH);
    if next > MAX_RULE_RECURSION_DEPTH {
        return Err(Error::sql_state(
            "54001",
            "infinite recursion detected in rules for relation",
        ));
    }
    Ok(guard)
}

fn enter_rule_exec_guard() -> Result<DepthGuard> {
    let next = RULE_EXEC_DEPTH.with(|c| {
        let n = c.get().saturating_add(1);
        c.set(n);
        n
    });
    let guard = DepthGuard(&RULE_EXEC_DEPTH);
    if next > MAX_RULE_RECURSION_DEPTH {
        return Err(Error::sql_state("54001", "infinite recursion detected in rules"));
    }
    Ok(guard)
}

pub type SetAsideForUserCode = crate::user_code::CellSetAside<usize>;

/// The rules of the tables a routine names hold for its statements ([`crate::user_code`]).
pub fn set_aside_for_user_code() -> SetAsideForUserCode {
    crate::user_code::CellSetAside::of(&BYPASS_RULES_DEPTH)
}

/// Until this drops, the statements of this thread run as they are, whatever rules their
/// tables have: these were applied already, or the statement is on a partition on behalf of
/// the table above it, whose rules are the ones that count.
pub fn enter_bypass_rules_guard() -> DepthGuard {
    BYPASS_RULES_DEPTH.with(|c| c.set(c.get().saturating_add(1)));
    DepthGuard(&BYPASS_RULES_DEPTH)
}

#[inline]
fn rules_bypassed() -> bool {
    BYPASS_RULES_DEPTH.with(|c| c.get() > 0)
}

fn resolve_inherit_parent_name(catalog: &Catalog<'_>, child_key: &str, raw_parent: &str) -> Result<String> {
    if raw_parent.contains('.') {
        if catalog.table_exists(raw_parent)? {
            return Ok(raw_parent.to_string());
        }
        return Err(Error::sql_state(
            "42P01",
            format!("relation \"{raw_parent}\" does not exist"),
        ));
    }
    if let Some((schema_prefix, _)) = child_key.split_once('.') {
        let scoped = format!("{schema_prefix}.{raw_parent}");
        if catalog.table_exists(&scoped)? {
            return Ok(scoped);
        }
    }
    if catalog.table_exists(raw_parent)? {
        return Ok(raw_parent.to_string());
    }
    Err(Error::sql_state(
        "42P01",
        format!("relation \"{raw_parent}\" does not exist"),
    ))
}

fn column_to_inherited_def(col: &crate::Column) -> ColumnDef {
    let default = col
        .default_expr
        .as_deref()
        .and_then(|json| serde_json::from_str::<LogicalExpr>(json).ok());
    ColumnDef {
        name: col.name.clone(),
        data_type: col.data_type.clone(),
        not_null: !col.nullable,
        primary_key: false,
        unique: false,
        default,
        storage_mode: col.storage_mode,
        is_identity: false,
        identity: None,
    }
}

/// Resolves `INHERITS (parent, ...)` from `original_sql` and merges inherited parent
/// columns ahead of child column definitions, enforcing PostgreSQL `42P01` and `42804`.
pub fn merge_inherits_column_defs(
    catalog: &Catalog<'_>,
    child_table_name: &str,
    original_sql: &str,
    child_columns: Vec<ColumnDef>,
) -> Result<(Vec<String>, Vec<ColumnDef>)> {
    let raw_parents = Parser::extract_inherits_parents(original_sql);
    if raw_parents.is_empty() {
        return Ok((Vec::new(), child_columns));
    }

    let mut resolved_parents = Vec::with_capacity(raw_parents.len());
    let mut merged: Vec<ColumnDef> = Vec::new();
    let mut seen_parents = HashSet::new();

    for raw_p in raw_parents {
        let parent_name = resolve_inherit_parent_name(catalog, child_table_name, &raw_p)?;
        if parent_name.eq_ignore_ascii_case(child_table_name) {
            return Err(Error::sql_state(
                "42P16",
                format!("relation \"{child_table_name}\" cannot inherit from itself"),
            ));
        }
        if !seen_parents.insert(parent_name.to_ascii_lowercase()) {
            return Err(Error::sql_state(
                "42P07",
                format!("inherited relation \"{parent_name}\" duplicated"),
            ));
        }
        let parent_schema = catalog.get_table_schema(&parent_name)?;
        // The key the parent's row counter numbers: the child, which has no key of its
        // own, takes its values there too.
        let counted = match crate::serial_columns::row_counter_column(&parent_schema) {
            Some(key) if catalog.is_identity_column(&parent_name, &key.name)? => Some((
                key.name.clone(),
                crate::serial_columns::nextval_of(&format!("{parent_name}_{}_seq", key.name)),
            )),
            _ => None,
        };
        resolved_parents.push(parent_name);

        for pcol in &parent_schema.columns {
            if let Some(existing) = merged.iter_mut().find(|c| c.name.eq_ignore_ascii_case(&pcol.name)) {
                if existing.data_type != pcol.data_type {
                    return Err(Error::sql_state(
                        "42804",
                        format!(
                            "inherited column \"{}\" has conflicting types {:?} and {:?}",
                            pcol.name, existing.data_type, pcol.data_type
                        ),
                    ));
                }
                existing.not_null |= !pcol.nullable;
                if existing.default.is_none() {
                    existing.default = pcol
                        .default_expr
                        .as_deref()
                        .and_then(|json| serde_json::from_str::<LogicalExpr>(json).ok());
                }
            } else {
                let mut inherited = column_to_inherited_def(pcol);
                if let Some((_, default)) = counted.as_ref().filter(|(key, _)| *key == pcol.name) {
                    inherited.default = Some(default.clone());
                }
                merged.push(inherited);
            }
        }
    }

    for ccol in child_columns {
        if let Some(existing) = merged.iter_mut().find(|c| c.name.eq_ignore_ascii_case(&ccol.name)) {
            if existing.data_type != ccol.data_type {
                return Err(Error::sql_state(
                    "42804",
                    format!(
                        "column \"{}\" cannot change inherited type {:?} to {:?}",
                        ccol.name, existing.data_type, ccol.data_type
                    ),
                ));
            }
            existing.not_null |= ccol.not_null;
            existing.primary_key |= ccol.primary_key;
            existing.unique |= ccol.unique;
            existing.is_identity |= ccol.is_identity;
            if ccol.default.is_some() || ccol.is_identity {
                // A SERIAL or IDENTITY column of the child's own is numbered apart.
                existing.default = ccol.default;
                existing.identity = ccol.identity;
            }
            if ccol.storage_mode != crate::ColumnStorageMode::Default {
                existing.storage_mode = ccol.storage_mode;
            }
        } else {
            merged.push(ccol);
        }
    }

    Ok((resolved_parents, merged))
}

/// Validates and stages `meta:inherits:<child>` into `ddl` during `CREATE TABLE`.
pub fn stage_create_table_inherits(
    catalog: &Catalog<'_>,
    child_table_name: &str,
    child_schema: &Schema,
    original_sql: Option<&str>,
    ddl: &mut storage::DdlBatch<'_>,
) -> Result<()> {
    let Some(raw_sql) = original_sql else {
        return Ok(());
    };
    let raw_parents = Parser::extract_inherits_parents(raw_sql);
    if raw_parents.is_empty() {
        return Ok(());
    }

    let mut resolved = Vec::with_capacity(raw_parents.len());
    for raw_p in raw_parents {
        let parent_name = resolve_inherit_parent_name(catalog, child_table_name, &raw_p)?;
        let parent_schema = catalog.get_table_schema(&parent_name)?;
        for pcol in &parent_schema.columns {
            let child_col = child_schema
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(&pcol.name))
                .ok_or_else(|| {
                    Error::sql_state(
                        "42703",
                        format!(
                            "child table \"{child_table_name}\" missing inherited column \"{}\"",
                            pcol.name
                        ),
                    )
                })?;
            if child_col.data_type != pcol.data_type {
                return Err(Error::sql_state(
                    "42804",
                    format!(
                        "column \"{}\" conflicts with inherited type {:?}",
                        pcol.name, pcol.data_type
                    ),
                ));
            }
        }
        resolved.push(parent_name.to_ascii_lowercase());
    }

    let child_norm = child_table_name.trim().to_ascii_lowercase();
    let child_norm = child_norm.strip_prefix("public.").unwrap_or(&child_norm);
    let key = format!("meta:inherits:{child_norm}").into_bytes();
    let bytes = bincode::serialize(&resolved).map_err(|e| Error::storage(format!("inherits serialize error: {e}")))?;
    ddl.put(key, &bytes)?;
    ddl.on_commit_engine(|s| {
        s.refresh_inherits_and_rules_flags();
        s.bump_schema_generation();
    });
    ddl.on_abort_engine(|s| {
        s.refresh_inherits_and_rules_flags();
    });
    Ok(())
}

/// Checks for enabled `ON SELECT DO INSTEAD` rules or `INHERITS` descendants when planning a table scan.
pub fn expand_table_scan_rule_or_inherits(
    planner: &Planner<'_>,
    catalog: &Catalog<'_>,
    table_name: &str,
    alias_name: &str,
    only: bool,
    as_of: &Option<crate::sql::logical_plan::AsOfClause>,
) -> Result<Option<LogicalPlan>> {
    let storage = catalog.storage();

    if storage.has_any_rules() {
        let rules = catalog.list_rules_for_table(table_name)?;
        if let Some(rule) = rules
            .into_iter()
            .find(|r| r.enabled != 'D' && r.instead && r.event.eq_ignore_ascii_case("SELECT"))
        {
            let _guard = enter_select_rule_guard()?;
            let Some(action_sql) = rule.actions_sql.first() else {
                let schema = Arc::new(catalog.get_table_schema(table_name)?);
                return Ok(Some(LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::Scan {
                        table_name: table_name.to_string(),
                        alias: Some(alias_name.to_string()),
                        schema,
                        projection: None,
                        as_of: as_of.clone(),
                    }),
                    predicate: LogicalExpr::Literal(Value::Boolean(false)),
                }));
            };
            let parser = Parser::new();
            let stmts = parser.parse(action_sql)?;
            let Some(sqlparser::ast::Statement::Query(query)) = stmts.into_iter().next() else {
                return Err(Error::sql_state(
                    "0A000",
                    "ON SELECT rule action must be a SELECT query",
                ));
            };
            let rule_plan = planner.query_to_plan(*query)?;
            let stamped = Planner::stamp_derived_plan(rule_plan, alias_name, &[])?;
            return Ok(Some(stamped));
        }
    }

    if only || !storage.has_any_inherits() {
        return Ok(None);
    }

    let descendants = catalog.get_inherits_descendants(table_name)?;
    if descendants.is_empty() {
        return Ok(None);
    }

    let parent_schema = Arc::new(catalog.get_table_schema(table_name)?);
    let mut union_branches = Vec::with_capacity(descendants.len() + 1);
    union_branches.push(LogicalPlan::Scan {
        table_name: table_name.to_string(),
        alias: None,
        schema: Arc::clone(&parent_schema),
        projection: None,
        as_of: as_of.clone(),
    });

    for child_name in descendants {
        let child_schema = Arc::new(catalog.get_table_schema(&child_name)?);
        let child_scan = LogicalPlan::Scan {
            table_name: child_name,
            alias: None,
            schema: Arc::clone(&child_schema),
            projection: None,
            as_of: as_of.clone(),
        };
        let mut exprs = Vec::with_capacity(parent_schema.columns.len());
        let mut aliases = Vec::with_capacity(parent_schema.columns.len());
        for pcol in &parent_schema.columns {
            if let Some(cidx) = child_schema.get_column_index(&pcol.name) {
                let col_expr = LogicalExpr::Column {
                    table: None,
                    name: pcol.name.clone(),
                };
                let child_dt = child_schema
                    .columns
                    .get(cidx)
                    .map(|c| &c.data_type)
                    .unwrap_or(&pcol.data_type);
                if *child_dt != pcol.data_type {
                    exprs.push(LogicalExpr::Cast {
                        expr: Box::new(col_expr),
                        data_type: pcol.data_type.clone(),
                    });
                } else {
                    exprs.push(col_expr);
                }
            } else {
                exprs.push(LogicalExpr::Literal(Value::Null));
            }
            aliases.push(pcol.name.clone());
        }
        union_branches.push(LogicalPlan::Project {
            input: Box::new(child_scan),
            exprs,
            aliases,
            distinct: false,
            distinct_on: None,
            source_alias: None,
        });
    }
    let combined = LogicalPlan::balanced_union(union_branches, true);

    let stamped = Planner::stamp_derived_plan(combined, alias_name, &[])?;
    Ok(Some(stamped))
}

fn quote_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn sql_literal_for_value(val: &Value) -> String {
    match val {
        Value::Null => "NULL".to_string(),
        Value::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Int2(i) => i.to_string(),
        Value::Int4(i) => i.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Float4(f) => {
            if f.is_finite() {
                format!("{f}")
            } else {
                format!("{}::float4", quote_sql_string(&f.to_string()))
            }
        }
        Value::Float8(f) => {
            if f.is_finite() {
                format!("{f}")
            } else {
                format!("{}::float8", quote_sql_string(&f.to_string()))
            }
        }
        Value::Numeric(s) => format!("{}::numeric", quote_sql_string(s)),
        Value::String(s) => quote_sql_string(s),
        Value::Date(d) => format!("{}::date", quote_sql_string(&d.to_string())),
        Value::Time(t) => format!("{}::time", quote_sql_string(&t.to_string())),
        Value::Timestamp(dt) => format!("{}::timestamptz", quote_sql_string(&dt.to_rfc3339())),
        Value::Interval(us) => format!("'{} microseconds'::interval", us),
        Value::Uuid(u) => format!("{}::uuid", quote_sql_string(&u.to_string())),
        Value::Json(j) => format!("{}::jsonb", quote_sql_string(j)),
        Value::PgScalar(sc) => {
            let dt = sc.0.data_type();
            format!("{}::{dt}", quote_sql_string(&sc.0.to_pg_text()))
        }
        _ => quote_sql_string(&val.to_string()),
    }
}

fn read_sql_ident(sql: &str, bytes: &[u8], start: usize) -> Option<(String, usize)> {
    let first = *bytes.get(start)?;
    if first == b'"' {
        let mut i = start + 1;
        let mut ident = String::new();
        while let Some(&b) = bytes.get(i) {
            if b == b'"' {
                i += 1;
                if bytes.get(i) == Some(&b'"') {
                    ident.push('"');
                    i += 1;
                    continue;
                }
                return Some((ident, i));
            }
            if let Some(ch) = sql.get(i..)?.chars().next() {
                ident.push(ch);
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        return None;
    }
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    let mut i = start + 1;
    while bytes
        .get(i)
        .is_some_and(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
    {
        i += 1;
    }
    let ident = sql.get(start..i)?.to_ascii_lowercase();
    Some((ident, i))
}

fn substitute_rule_row_refs(sql: &str, schema: &Schema, old_row: Option<&Tuple>, new_row: Option<&Tuple>) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut i = 0usize;
    let mut copied = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b == b'\'' {
            i += 1;
            while let Some(&cb) = bytes.get(i) {
                i += 1;
                if cb == b'\'' && bytes.get(i) == Some(&b'\'') {
                    i += 1;
                    continue;
                }
                if cb == b'\'' {
                    break;
                }
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while let Some(&cb) = bytes.get(i) {
                i += 1;
                if cb == b'"' && bytes.get(i) == Some(&b'"') {
                    i += 1;
                    continue;
                }
                if cb == b'"' {
                    break;
                }
            }
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while bytes.get(i).is_some_and(|&cb| cb != b'\n') {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() {
                if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }

        let boundary_left = i == 0
            || !bytes
                .get(i - 1)
                .is_some_and(|&pb| pb.is_ascii_alphanumeric() || pb == b'_' || pb == b'.');
        if boundary_left
            && ((bytes.get(i..i + 4).is_some_and(|s| s.eq_ignore_ascii_case(b"NEW.")) && new_row.is_some())
                || (bytes.get(i..i + 4).is_some_and(|s| s.eq_ignore_ascii_case(b"OLD.")) && old_row.is_some()))
        {
            let is_new = bytes.get(i..i + 3).is_some_and(|s| s.eq_ignore_ascii_case(b"NEW"));
            if let Some((col_name, after_col)) = read_sql_ident(sql, bytes, i + 4) {
                if let Some(col_idx) = schema.get_column_index(&col_name) {
                    let val = if is_new {
                        new_row.and_then(|t| t.values.get(col_idx)).unwrap_or(&Value::Null)
                    } else {
                        old_row.and_then(|t| t.values.get(col_idx)).unwrap_or(&Value::Null)
                    };
                    out.push_str(sql.get(copied..i).unwrap_or_default());
                    crate::sql::interpolate::push_literal(&mut out, &sql_literal_for_value(val));
                    copied = after_col;
                    i = after_col;
                    continue;
                }
            }
        }
        i += 1;
    }

    out.push_str(sql.get(copied..).unwrap_or_default());
    out
}

fn eval_rule_condition_on_row(
    db: &EmbeddedDatabase,
    where_sql: &str,
    schema: &Schema,
    old_row: Option<&Tuple>,
    new_row: Option<&Tuple>,
    txn: Option<&storage::Transaction>,
) -> Result<bool> {
    let _user_code = crate::user_code::UserCode::starts();
    let rewritten = substitute_rule_row_refs(where_sql, schema, old_row, new_row);
    let check_sql = format!("SELECT COALESCE(({rewritten})::boolean, false)");
    let rows = db.query_sql_in_active_txn(&check_sql, txn)?;
    Ok(matches!(
        rows.first().and_then(|r| r.values.first()),
        Some(Value::Boolean(true))
    ))
}

fn execute_rule_actions(
    db: &EmbeddedDatabase,
    actions: &[String],
    schema: &Schema,
    old_row: Option<&Tuple>,
    new_row: Option<&Tuple>,
    txn: Option<&storage::Transaction>,
) -> Result<()> {
    // The user wrote the action: it runs with the session's own rights and policies, also
    // when the statement it hangs on is one the engine makes.
    let _user_code = crate::user_code::UserCode::starts();
    for raw_action in actions {
        let rewritten = substitute_rule_row_refs(raw_action, schema, old_row, new_row);
        if rewritten.trim().is_empty() {
            continue;
        }
        db.execute_sql_in_active_txn(&rewritten, txn)?;
    }
    Ok(())
}

fn run_plan_bypassing_rules(
    db: &EmbeddedDatabase,
    plan: &LogicalPlan,
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<(u64, Vec<Tuple>)> {
    let _bypass = enter_bypass_rules_guard();
    db.execute_plan_with_params_with_sql(plan, params, txn, None)
}

fn build_insert_candidate_tuples(
    db: &EmbeddedDatabase,
    schema: &Schema,
    table_name: &str,
    columns: &Option<Vec<String>>,
    values: &[Vec<LogicalExpr>],
    params: &[Value],
) -> Result<Vec<Tuple>> {
    let empty_schema = Arc::new(Schema { columns: vec![] });
    let evaluator = Evaluator::with_parameters(empty_schema, params.to_vec());
    let empty_tuple = Tuple::new(vec![]);
    let col_indices = EmbeddedDatabase::resolve_insert_column_indices(schema, columns.as_ref(), table_name)?;
    let default_exprs: Vec<Option<LogicalExpr>> = schema
        .columns
        .iter()
        .map(|col| {
            col.default_expr
                .as_deref()
                .and_then(|json| serde_json::from_str::<LogicalExpr>(json).ok())
        })
        .collect();

    let mut out = Vec::with_capacity(values.len());
    for row_exprs in values {
        let mut tuple_vals = vec![Value::Null; schema.columns.len()];
        for (pos, expr) in row_exprs.iter().enumerate() {
            let target_idx = match &col_indices {
                Some(map) => *map
                    .get(pos)
                    .ok_or_else(|| Error::query_execution("INSERT VALUES column count exceeds target columns"))?,
                None => pos,
            };
            let val = if matches!(expr, LogicalExpr::DefaultValue) {
                match default_exprs.get(target_idx).and_then(|d| d.as_ref()) {
                    Some(def_expr) => evaluator.evaluate(def_expr, &empty_tuple)?,
                    None => Value::Null,
                }
            } else {
                evaluator.evaluate(expr, &empty_tuple)?
            };
            if let Some(slot) = tuple_vals.get_mut(target_idx) {
                let col_type = &schema
                    .columns
                    .get(target_idx)
                    .ok_or_else(|| Error::internal("column index out of bounds"))?
                    .data_type;
                *slot = if val == Value::Null {
                    Value::Null
                } else {
                    evaluator.cast_value(val, col_type)?
                };
            }
        }
        if let Some(ref map) = col_indices {
            let supplied: HashSet<usize> = map.iter().copied().collect();
            for (idx, slot) in tuple_vals.iter_mut().enumerate() {
                if !supplied.contains(&idx) {
                    if let Some(def_expr) = default_exprs.get(idx).and_then(|d| d.as_ref()) {
                        let v = evaluator.evaluate(def_expr, &empty_tuple)?;
                        if v != Value::Null {
                            let col_type = &schema
                                .columns
                                .get(idx)
                                .ok_or_else(|| Error::internal("col idx"))?
                                .data_type;
                            *slot = evaluator.cast_value(v, col_type)?;
                        }
                    }
                }
            }
        }
        out.push(Tuple::new(tuple_vals));
    }
    let _ = db;
    Ok(out)
}

fn scan_matching_old_rows(
    db: &EmbeddedDatabase,
    table_name: &str,
    schema: &Schema,
    selection: Option<&LogicalExpr>,
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<Vec<Tuple>> {
    let base = if let Some(view) = db.storage.branch_view()? {
        view.scan(txn, table_name, schema)?
    } else if let Some(active_txn) = txn.filter(|_| !db.storage.is_branch_active()) {
        if active_txn.has_writes_for_table(table_name) {
            let committed = db.storage.scan_table_branch_aware(table_name)?;
            active_txn.merge_with_write_set_shaped(
                table_name,
                committed,
                &db.storage.row_shape(table_name, schema.columns.len())?,
            )?
        } else {
            db.storage.scan_table_branch_aware(table_name)?
        }
    } else {
        db.storage.scan_table_branch_aware(table_name)?
    };

    let Some(pred) = selection else {
        return Ok(base);
    };
    let eval_schema = Arc::new(schema.clone().with_source_table_name(table_name));
    let evaluator = Evaluator::with_parameters(eval_schema, params.to_vec());
    let mut matched = Vec::new();
    for row in base {
        if matches!(evaluator.evaluate(pred, &row)?, Value::Boolean(true)) {
            matched.push(row);
        }
    }
    Ok(matched)
}

fn apply_update_assignments_preview(
    old: &Tuple,
    schema: &Schema,
    table_name: &str,
    assignments: &[(String, LogicalExpr)],
    params: &[Value],
) -> Result<Tuple> {
    let eval_schema = Arc::new(schema.clone().with_source_table_name(table_name));
    let evaluator = Evaluator::with_parameters(eval_schema, params.to_vec());
    let mut updated = old.clone();
    for (col_name, expr) in assignments {
        if let Some(col_idx) = schema.get_column_index(col_name) {
            let raw = evaluator.evaluate(expr, old)?;
            let val = if raw == Value::Null {
                Value::Null
            } else if let Some(col) = schema.columns.get(col_idx) {
                evaluator.cast_value(raw, &col.data_type)?
            } else {
                raw
            };
            if let Some(slot) = updated.values.get_mut(col_idx) {
                *slot = val;
            }
        }
    }
    Ok(updated)
}

fn with_table_and_only(plan: &LogicalPlan, target_table: &str, only_flag: bool) -> LogicalPlan {
    match plan {
        LogicalPlan::Update {
            assignments,
            selection,
            returning,
            ..
        } => LogicalPlan::Update {
            table_name: target_table.to_string(),
            assignments: assignments.clone(),
            selection: selection.clone(),
            returning: returning.clone(),
            only: only_flag,
        },
        LogicalPlan::Delete {
            selection, returning, ..
        } => LogicalPlan::Delete {
            table_name: target_table.to_string(),
            selection: selection.clone(),
            returning: returning.clone(),
            only: only_flag,
        },
        other => other.clone(),
    }
}

fn project_returning_to_parent(
    parent_schema: &Schema,
    child_schema: &Schema,
    returning: Option<&Vec<ReturningItem>>,
    tuples: Vec<Tuple>,
) -> Vec<Tuple> {
    let _ = (parent_schema, child_schema, returning);
    tuples
}

fn execute_inherits_dml_fanout(
    db: &EmbeddedDatabase,
    plan: &LogicalPlan,
    table_name: &str,
    descendants: &[String],
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<(u64, Vec<Tuple>)> {
    let catalog = db.storage.catalog();
    let parent_schema = catalog.get_table_schema(table_name)?;
    let parent_only = with_table_and_only(plan, table_name, true);
    let (mut total_count, mut total_tuples) = db.execute_plan_with_params_with_sql(&parent_only, params, txn, None)?;

    let returning_ref = match plan {
        LogicalPlan::Update { returning, .. } | LogicalPlan::Delete { returning, .. } => returning.as_ref(),
        _ => None,
    };

    for child in descendants {
        let child_schema = catalog.get_table_schema(child)?;
        let child_plan = with_table_and_only(plan, child, true);
        let (cnt, child_tuples) = db.execute_plan_with_params_with_sql(&child_plan, params, txn, None)?;
        total_count = total_count.saturating_add(cnt);
        if !child_tuples.is_empty() {
            total_tuples.extend(project_returning_to_parent(
                &parent_schema,
                &child_schema,
                returning_ref,
                child_tuples,
            ));
        }
    }
    Ok((total_count, total_tuples))
}

fn process_update_or_delete_rules(
    db: &EmbeddedDatabase,
    plan: &LogicalPlan,
    event: &str,
    table_name: &str,
    rules: &[RuleDef],
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<Option<(u64, Vec<Tuple>)>> {
    let _rule_depth = enter_rule_exec_guard()?;
    let catalog = db.storage.catalog();
    let schema = catalog.get_table_schema(table_name)?;

    let (selection, assignments_opt, returning) = match plan {
        LogicalPlan::Update {
            assignments,
            selection,
            returning,
            ..
        } => (selection.as_ref(), Some(assignments.as_slice()), returning),
        LogicalPlan::Delete {
            selection, returning, ..
        } => (selection.as_ref(), None, returning),
        _ => return Ok(None),
    };

    let candidates = scan_matching_old_rows(db, table_name, &schema, selection, params, txn)?;
    let unconditional_instead = rules.iter().any(|r| r.instead && r.where_sql.is_none());

    let mut suppressed_pk_preds: Vec<LogicalExpr> = Vec::new();
    let mut keep_rows = 0usize;
    let pk_col = schema.columns.iter().enumerate().find(|(_, c)| c.primary_key);

    for old_row in &candidates {
        let new_row = match assignments_opt {
            Some(assigns) => Some(apply_update_assignments_preview(
                old_row, &schema, table_name, assigns, params,
            )?),
            None => None,
        };
        let mut row_suppressed = false;
        for rule in rules {
            let cond_ok = match rule.where_sql.as_deref() {
                Some(cond) => eval_rule_condition_on_row(db, cond, &schema, Some(old_row), new_row.as_ref(), txn)?,
                None => true,
            };
            if !cond_ok {
                continue;
            }
            execute_rule_actions(db, &rule.actions_sql, &schema, Some(old_row), new_row.as_ref(), txn)?;
            if rule.instead {
                row_suppressed = true;
            }
        }
        if !row_suppressed {
            keep_rows += 1;
        } else if let Some((pk_idx, pk_def)) = pk_col {
            if let Some(pk_val) = old_row.values.get(pk_idx) {
                suppressed_pk_preds.push(LogicalExpr::BinaryExpr {
                    left: Box::new(LogicalExpr::Column {
                        table: None,
                        name: pk_def.name.clone(),
                    }),
                    op: crate::sql::BinaryOperator::NotEq,
                    right: Box::new(LogicalExpr::Literal(pk_val.clone())),
                });
            }
        }
    }

    if unconditional_instead || (keep_rows == 0 && !candidates.is_empty()) {
        let _ = returning;
        return Ok(Some((0, Vec::new())));
    }

    if !suppressed_pk_preds.is_empty() {
        let mut combined_sel = selection.cloned();
        for ne in suppressed_pk_preds {
            combined_sel = Some(match combined_sel {
                Some(existing) => LogicalExpr::BinaryExpr {
                    left: Box::new(existing),
                    op: crate::sql::BinaryOperator::And,
                    right: Box::new(ne),
                },
                None => ne,
            });
        }
        let filtered_plan = match plan {
            LogicalPlan::Update {
                table_name,
                assignments,
                returning,
                only,
                ..
            } => LogicalPlan::Update {
                table_name: table_name.clone(),
                assignments: assignments.clone(),
                selection: combined_sel,
                returning: returning.clone(),
                only: *only,
            },
            LogicalPlan::Delete {
                table_name,
                returning,
                only,
                ..
            } => LogicalPlan::Delete {
                table_name: table_name.clone(),
                selection: combined_sel,
                returning: returning.clone(),
                only: *only,
            },
            _ => plan.clone(),
        };
        return run_plan_bypassing_rules(db, &filtered_plan, params, txn).map(Some);
    }

    let _ = event;
    run_plan_bypassing_rules(db, plan, params, txn).map(Some)
}

fn process_insert_rules(
    db: &EmbeddedDatabase,
    plan: &LogicalPlan,
    table_name: &str,
    rules: &[RuleDef],
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<Option<(u64, Vec<Tuple>)>> {
    let _rule_depth = enter_rule_exec_guard()?;
    let LogicalPlan::Insert {
        columns,
        values,
        returning,
        on_conflict,
        ..
    } = plan
    else {
        return Ok(None);
    };

    let catalog = db.storage.catalog();
    let schema = catalog.get_table_schema(table_name)?;
    let candidates = build_insert_candidate_tuples(db, &schema, table_name, columns, values, params)?;
    let unconditional_instead = rules.iter().any(|r| r.instead && r.where_sql.is_none());

    let mut kept_rows: Vec<Vec<LogicalExpr>> = Vec::new();
    for (row_idx, new_tuple) in candidates.iter().enumerate() {
        let mut row_suppressed = false;
        for rule in rules {
            let cond_ok = match rule.where_sql.as_deref() {
                Some(cond) => eval_rule_condition_on_row(db, cond, &schema, None, Some(new_tuple), txn)?,
                None => true,
            };
            if !cond_ok {
                continue;
            }
            execute_rule_actions(db, &rule.actions_sql, &schema, None, Some(new_tuple), txn)?;
            if rule.instead {
                row_suppressed = true;
            }
        }
        if !row_suppressed {
            if let Some(orig_row) = values.get(row_idx) {
                kept_rows.push(orig_row.clone());
            }
        }
    }

    if unconditional_instead || kept_rows.is_empty() {
        return Ok(Some((0, Vec::new())));
    }

    let filtered_plan = LogicalPlan::Insert {
        table_name: table_name.to_string(),
        columns: columns.clone(),
        values: kept_rows,
        returning: returning.clone(),
        on_conflict: on_conflict.clone(),
    };
    run_plan_bypassing_rules(db, &filtered_plan, params, txn).map(Some)
}

/// Handles `CREATE RULE` triggers (`ON INSERT | UPDATE | DELETE`) and `INHERITS`
/// polymorphic DML (`UPDATE`/`DELETE` without `ONLY`).
pub fn handle_inherits_or_rules_dml(
    db: &EmbeddedDatabase,
    plan: &LogicalPlan,
    params: &[Value],
    txn: Option<&storage::Transaction>,
) -> Result<Option<(u64, Vec<Tuple>)>> {
    if !db.storage.has_any_inherits() && !db.storage.has_any_rules() {
        return Ok(None);
    }

    match plan {
        LogicalPlan::Insert { table_name, .. } if db.storage.has_any_rules() && !rules_bypassed() => {
            let catalog = db.storage.catalog();
            let rules: Vec<RuleDef> = catalog
                .list_rules_for_table(table_name)?
                .into_iter()
                .filter(|r| r.enabled != 'D' && r.event.eq_ignore_ascii_case("INSERT"))
                .collect();
            if rules.is_empty() {
                return Ok(None);
            }
            process_insert_rules(db, plan, table_name, &rules, params, txn)
        }
        LogicalPlan::Update { table_name, only, .. } => {
            let catalog = db.storage.catalog();
            if !*only && db.storage.has_any_inherits() {
                let descendants = catalog.get_inherits_descendants(table_name)?;
                if !descendants.is_empty() {
                    return execute_inherits_dml_fanout(db, plan, table_name, &descendants, params, txn).map(Some);
                }
            }
            if db.storage.has_any_rules() && !rules_bypassed() {
                let rules: Vec<RuleDef> = catalog
                    .list_rules_for_table(table_name)?
                    .into_iter()
                    .filter(|r| r.enabled != 'D' && r.event.eq_ignore_ascii_case("UPDATE"))
                    .collect();
                if !rules.is_empty() {
                    return process_update_or_delete_rules(db, plan, "UPDATE", table_name, &rules, params, txn);
                }
            }
            Ok(None)
        }
        LogicalPlan::Delete { table_name, only, .. } => {
            let catalog = db.storage.catalog();
            if !*only && db.storage.has_any_inherits() {
                let descendants = catalog.get_inherits_descendants(table_name)?;
                if !descendants.is_empty() {
                    return execute_inherits_dml_fanout(db, plan, table_name, &descendants, params, txn).map(Some);
                }
            }
            if db.storage.has_any_rules() && !rules_bypassed() {
                let rules: Vec<RuleDef> = catalog
                    .list_rules_for_table(table_name)?
                    .into_iter()
                    .filter(|r| r.enabled != 'D' && r.event.eq_ignore_ascii_case("DELETE"))
                    .collect();
                if !rules.is_empty() {
                    return process_update_or_delete_rules(db, plan, "DELETE", table_name, &rules, params, txn);
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}
