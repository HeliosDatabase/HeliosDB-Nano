//! The branch diff table functions and the `MERGE BRANCH` options that use them.
//!
//! * `hdb_branch_diff(source, target [, table])` (and `pg_compare_branches`): one
//!   row per row the source changed;
//! * `hdb_branch_diff_summary(source, target)`: per table, the counts.
//!
//! Both read [`crate::storage::StorageEngine::compare_branches`].

use std::sync::Arc;

use crate::sql::logical_plan::{ConflictResolution, MergeOption};
use crate::sql::LogicalExpr;
use crate::storage::branch_diff::{self, BranchComparison};
use crate::storage::{MergeStrategy, StorageEngine};
use crate::{Column, DataType, Error, Result, Schema, Tuple, Value};

const DIFF: &str = "hdb_branch_diff";
const SUMMARY: &str = "hdb_branch_diff_summary";
const COMPARE: &str = "pg_compare_branches";

/// Is `name` (lower case) one of these functions?
pub fn is_branch_diff_function(name: &str) -> bool {
    matches!(name, DIFF | SUMMARY | COMPARE)
}

fn columns(columns: &[(&str, DataType)], alias: Option<&str>) -> Schema {
    Schema::new(
        columns
            .iter()
            .map(|(name, data_type)| {
                let column = Column::new(*name, data_type.clone());
                match alias {
                    Some(alias) => column.with_source_table(alias),
                    None => column,
                }
            })
            .collect(),
    )
}

/// The output columns of function `name`, `None` when it is not one of these.
pub fn schema(name: &str, alias: Option<&str>) -> Option<Schema> {
    match name {
        DIFF | COMPARE => Some(diff_schema(alias)),
        SUMMARY => Some(columns(
            &[
                ("table_name", DataType::Text),
                ("inserted", DataType::Int8),
                ("updated", DataType::Int8),
                ("deleted", DataType::Int8),
                ("conflicting", DataType::Int8),
            ],
            alias,
        )),
        _ => None,
    }
}

/// The columns of a row diff (also what a merge's dry run returns).
pub fn diff_schema(alias: Option<&str>) -> Schema {
    columns(
        &[
            ("table_name", DataType::Text),
            ("row_key", DataType::Text),
            ("row_key_json", DataType::Text),
            ("change", DataType::Text),
            ("base_row", DataType::Text),
            ("source_row", DataType::Text),
            ("target_row", DataType::Text),
            ("conflict", DataType::Boolean),
            ("note", DataType::Text),
        ],
        alias,
    )
}

fn text_arg(function: &str, expr: &LogicalExpr, params: &[Value]) -> Result<String> {
    let value = match expr {
        LogicalExpr::Literal(value) => value.clone(),
        LogicalExpr::Parameter { index } => params
            .get(index.saturating_sub(1))
            .cloned()
            .ok_or_else(|| Error::query_execution(format!("Parameter ${index} out of range")))?,
        other => {
            return Err(Error::query_execution(format!(
                "{function}: arguments must be string literals or parameters, got {other:?}"
            )))
        }
    };
    match value {
        Value::String(text) => Ok(text),
        other => Err(Error::query_execution(format!(
            "{function}: arguments must be branch or table names, got {other}"
        ))),
    }
}

/// A diff shows every row a branch changed and the target's row, whatever the
/// caller's grants on those tables: like `MERGE BRANCH` (which the privilege
/// gate reserves to superusers), it is refused to a role that is not one.
pub(crate) fn refuse_unless_superuser(storage: &StorageEngine, action: &str) -> Result<()> {
    match crate::privileges::gate::Gate::current(storage)? {
        Some(gate) if !gate.is_superuser() => Err(crate::privileges::gate::denied_to(&format!(
            "{action}: must be superuser"
        ))),
        _ => Ok(()),
    }
}

/// The rows of function `name` over `args`.
pub fn rows(storage: &StorageEngine, name: &str, args: &[LogicalExpr], params: &[Value]) -> Result<Vec<Tuple>> {
    let usage = || {
        Error::query_execution(match name {
            SUMMARY => format!("{name}(source, target) takes two branch names"),
            _ => format!("{name}(source, target [, table]) takes two branch names and an optional table"),
        })
    };
    let max = if name == SUMMARY { 2 } else { 3 };
    if args.len() < 2 || args.len() > max {
        return Err(usage());
    }
    let texts = args
        .iter()
        .map(|arg| text_arg(name, arg, params))
        .collect::<Result<Vec<_>>>()?;
    let (Some(source), Some(target)) = (texts.first(), texts.get(1)) else {
        return Err(usage());
    };
    refuse_unless_superuser(storage, "compare branches")?;
    let comparison = storage.compare_branches(source, target, texts.get(2).map(String::as_str))?;
    Ok(if name == SUMMARY {
        summary_rows(&comparison)
    } else {
        diff_rows(&comparison)
    })
}

fn summary_rows(comparison: &BranchComparison) -> Vec<Tuple> {
    comparison
        .tables
        .iter()
        .map(|table| {
            let mut values = vec![Value::String(table.table.clone())];
            values.extend(branch_diff::summary_counts(table, comparison.three_way));
            Tuple::new(values)
        })
        .collect()
}

/// One row per row change, in the columns of [`diff_schema`].
pub fn diff_rows(comparison: &BranchComparison) -> Vec<Tuple> {
    let mut out = Vec::new();
    for table in &comparison.tables {
        let has_key = table.schema.columns.iter().any(|column| column.primary_key);
        for row in &table.rows {
            let image = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
            let key_text = image
                .and_then(|image| branch_diff::primary_key_text(&table.schema, image))
                .unwrap_or_else(|| format!("row {}", row.row_id));
            let key_json = image
                .and_then(|image| branch_diff::primary_key_json(&table.schema, image))
                .map_or(Value::Null, Value::String);
            let json = |image: Option<&Tuple>| {
                image.map_or(Value::Null, |image| {
                    Value::String(branch_diff::row_json(&table.schema, image))
                })
            };
            let mut notes = Vec::new();
            if !has_key {
                notes.push("no primary key: rows compared whole, by row id");
            }
            if !comparison.three_way {
                notes.push("compared with the target as it is now: conflicts unknown");
            }
            out.push(Tuple::new(vec![
                Value::String(table.table.clone()),
                Value::String(key_text),
                key_json,
                Value::String(row.kind.as_str().to_string()),
                json(row.base.as_ref()),
                json(row.source.as_ref()),
                json(row.target.as_ref()),
                row.conflict.map_or(Value::Null, Value::Boolean),
                if notes.is_empty() {
                    Value::Null
                } else {
                    Value::String(notes.join("; "))
                },
            ]));
        }
    }
    out
}

/// The engine strategy the options ask for: `Auto` when none.
pub fn merge_strategy(options: &[MergeOption]) -> MergeStrategy {
    options
        .iter()
        .rev()
        .find_map(|option| match option {
            MergeOption::ConflictResolution(ConflictResolution::BranchWins) => Some(MergeStrategy::Theirs),
            MergeOption::ConflictResolution(ConflictResolution::TargetWins) => Some(MergeStrategy::Ours),
            MergeOption::ConflictResolution(ConflictResolution::Fail) => Some(MergeStrategy::Manual),
            _ => None,
        })
        .unwrap_or(MergeStrategy::Auto)
}

/// `dry_run = true` is among the options.
pub fn is_dry_run(options: &[MergeOption]) -> bool {
    options
        .iter()
        .rev()
        .find_map(|option| match option {
            MergeOption::DryRun(value) => Some(*value),
            _ => None,
        })
        .unwrap_or(false)
}

/// `(source, target)` of a `MERGE BRANCH … WITH (dry_run = true)`, else `None`
/// (a statement that does not parse is left to the ordinary path, which reports it).
pub fn parse_dry_run(sql: &str) -> Option<(String, String)> {
    // Asked of every statement that starts with MERGE, the row `MERGE INTO t
    // USING …` included: by its words first, without allocating. Only a
    // statement `parse_merge_branch_sql` is for reaches it: it cuts the text at
    // the length of the prefix it expects, whatever the text is.
    let mut words = sql.split_ascii_whitespace();
    if !words.next()?.eq_ignore_ascii_case("MERGE") {
        return None;
    }
    let mut word = words.next()?;
    if word.eq_ignore_ascii_case("DATABASE") {
        word = words.next()?;
    }
    if !word.eq_ignore_ascii_case("BRANCH") || !crate::sql::Parser::is_merge_branch(sql) {
        return None;
    }
    let (source, target, options) = crate::sql::Parser::parse_merge_branch_sql(sql).ok()?;
    match crate::sql::phase3::BranchingParser::parse_merge_branch(source, target, options.as_deref()).ok()? {
        crate::sql::LogicalPlan::MergeBranch {
            source,
            target,
            options,
        } if is_dry_run(&options) => Some((source, target)),
        _ => None,
    }
}

/// What `MERGE BRANCH source INTO target WITH (dry_run = true)` returns.
pub fn dry_run(storage: &StorageEngine, source: &str, target: &str) -> Result<(Arc<Schema>, Vec<Tuple>)> {
    refuse_unless_superuser(storage, "merge a branch")?;
    let comparison = storage.compare_branches(source, target, None)?;
    Ok((Arc::new(diff_schema(None)), diff_rows(&comparison)))
}

/// A comparison as JSON (the REST route and the MCP tool): the branches, whether
/// conflicts are known, and one object per diff row with the columns of
/// [`diff_schema`]; the key and row images are embedded as JSON objects.
pub fn diff_json(comparison: &BranchComparison) -> serde_json::Value {
    let schema = diff_schema(None);
    let rows: Vec<serde_json::Value> = diff_rows(comparison)
        .iter()
        .map(|row| {
            let mut object = serde_json::Map::new();
            for (column, value) in schema.columns.iter().zip(row.values.iter()) {
                let json = match value {
                    Value::Null => serde_json::Value::Null,
                    Value::String(text) if column.name.ends_with("_row") || column.name == "row_key_json" => {
                        serde_json::from_str(text).unwrap_or_else(|_| serde_json::Value::String(text.clone()))
                    }
                    other => crate::api::models::data::value_to_json(other),
                };
                object.insert(column.name.clone(), json);
            }
            serde_json::Value::Object(object)
        })
        .collect();
    let summary: Vec<serde_json::Value> = comparison
        .tables
        .iter()
        .map(|table| {
            let [inserted, updated, deleted, conflicting] = branch_diff::summary_counts(table, comparison.three_way);
            serde_json::json!({
                "table_name": table.table,
                "inserted": crate::api::models::data::value_to_json(&inserted),
                "updated": crate::api::models::data::value_to_json(&updated),
                "deleted": crate::api::models::data::value_to_json(&deleted),
                "conflicting": crate::api::models::data::value_to_json(&conflicting),
            })
        })
        .collect();
    serde_json::json!({
        "source": comparison.source,
        "target": comparison.target,
        "conflicts_known": comparison.three_way,
        "conflicts": if comparison.three_way {
            serde_json::Value::from(comparison.conflict_count())
        } else {
            serde_json::Value::Null
        },
        "summary": summary,
        "rows": rows,
    })
}

/// The engine strategy of a strategy name, as `MERGE BRANCH … WITH (strategy =
/// …)` spells it (for the callers that take it as a word: the MCP tool).
pub fn strategy_named(name: &str) -> Result<MergeStrategy> {
    match name.trim().to_lowercase().as_str() {
        "fail" => Ok(MergeStrategy::Manual),
        "source_wins" | "branch_wins" => Ok(MergeStrategy::Theirs),
        "target_wins" => Ok(MergeStrategy::Ours),
        "manual" => Err(Error::query_execution(format!(
            "merge strategy 'manual' {}: use 'fail' with a dry run to list the conflicts, then 'source_wins' \
             or 'target_wins'",
            crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER
        ))),
        other => Err(Error::query_execution(format!(
            "Invalid strategy: {other} (expected 'fail', 'source_wins' or 'target_wins')"
        ))),
    }
}
