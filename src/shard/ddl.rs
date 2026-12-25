//! `SHARD KEY`, `SHARD REFERENCE`, and `SHARD LOCAL` DDL parsing, validation
//! of rules 5.2(1)-(8), and `ALTER TABLE` / `CREATE UNIQUE INDEX` enforcement.

use crate::shard::errors::{shard_slot_refused, SlotRefusalReason};
use crate::shard::hash::{datum_for_column, shard_key_family, slot_of};
use crate::sql::logical_plan::{IndexOption, TableConstraint};
use crate::sql::{ForeignKeyConstraint, TableConstraints, UniqueConstraint};
use crate::storage::internal_relations::is_internal_relation;
use crate::storage::shard_catalog::{self, ShardKeyRecord, StoredShardClass, TableShardClass};
use crate::storage::{partition_catalog, DdlBatch, StorageEngine};
use crate::{EmbeddedDatabase, Error, Result, Schema};

/// Clause extracted from `CREATE TABLE ...` before `sqlparser` runs.
#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateShardClause {
    ShardKey(Vec<String>),
    ShardLocal,
    ShardReference,
}

/// Clause extracted from `ALTER TABLE ...` before `sqlparser` runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterShardStatement {
    pub table: String,
    pub action: AlterShardAction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterShardAction {
    SetShardKey(Vec<String>),
    DropShardKey,
    SetShardLocal,
    SetShardReference,
}

/// Scan `sql` outside quotes/comments at parenthesis depth 0 to extract a
/// `SHARD KEY (...)`, `SHARD LOCAL`, or `SHARD REFERENCE` clause on `CREATE TABLE`,
/// returning `(cleaned_sql, Option<Result<CreateShardClause>>)`.
pub fn extract_create_shard_clause(sql: &str) -> (String, Option<Result<CreateShardClause>>) {
    let tokens = top_level_words(sql);
    let is_create_table = matches!(
        tokens.as_slice(),
        [(_, w0), (_, w1), ..]
            if w0.eq_ignore_ascii_case("CREATE")
                && (w1.eq_ignore_ascii_case("TABLE")
                    || w1.eq_ignore_ascii_case("TEMP")
                    || w1.eq_ignore_ascii_case("TEMPORARY")
                    || w1.eq_ignore_ascii_case("UNLOGGED"))
    );
    if !is_create_table {
        return (sql.to_string(), None);
    }

    // Find top-level `SHARD` keyword.
    let Some(shard_idx) = tokens.iter().position(|(_, w)| w.eq_ignore_ascii_case("SHARD")) else {
        return (sql.to_string(), None);
    };
    let Some(&(shard_byte_start, _)) = tokens.get(shard_idx) else {
        return (sql.to_string(), None);
    };
    let Some(&(next_byte_start, ref next_word)) = tokens.get(shard_idx + 1) else {
        return (
            sql.to_string(),
            Some(Err(Error::sql_parse(
                "expected KEY, LOCAL, or REFERENCE after SHARD in CREATE TABLE",
            ))),
        );
    };

    if next_word.eq_ignore_ascii_case("LOCAL") {
        let after = next_byte_start + next_word.len();
        let cleaned = splice_out(sql, shard_byte_start, after);
        return (cleaned, Some(Ok(CreateShardClause::ShardLocal)));
    }
    if next_word.eq_ignore_ascii_case("REFERENCE") {
        let after = next_byte_start + next_word.len();
        let cleaned = splice_out(sql, shard_byte_start, after);
        return (cleaned, Some(Ok(CreateShardClause::ShardReference)));
    }
    if next_word.eq_ignore_ascii_case("KEY") {
        let after_key = next_byte_start + next_word.len();
        let rest = sql.get(after_key..).unwrap_or("");
        let ws = rest.len() - rest.trim_start().len();
        let open_pos = after_key + ws;
        if !sql.get(open_pos..).unwrap_or("").starts_with('(') {
            return (
                sql.to_string(),
                Some(Err(Error::sql_parse("expected '(' and column list after SHARD KEY"))),
            );
        }
        let Some((inner, close_end)) = balanced_parens(sql, open_pos) else {
            return (
                sql.to_string(),
                Some(Err(Error::sql_parse("unclosed '(' in SHARD KEY clause"))),
            );
        };
        let parsed = parse_column_list(inner).map(CreateShardClause::ShardKey);
        let cleaned = splice_out(sql, shard_byte_start, close_end);
        return (cleaned, Some(parsed));
    }

    (
        sql.to_string(),
        Some(Err(Error::sql_parse(format!(
            "unexpected keyword {:?} after SHARD; expected KEY, LOCAL, or REFERENCE",
            next_word
        )))),
    )
}

/// Parse `ALTER TABLE [ONLY] <name> SET SHARD KEY (...) | DROP SHARD KEY | SET SHARD LOCAL | SET SHARD REFERENCE`.
/// Returns `None` when `sql` is not one of those statements.
pub fn parse_alter_shard_statement(sql: &str) -> Option<Result<AlterShardStatement>> {
    let trimmed = skip_leading_ws_and_comments(sql)
        .trim_end()
        .trim_end_matches(';')
        .trim_end();
    if !trimmed
        .as_bytes()
        .get(..5)
        .is_some_and(|b| b.eq_ignore_ascii_case(b"ALTER"))
    {
        return None;
    }
    let words = top_level_words(trimmed);
    if words.len() < 4 {
        return None;
    }
    if !words.first().is_some_and(|(_, w)| w.eq_ignore_ascii_case("ALTER"))
        || !words.get(1).is_some_and(|(_, w)| w.eq_ignore_ascii_case("TABLE"))
    {
        return None;
    }

    // Find `SHARD` at top level and check the preceding word (`SET` or `DROP`).
    let shard_pos = words.iter().position(|(_, w)| w.eq_ignore_ascii_case("SHARD"))?;
    if shard_pos < 3 {
        return None;
    }
    let &(verb_byte, ref verb) = words.get(shard_pos - 1)?;
    if !verb.eq_ignore_ascii_case("SET") && !verb.eq_ignore_ascii_case("DROP") {
        return None;
    }

    // Extract table name slice between `TABLE [ONLY] [IF EXISTS]` and `verb_byte`.
    let after_table_byte = words.get(1).map_or(0, |(b, w)| b + w.len());
    let mut table_slice = trimmed.get(after_table_byte..verb_byte)?.trim();
    if let Some(rest) = strip_kw_prefix(table_slice, "ONLY") {
        table_slice = rest.trim();
    }
    if let Some(rest) = strip_kw_prefix(table_slice, "IF") {
        if let Some(rest2) = strip_kw_prefix(rest.trim_start(), "EXISTS") {
            table_slice = rest2.trim();
        }
    }
    if table_slice.is_empty() {
        return Some(Err(Error::sql_parse("missing table name in ALTER TABLE ... SHARD")));
    }
    let table = table_slice.to_string();

    let Some(&(next_byte, ref next_word)) = words.get(shard_pos + 1) else {
        return Some(Err(Error::sql_parse("expected KEY, LOCAL, or REFERENCE after SHARD")));
    };

    if verb.eq_ignore_ascii_case("DROP") {
        if !next_word.eq_ignore_ascii_case("KEY") {
            return Some(Err(Error::sql_parse("expected KEY after DROP SHARD")));
        }
        let tail = trimmed.get(next_byte + next_word.len()..)?.trim();
        if !tail.is_empty() {
            return Some(Err(Error::sql_parse(format!(
                "unexpected trailing tokens after DROP SHARD KEY: {tail}"
            ))));
        }
        return Some(Ok(AlterShardStatement {
            table,
            action: AlterShardAction::DropShardKey,
        }));
    }

    // `SET SHARD ...`
    if next_word.eq_ignore_ascii_case("LOCAL") {
        let tail = trimmed.get(next_byte + next_word.len()..)?.trim();
        if !tail.is_empty() {
            return Some(Err(Error::sql_parse(format!(
                "unexpected trailing tokens after SET SHARD LOCAL: {tail}"
            ))));
        }
        return Some(Ok(AlterShardStatement {
            table,
            action: AlterShardAction::SetShardLocal,
        }));
    }
    if next_word.eq_ignore_ascii_case("REFERENCE") {
        let tail = trimmed.get(next_byte + next_word.len()..)?.trim();
        if !tail.is_empty() {
            return Some(Err(Error::sql_parse(format!(
                "unexpected trailing tokens after SET SHARD REFERENCE: {tail}"
            ))));
        }
        return Some(Ok(AlterShardStatement {
            table,
            action: AlterShardAction::SetShardReference,
        }));
    }
    if next_word.eq_ignore_ascii_case("KEY") {
        let after_key = next_byte + next_word.len();
        let rest = trimmed.get(after_key..)?.trim_start();
        let open_pos = trimmed.len() - rest.len();
        if !rest.starts_with('(') {
            return Some(Err(Error::sql_parse("expected '(' after SET SHARD KEY")));
        }
        let Some((inner, close_end)) = balanced_parens(trimmed, open_pos) else {
            return Some(Err(Error::sql_parse("unclosed '(' in SET SHARD KEY")));
        };
        if !trimmed.get(close_end..)?.trim().is_empty() {
            return Some(Err(Error::sql_parse(
                "unexpected trailing tokens after SET SHARD KEY (...)",
            )));
        }
        return Some(parse_column_list(inner).map(|cols| AlterShardStatement {
            table,
            action: AlterShardAction::SetShardKey(cols),
        }));
    }

    Some(Err(Error::sql_parse(format!(
        "unexpected keyword {next_word:?} after SET SHARD"
    ))))
}

fn parse_column_list(inner: &str) -> Result<Vec<String>> {
    let trimmed = inner.trim();
    if trimmed.is_empty() {
        return Err(Error::sql_parse("SHARD KEY column list cannot be empty"));
    }
    let mut cols = Vec::new();
    for raw in trimmed.split(',') {
        let item = raw.trim();
        if item.is_empty() {
            return Err(Error::sql_parse("empty column name in SHARD KEY"));
        }
        if item.contains('(')
            || item.contains(')')
            || item.contains('+')
            || item.contains(' ') && !item.starts_with('"')
        {
            return Err(Error::sql_state(
                "0A000",
                format!("SHARD KEY supports plain column names only, not expressions: {item}"),
            ));
        }
        let ident = if let Some(stripped) = item.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            stripped.replace("\"\"", "\"")
        } else {
            item.to_ascii_lowercase()
        };
        if ident.is_empty() {
            return Err(Error::sql_parse("empty column identifier in SHARD KEY"));
        }
        if cols
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(&ident))
        {
            return Err(Error::sql_state(
                "42P16",
                format!("duplicate column \"{ident}\" in SHARD KEY"),
            ));
        }
        cols.push(ident);
    }
    Ok(cols)
}

/// Check Rule 8.8 / 5.2(7): refuse DDL on sharded tables while a move is active (`55006`).
pub fn check_no_active_move_for_ddl(engine: &StorageEngine, action: &str) -> Result<()> {
    if engine.shard_state().is_sharded_node() && engine.shard_state().map.load().has_active_move_slots() {
        return Err(Error::sql_state(
            "55006",
            format!("{action} is refused while a shard range move is active on this node"),
        ));
    }
    Ok(())
}

/// A shard move finds the partition of a row by its bound: a table partitioned by VECTOR
/// or REFERENCE has none that tells.
pub fn refuse_shard_key_with(table_name: &str, record: &partition_catalog::PartitionKeyRecord) -> Result<()> {
    if !record.makes_its_partitions() && record.vector_subpartition.is_none() {
        return Ok(());
    }
    Err(Error::sql_state(
        "0A000",
        format!(
            "\"{table_name}\" is partitioned by {} and cannot declare a SHARD KEY",
            record.key.strategy.keyword()
        ),
    ))
}

/// Validate rules 5.2(1)-(5) for `key_columns` on `table_name` with `schema` and `constraints`.
pub fn validate_shard_key_rules(
    engine: &StorageEngine,
    table_name: &str,
    schema: &Schema,
    constraints: &TableConstraints,
    key_columns: &[String],
    is_partition_child: bool,
) -> Result<()> {
    validate_shard_key_rules_inner(
        engine,
        table_name,
        schema,
        constraints,
        key_columns,
        is_partition_child,
        &[],
    )
}

fn validate_shard_key_rules_inner(
    engine: &StorageEngine,
    table_name: &str,
    schema: &Schema,
    constraints: &TableConstraints,
    key_columns: &[String],
    is_partition_child: bool,
    pending_renames: &[(String, String)],
) -> Result<()> {
    // Rule 5.2(3): not allowed on a partition, temporary table, view, MV, engine-owned table, or branch.
    if is_partition_child || partition_catalog::parent_of(engine, table_name)?.is_some() {
        return Err(Error::sql_state(
            "42809",
            format!("cannot declare SHARD KEY on partition \"{table_name}\"; declare it on the partitioned root table"),
        ));
    }
    if let Some(record) = partition_catalog::key_record(engine, table_name)? {
        refuse_shard_key_with(table_name, &record)?;
    }
    if crate::sql::temp_tables::is_temp_key(table_name) {
        return Err(Error::sql_state(
            "0A000",
            format!("temporary table \"{table_name}\" cannot declare a SHARD KEY"),
        ));
    }
    if is_internal_relation(table_name).is_some() {
        return Err(Error::sql_state(
            "42809",
            format!("internal relation \"{table_name}\" cannot declare a SHARD KEY"),
        ));
    }
    if engine.view_catalog().view_exists(table_name).unwrap_or(false)
        || engine.mv_catalog().view_exists(table_name).unwrap_or(false)
    {
        return Err(Error::sql_state(
            "42809",
            format!("\"{table_name}\" is a view, not an ordinary table"),
        ));
    }
    if engine.is_branch_active() {
        return Err(Error::sql_state(
            "0A000",
            "SHARD KEY declarations are permitted on the main branch only",
        ));
    }

    // Collect primary key columns (prefer the full composite constraint over
    // any per-column `{table}_{col}_pkey` entry).
    let flagged_pk: Vec<String> = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.clone())
        .collect();
    let pk_cols: Vec<String> = constraints
        .unique_constraints
        .iter()
        .filter(|u| u.is_primary_key && !u.columns.is_empty())
        .max_by_key(|u| u.columns.len())
        .filter(|u| u.columns.len() >= flagged_pk.len())
        .map_or(flagged_pk, |pk| pk.columns.clone());

    // Rule 5.2(1): every key column exists, is of a supported non-float family (`0A000`), and is `NOT NULL` (`42P16`).
    for key_col in key_columns {
        let Some(col) = schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(key_col)) else {
            return Err(Error::query_execution(format!(
                "Column '{key_col}' specified in SHARD KEY does not exist in table '{table_name}'"
            )));
        };
        if shard_key_family(&col.data_type).is_none() {
            return Err(Error::sql_state(
                "0A000",
                format!(
                    "column \"{}\" of table \"{table_name}\" has type {}, which cannot be used in a SHARD KEY",
                    col.name, col.data_type
                ),
            ));
        }
        let in_pk = pk_cols.iter().any(|p| p.eq_ignore_ascii_case(&col.name));
        if col.nullable && !col.primary_key && !in_pk {
            return Err(Error::Raised {
                sqlstate: "42P16".to_string(),
                message: format!(
                    "shard key column \"{}\" of table \"{table_name}\" must be declared NOT NULL",
                    col.name
                ),
                detail: None,
                hint: Some(format!(
                    "Alter column \"{}\" SET NOT NULL or include it in PRIMARY KEY.",
                    col.name
                )),
            });
        }
    }

    // Rule 5.2(2): primary key is required, and PK + every UNIQUE constraint must contain all shard key columns.
    if pk_cols.is_empty() {
        return Err(Error::sql_state(
            "0A000",
            format!("sharded table \"{table_name}\" must declare a PRIMARY KEY containing the SHARD KEY"),
        ));
    }
    if !contains_all_ci(&pk_cols, key_columns) {
        return Err(Error::sql_state(
            "0A000",
            format!(
                "PRIMARY KEY ({}) on table \"{table_name}\" must include all SHARD KEY columns ({})",
                pk_cols.join(", "),
                key_columns.join(", ")
            ),
        ));
    }
    for uq in constraints.unique_constraints.iter().filter(|u| !u.is_primary_key) {
        if !contains_all_ci(&uq.columns, key_columns) {
            return Err(Error::sql_state(
                "0A000",
                format!(
                    "UNIQUE constraint \"{}\" on table \"{table_name}\" must include all SHARD KEY columns ({})",
                    uq.name,
                    key_columns.join(", ")
                ),
            ));
        }
    }
    for col in schema
        .columns
        .iter()
        .filter(|c| c.unique && !(c.primary_key && pk_cols.len() <= 1))
    {
        let single = [col.name.clone()];
        if !contains_all_ci(&single, key_columns) {
            return Err(Error::sql_state(
                "0A000",
                format!(
                    "UNIQUE constraint on column \"{}\" of table \"{table_name}\" must include all SHARD KEY columns ({})",
                    col.name,
                    key_columns.join(", ")
                ),
            ));
        }
    }
    // Check existing persisted unique ART indexes on `table_name` (when altering an existing table).
    if let Ok(defs) = engine.catalog().list_index_definitions() {
        for (idx_name, def) in defs {
            if !def.table_name.eq_ignore_ascii_case(table_name) {
                continue;
            }
            let is_unique = def.options.iter().any(|o| matches!(o, IndexOption::Unique(true)));
            if is_unique {
                let raw_idx_cols: Vec<String> = def
                    .options
                    .iter()
                    .find_map(|o| match o {
                        IndexOption::UniqueColumns(cols) if !cols.is_empty() => Some(cols.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| vec![def.column_name.clone()]);
                let idx_cols: Vec<String> = raw_idx_cols
                    .into_iter()
                    .map(|col| {
                        pending_renames
                            .iter()
                            .find(|(old, _)| old.eq_ignore_ascii_case(&col))
                            .map_or(col, |(_, new_name)| new_name.clone())
                    })
                    .collect();
                if !contains_all_ci(&idx_cols, key_columns) {
                    return Err(Error::sql_state(
                        "0A000",
                        format!(
                            "unique index \"{idx_name}\" on table \"{table_name}\" must include all SHARD KEY columns ({})",
                            key_columns.join(", ")
                        ),
                    ));
                }
            }
        }
    }

    // Rule 5.2(5): Foreign keys (outgoing from `table_name` and incoming to `table_name`).
    for fk in &constraints.foreign_keys {
        validate_fk_colocation(engine, table_name, schema, Some(key_columns), fk)?;
    }
    validate_incoming_fks(engine, table_name, Some(key_columns))?;

    Ok(())
}

/// Validate FK co-location rule 5.2(5) for a non-sharded (`reference` or `local`) child table.
pub fn validate_non_sharded_table_fks(
    engine: &StorageEngine,
    table_name: &str,
    schema: &Schema,
    constraints: &TableConstraints,
) -> Result<()> {
    for fk in &constraints.foreign_keys {
        validate_fk_colocation(engine, table_name, schema, None, fk)?;
    }
    validate_incoming_fks(engine, table_name, None)?;
    Ok(())
}

/// Validate a single `ForeignKeyConstraint` from `child_table` (with `child_shard_key`) to `fk.referenced_table`.
pub fn validate_fk_colocation(
    engine: &StorageEngine,
    child_table: &str,
    child_schema: &Schema,
    child_shard_key: Option<&[String]>,
    fk: &ForeignKeyConstraint,
) -> Result<()> {
    let parent_table = &fk.references_table;
    let self_ref = parent_table.eq_ignore_ascii_case(child_table);

    let (parent_schema, parent_shard_key): (Schema, Option<Vec<String>>) = if self_ref {
        (child_schema.clone(), child_shard_key.map(|s| s.to_vec()))
    } else {
        let ps = engine.catalog().get_table_schema(parent_table)?;
        let pk = shard_catalog::shard_key_info(engine, parent_table)?.map(|info| info.columns.clone());
        (ps, pk)
    };

    let ref_cols: Vec<String> = if fk.references_columns.is_empty() {
        parent_schema
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect()
    } else {
        fk.references_columns.clone()
    };

    match (child_shard_key, parent_shard_key.as_deref()) {
        // Non-sharded (`reference` or `local`) child -> sharded parent: REFUSED (`0A000`)!
        (None, Some(_)) => Err(Error::sql_state(
            "0A000",
            format!(
                "non-sharded table \"{child_table}\" cannot reference sharded table \"{parent_table}\" \
                 via foreign key"
            ),
        )),
        // Sharded child -> non-sharded (`reference` or `local`) parent: ALLOWED!
        (Some(_), None) => Ok(()),
        // Non-sharded -> non-sharded: ALLOWED!
        (None, None) => Ok(()),
        // Sharded child -> sharded parent: must co-locate position-by-position on shard key!
        (Some(c_key), Some(p_key)) => {
            if c_key.len() != p_key.len() {
                return Err(Error::sql_state(
                    "0A000",
                    format!(
                        "foreign key from sharded table \"{child_table}\" to \"{parent_table}\" is not co-located: \
                         shard key arities differ ({} vs {})",
                        c_key.len(),
                        p_key.len()
                    ),
                ));
            }
            for (c_sk, p_sk) in c_key.iter().zip(p_key.iter()) {
                let pair_idx = fk
                    .columns
                    .iter()
                    .zip(ref_cols.iter())
                    .position(|(fk_c, fk_p)| fk_c.eq_ignore_ascii_case(c_sk) && fk_p.eq_ignore_ascii_case(p_sk));
                let Some(_) = pair_idx else {
                    return Err(Error::sql_state(
                        "0A000",
                        format!(
                            "foreign key from sharded table \"{child_table}\" to \"{parent_table}\" must map \
                             shard key column \"{c_sk}\" onto referenced shard key column \"{p_sk}\" for co-location"
                        ),
                    ));
                };
                let c_dt = child_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(c_sk))
                    .map(|c| &c.data_type);
                let p_dt = parent_schema
                    .columns
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(p_sk))
                    .map(|c| &c.data_type);
                if let (Some(cdt), Some(pdt)) = (c_dt, p_dt) {
                    if shard_key_family(cdt) != shard_key_family(pdt) {
                        return Err(Error::sql_state(
                            "0A000",
                            format!(
                                "co-located foreign key between \"{child_table}.{c_sk}\" ({cdt}) and \
                                 \"{parent_table}.{p_sk}\" ({pdt}) has mismatched shard key families"
                            ),
                        ));
                    }
                }
            }
            Ok(())
        }
    }
}

fn validate_incoming_fks(
    engine: &StorageEngine,
    target_table: &str,
    target_new_shard_key: Option<&[String]>,
) -> Result<()> {
    let catalog = engine.catalog();
    for other in catalog.list_tables()? {
        if other.eq_ignore_ascii_case(target_table) || is_internal_relation(&other).is_some() {
            continue;
        }
        let Ok(other_constraints) = catalog.load_table_constraints(&other) else {
            continue;
        };
        let refs_target: Vec<&ForeignKeyConstraint> = other_constraints
            .foreign_keys
            .iter()
            .filter(|fk| fk.references_table.eq_ignore_ascii_case(target_table))
            .collect();
        if refs_target.is_empty() {
            continue;
        }
        let other_schema = catalog.get_table_schema(&other)?;
        let other_sk = shard_catalog::shard_key_info(engine, &other)?.map(|i| i.columns.clone());
        let target_schema = catalog.get_table_schema(target_table)?;
        for fk in refs_target {
            let ref_cols: Vec<String> = if fk.references_columns.is_empty() {
                target_schema
                    .columns
                    .iter()
                    .filter(|c| c.primary_key)
                    .map(|c| c.name.clone())
                    .collect()
            } else {
                fk.references_columns.clone()
            };
            match (other_sk.as_deref(), target_new_shard_key) {
                (None, Some(_)) => {
                    return Err(Error::sql_state(
                        "0A000",
                        format!(
                            "cannot make table \"{target_table}\" sharded while non-sharded table \"{other}\" \
                             references it via foreign key"
                        ),
                    ));
                }
                (Some(c_key), Some(p_key)) => {
                    if c_key.len() != p_key.len() {
                        return Err(Error::sql_state(
                            "0A000",
                            format!(
                                "existing foreign key from \"{other}\" to \"{target_table}\" would violate \
                                 co-location (shard key arities {} vs {})",
                                c_key.len(),
                                p_key.len()
                            ),
                        ));
                    }
                    for (c_sk, p_sk) in c_key.iter().zip(p_key.iter()) {
                        let ok = fk
                            .columns
                            .iter()
                            .zip(ref_cols.iter())
                            .any(|(fc, fp)| fc.eq_ignore_ascii_case(c_sk) && fp.eq_ignore_ascii_case(p_sk));
                        if !ok {
                            return Err(Error::sql_state(
                                "0A000",
                                format!(
                                    "existing foreign key from \"{other}\" to \"{target_table}\" does not map \
                                     \"{c_sk}\" onto \"{p_sk}\""
                                ),
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Validate `CREATE UNIQUE INDEX` on a sharded table (Rule 5.2(2)).
pub fn check_create_unique_index(
    engine: &StorageEngine,
    table_name: &str,
    options: &[IndexOption],
    first_column: &str,
) -> Result<()> {
    let is_unique = options.iter().any(|o| matches!(o, IndexOption::Unique(true)));
    if !is_unique {
        return Ok(());
    }
    let Some(info) = shard_catalog::shard_key_info(engine, table_name)? else {
        return Ok(());
    };
    let idx_cols: Vec<String> = options
        .iter()
        .find_map(|o| match o {
            IndexOption::UniqueColumns(cols) if !cols.is_empty() => Some(cols.clone()),
            _ => None,
        })
        .unwrap_or_else(|| vec![first_column.to_string()]);
    if !contains_all_ci(&idx_cols, &info.columns) {
        return Err(Error::sql_state(
            "0A000",
            format!(
                "unique index on sharded table \"{table_name}\" must include all SHARD KEY columns ({})",
                info.columns.join(", ")
            ),
        ));
    }
    Ok(())
}

/// Validate an `ALTER TABLE` (`finish_alter`) against shard-key rules 5.2(1)-(5) & 8.8,
/// and rewrite `ShardKeyRecord` if a shard key column was renamed!
#[allow(clippy::too_many_arguments)]
pub fn validate_and_stage_alter(
    engine: &StorageEngine,
    table: &str,
    base_schema: &Schema,
    final_schema: &Schema,
    final_constraints: &TableConstraints,
    removed_columns: &[String],
    net_renames: &[(String, String)],
    ddl: &mut DdlBatch<'_>,
) -> Result<()> {
    let class = shard_catalog::table_shard_class(engine, table)?;
    if matches!(class, TableShardClass::Sharded(_)) {
        check_no_active_move_for_ddl(engine, "ALTER TABLE on a sharded table")?;
    }

    let Some(info) = shard_catalog::shard_key_info(engine, table)? else {
        // Non-sharded table: still enforce rule 5.2(5) on any added FKs!
        for fk in &final_constraints.foreign_keys {
            validate_fk_colocation(engine, table, final_schema, None, fk)?;
        }
        return Ok(());
    };

    // Rule 5.2(4): shard key columns cannot be dropped or change type (`2BP01`).
    for key_col in &info.columns {
        if removed_columns.iter().any(|r| r.eq_ignore_ascii_case(key_col)) {
            return Err(Error::sql_state(
                "2BP01",
                format!("cannot drop column \"{key_col}\" of table \"{table}\" because it is part of the SHARD KEY"),
            ));
        }
        let target_name = net_renames
            .iter()
            .find(|(old, _)| old.eq_ignore_ascii_case(key_col))
            .map_or(key_col.as_str(), |(_, new_name)| new_name.as_str());
        let old_col = base_schema
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(key_col));
        let new_col = final_schema
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(target_name));
        if let (Some(oc), Some(nc)) = (old_col, new_col) {
            if oc.data_type != nc.data_type {
                return Err(Error::sql_state(
                    "2BP01",
                    format!(
                        "cannot alter type of column \"{key_col}\" on table \"{table}\" because it is part of the SHARD KEY"
                    ),
                ));
            }
        }
    }

    let updated_cols: Vec<String> = info
        .columns
        .iter()
        .map(|col| {
            net_renames
                .iter()
                .find(|(old, _)| old.eq_ignore_ascii_case(col))
                .map_or_else(|| col.clone(), |(_, new_name)| new_name.clone())
        })
        .collect();

    let is_partition = info.root != table;
    if !is_partition {
        validate_shard_key_rules_inner(
            engine,
            table,
            final_schema,
            final_constraints,
            &updated_cols,
            false,
            net_renames,
        )?;
        if updated_cols != info.columns {
            let rec = ShardKeyRecord::new(updated_cols);
            shard_catalog::stage_key_record(table, &rec, ddl)?;
        }
    }
    Ok(())
}

/// Check Rule 5.2(6): when `SET SHARD KEY` runs on a table with existing rows on a sharded
/// node whose map is set, scan every existing row (including leaf partitions) and refuse with
/// `HD001` if any row falls in a slot this node does not serve.
pub fn validate_existing_rows_served(engine: &StorageEngine, table_name: &str, key_columns: &[String]) -> Result<()> {
    if !engine.shard_state().is_sharded_node() {
        return Ok(());
    }
    let map_view = engine.shard_state().map.load();
    if map_view.version == 0 {
        return Ok(());
    }
    if !map_view.confirmed {
        return Err(shard_slot_refused(
            Some(table_name),
            0,
            map_view.version,
            SlotRefusalReason::MapUnconfirmed,
            None,
        ));
    }

    let mut targets = vec![table_name.to_string()];
    if let Ok(leaves) = partition_catalog::leaves(engine, table_name) {
        for leaf in leaves {
            if !targets.contains(&leaf) {
                targets.push(leaf);
            }
        }
    }

    for holder in targets {
        let schema = engine.catalog().get_table_schema(&holder)?;
        let mut indices = Vec::with_capacity(key_columns.len());
        let mut types = Vec::with_capacity(key_columns.len());
        for kc in key_columns {
            let (idx, col) = schema
                .columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.name.eq_ignore_ascii_case(kc))
                .ok_or_else(|| {
                    Error::sql_state(
                        "42P16",
                        format!("partition \"{holder}\" lacks shard key column \"{kc}\""),
                    )
                })?;
            indices.push(idx);
            types.push(col.data_type.clone());
        }
        let rows = engine.scan_table(&holder)?;
        for row in &rows {
            let mut datums = Vec::with_capacity(indices.len());
            for (&idx, dt) in indices.iter().zip(types.iter()) {
                let val = row.values.get(idx).unwrap_or(&crate::Value::Null);
                datums.push(datum_for_column(val, dt)?);
            }
            let slot = slot_of(&datums);
            map_view.check_slot_served(Some(table_name), slot)?;
        }
    }
    Ok(())
}

impl EmbeddedDatabase {
    /// Execute `ALTER TABLE t SET SHARD KEY (...) | DROP SHARD KEY | SET SHARD LOCAL | SET SHARD REFERENCE`.
    pub(crate) fn try_handle_shard_alter_table(&self, sql: &str) -> Result<Option<u64>> {
        let Some(parsed) = parse_alter_shard_statement(sql) else {
            return Ok(None);
        };
        let stmt = parsed?;
        if self.storage.is_branch_active() {
            return Err(Error::sql_state(
                "0A000",
                "ALTER TABLE ... SHARD is permitted on the main branch only",
            ));
        }
        check_no_active_move_for_ddl(&self.storage, "ALTER TABLE ... SHARD")?;

        let catalog = self.storage.catalog();
        let planner = crate::sql::Planner::with_catalog(&catalog)
            .with_current_schema(self.current_schema())
            .with_search_path(self.current_search_path());
        let resolved = planner.resolve_partition_name(&stmt.table);
        if !catalog.table_exists(&resolved)? {
            return Err(Error::query_execution(format!(
                "Table '{}' does not exist",
                stmt.table.trim_matches('"')
            )));
        }
        if partition_catalog::parent_of(&self.storage, &resolved)?.is_some() {
            return Err(Error::sql_state(
                "42809",
                format!("cannot alter shard declaration on partition \"{resolved}\"; alter the partitioned root table"),
            ));
        }
        if crate::sql::temp_tables::is_temp_key(&resolved) {
            return Err(Error::sql_state(
                "0A000",
                format!("temporary table \"{resolved}\" cannot declare a shard class"),
            ));
        }
        if is_internal_relation(&resolved).is_some() {
            return Err(Error::sql_state(
                "42809",
                format!("internal relation \"{resolved}\" cannot declare a shard class"),
            ));
        }

        let schema = catalog.get_table_schema(&resolved)?;
        let constraints = catalog.load_table_constraints(&resolved)?;

        match stmt.action {
            AlterShardAction::SetShardKey(cols) => {
                validate_shard_key_rules(&self.storage, &resolved, &schema, &constraints, &cols, false)?;
                validate_existing_rows_served(&self.storage, &resolved, &cols)?;
                let mut ddl = DdlBatch::new(&self.storage);
                let rec = ShardKeyRecord::new(cols);
                shard_catalog::stage_key_record(&resolved, &rec, &mut ddl)?;
                ddl.commit()?.wait_replicated();
            }
            AlterShardAction::DropShardKey => {
                validate_non_sharded_table_fks(&self.storage, &resolved, &schema, &constraints)?;
                let mut ddl = DdlBatch::new(&self.storage);
                shard_catalog::stage_drop_key_record(&resolved, &mut ddl);
                ddl.commit()?.wait_replicated();
            }
            AlterShardAction::SetShardLocal => {
                validate_non_sharded_table_fks(&self.storage, &resolved, &schema, &constraints)?;
                let mut ddl = DdlBatch::new(&self.storage);
                shard_catalog::stage_class_record(&resolved, StoredShardClass::Local, &mut ddl)?;
                ddl.commit()?.wait_replicated();
            }
            AlterShardAction::SetShardReference => {
                validate_non_sharded_table_fks(&self.storage, &resolved, &schema, &constraints)?;
                let mut ddl = DdlBatch::new(&self.storage);
                shard_catalog::stage_class_record(&resolved, StoredShardClass::Reference, &mut ddl)?;
                ddl.commit()?.wait_replicated();
            }
        }
        shard_catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        Ok(Some(0))
    }
}

/// Convert AST-level `Vec<TableConstraint>` (during `CREATE TABLE`) into `TableConstraints`
/// so `validate_shard_key_rules` can check PK, UNIQUE, and FK rules before anything is staged.
pub fn constraints_from_plan_list(table_name: &str, list: &[TableConstraint]) -> TableConstraints {
    let mut out = TableConstraints::default();
    for item in list {
        match item {
            TableConstraint::PrimaryKey { name, columns } => {
                out.unique_constraints.push(UniqueConstraint::new(
                    name.clone().unwrap_or_else(|| format!("{table_name}_pkey")),
                    table_name.to_string(),
                    columns.clone(),
                    true,
                ));
            }
            TableConstraint::Unique { name, columns } => {
                out.unique_constraints.push(UniqueConstraint::new(
                    name.clone().unwrap_or_else(|| format!("{table_name}_uq")),
                    table_name.to_string(),
                    columns.clone(),
                    false,
                ));
            }
            TableConstraint::ForeignKey {
                name,
                columns,
                references_table,
                references_columns,
                ..
            } => {
                out.foreign_keys.push(ForeignKeyConstraint::new(
                    name.clone()
                        .unwrap_or_else(|| ForeignKeyConstraint::generate_name(table_name, columns, references_table)),
                    table_name.to_string(),
                    columns.clone(),
                    references_table.clone(),
                    references_columns.clone(),
                ));
            }
            TableConstraint::Check { .. } => {}
        }
    }
    out
}

fn contains_all_ci(superset: &[String], subset: &[String]) -> bool {
    subset
        .iter()
        .all(|want| superset.iter().any(|have| have.eq_ignore_ascii_case(want)))
}

fn splice_out(sql: &str, start: usize, end: usize) -> String {
    let head = sql.get(..start).unwrap_or("").trim_end();
    let tail = sql.get(end..).unwrap_or("");
    if tail.is_empty() || tail.starts_with(';') {
        format!("{head}{tail}")
    } else {
        format!("{head} {tail}")
    }
}

fn strip_kw_prefix<'a>(text: &'a str, kw: &str) -> Option<&'a str> {
    let prefix = text.get(..kw.len())?;
    if !prefix.eq_ignore_ascii_case(kw) {
        return None;
    }
    let rest = text.get(kw.len()..)?;
    if rest.is_empty() || rest.starts_with(char::is_whitespace) {
        Some(rest)
    } else {
        None
    }
}

fn skip_leading_ws_and_comments(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"--") {
            while bytes.get(i).is_some_and(|&c| c != b'\n') {
                i += 1;
            }
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"/*") {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes.get(i..i + 2) == Some(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes.get(i..i + 2) == Some(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        break;
    }
    sql.get(i..).unwrap_or("")
}

fn balanced_parens(sql: &str, open_pos: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    if bytes.get(open_pos) != Some(&b'(') {
        return None;
    }
    let mut i = open_pos + 1;
    let mut depth = 1usize;
    while let Some(&b) = bytes.get(i) {
        match b {
            b'\'' => {
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'\'' {
                        i += 1;
                        if bytes.get(i) == Some(&b'\'') {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'"' {
                        i += 1;
                        if bytes.get(i) == Some(&b'"') {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    let inner = sql.get(open_pos + 1..i)?;
                    return Some((inner, i + 1));
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Collect `(byte_offset, word)` of every bare word at parenthesis depth 0 outside quotes/comments.
fn top_level_words(sql: &str) -> Vec<(usize, String)> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut words = Vec::new();

    while let Some(&b) = bytes.get(i) {
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while bytes.get(i).is_some_and(|&c| c != b'\n') {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut cdepth = 1usize;
            while i < n && cdepth > 0 {
                if bytes.get(i..i + 2) == Some(b"/*") {
                    cdepth += 1;
                    i += 2;
                } else if bytes.get(i..i + 2) == Some(b"*/") {
                    cdepth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if b == b'\'' {
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'"' {
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b'"' {
                    i += 1;
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth = depth.saturating_sub(1);
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while bytes.get(i).is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_') {
                i += 1;
            }
            if depth == 0 {
                if let Some(word) = sql.get(start..i) {
                    words.push((start, word.to_string()));
                }
            }
            continue;
        }
        i += 1;
    }
    words
}
