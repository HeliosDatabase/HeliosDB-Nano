//! What a branch changed, and how its changes meet the target's.
//!
//! The diff is read-only: it takes no merge lock and writes nothing. It lists the
//! rows the source branch itself changed (never the rows it only holds as copies),
//! each with three images:
//!
//! * `base`: the target's row as it was when the source was forked from it;
//! * `source`: what the source made of it (`None`: deleted);
//! * `target`: the target's row now.
//!
//! The base is known when the target is the source's parent and that parent is
//! main with time travel on: it is main's row `AS OF` the fork point. Then every
//! change is classified three ways and a row both sides changed differently is a
//! conflict. Otherwise the diff is two-way (against the target now) and whether a
//! row conflicts is unknown.
//!
//! The same classification drives `MERGE BRANCH … WITH (strategy = …)`
//! ([`StorageEngine::settle_merge_conflicts`]).

use std::collections::HashMap;

use super::branch_view::{self, BranchView};
use super::{MergeStrategy, StorageEngine};
use crate::{Error, Result, Schema, Tuple, Value};

/// What the source did to a row, against the base (or the target, two-way).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchChangeKind {
    /// The row is new on the source.
    Insert,
    /// The source changed the row.
    Update,
    /// The source deleted the row.
    Delete,
}

impl BranchChangeKind {
    /// `insert`, `update` or `delete`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// One row the source changed.
#[derive(Debug, Clone)]
pub struct BranchRowChange {
    /// The row's id (shared by the source and the target for a row both hold).
    pub row_id: u64,
    /// What the source did.
    pub kind: BranchChangeKind,
    /// The row at the fork point; `None` when absent then or not known.
    pub base: Option<Tuple>,
    /// The source's row; `None` when it deleted it.
    pub source: Option<Tuple>,
    /// The target's row now; `None` when it has none.
    pub target: Option<Tuple>,
    /// Both sides changed the row and disagree; `None` when not known.
    pub conflict: Option<bool>,
}

/// The changes of one table.
#[derive(Debug, Clone)]
pub struct BranchTableDiff {
    /// The table.
    pub table: String,
    /// Its columns, as the target defines them.
    pub schema: Schema,
    /// The changed rows, by row id.
    pub rows: Vec<BranchRowChange>,
}

/// What a source branch changed, against a target.
#[derive(Debug, Clone)]
pub struct BranchComparison {
    /// The source branch.
    pub source: String,
    /// The target branch.
    pub target: String,
    /// The base is known: conflicts are detected.
    pub three_way: bool,
    /// Tables with at least one change, by name.
    pub tables: Vec<BranchTableDiff>,
}

impl BranchComparison {
    /// The rows both sides changed differently.
    pub fn conflict_count(&self) -> usize {
        self.tables
            .iter()
            .flat_map(|table| table.rows.iter())
            .filter(|row| row.conflict == Some(true))
            .count()
    }
}

/// The marker of a merge refused for conflicts (SQLSTATE 55000 through the
/// existing marker it carries).
pub const MERGE_CONFLICTS_MARKER: &str = "conflicting row(s)";

fn same(a: Option<&Tuple>, b: Option<&Tuple>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.values == b.values,
        _ => false,
    }
}

/// `(a, b)=(1, 2)` for a row of `schema` with a primary key, else `None`.
pub fn primary_key_text(schema: &Schema, row: &Tuple) -> Option<String> {
    let (names, values): (Vec<&str>, Vec<String>) = schema
        .columns
        .iter()
        .zip(row.values.iter())
        .filter(|(column, _)| column.primary_key)
        .map(|(column, value)| (column.name.as_str(), value.to_string()))
        .unzip();
    if names.is_empty() {
        None
    } else {
        Some(format!("({})=({})", names.join(", "), values.join(", ")))
    }
}

/// The primary key of a row of `schema` as a JSON object, else `None`.
pub fn primary_key_json(schema: &Schema, row: &Tuple) -> Option<String> {
    let mut map = serde_json::Map::new();
    for (column, value) in schema.columns.iter().zip(row.values.iter()) {
        if column.primary_key {
            map.insert(column.name.clone(), crate::api::models::data::value_to_json(value));
        }
    }
    if map.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(map).to_string())
    }
}

/// A row as a JSON object keyed by column name.
pub fn row_json(schema: &Schema, row: &Tuple) -> String {
    let mut map = serde_json::Map::new();
    for (position, value) in row.values.iter().enumerate() {
        let name = schema
            .columns
            .get(position)
            .map_or_else(|| format!("column{}", position + 1), |column| column.name.clone());
        map.insert(name, crate::api::models::data::value_to_json(value));
    }
    serde_json::Value::Object(map).to_string()
}

fn split_branch_as_of<'a>(engine: &StorageEngine, spec: &'a str) -> Result<(&'a str, Option<u64>)> {
    let trimmed = spec.trim();
    let upper = trimmed.to_ascii_uppercase();
    let Some(idx) = upper.find(" AS OF ") else {
        return Ok((trimmed, None));
    };
    let branch = trimmed.get(..idx).map(str::trim).unwrap_or(trimmed);
    let anchor = trimmed.get(idx + 7..).map(str::trim).unwrap_or("");
    let upper_anchor = anchor.to_ascii_uppercase();
    let clause = if let Some(rest) = upper_anchor.strip_prefix("SCN ") {
        let scn = rest
            .trim()
            .parse::<u64>()
            .map_err(|e| Error::query_execution(format!("invalid AS OF SCN '{anchor}': {e}")))?;
        crate::sql::logical_plan::AsOfClause::Scn(scn)
    } else if let Some(rest) = upper_anchor
        .strip_prefix("TRANSACTION ")
        .or_else(|| upper_anchor.strip_prefix("COMMIT "))
    {
        let txn = rest
            .trim()
            .parse::<u64>()
            .map_err(|e| Error::query_execution(format!("invalid AS OF TRANSACTION '{anchor}': {e}")))?;
        crate::sql::logical_plan::AsOfClause::Transaction(txn)
    } else if upper_anchor == "NOW" {
        return Ok((branch, None));
    } else {
        let ts_raw = if anchor.len() >= 10 && anchor.get(..10).is_some_and(|p| p.eq_ignore_ascii_case("TIMESTAMP ")) {
            anchor.get(10..).unwrap_or(anchor).trim()
        } else {
            anchor
        };
        let unquoted = ts_raw.trim_matches('\'').trim_matches('"');
        crate::sql::logical_plan::AsOfClause::Timestamp(unquoted.to_string())
    };
    let ts = engine.snapshot_manager().resolve_as_of(&clause)?;
    Ok((branch, Some(ts)))
}

impl StorageEngine {
    /// What `source` changed, against `target` (accepting optional `<branch> AS OF ...` on either side),
    /// for every table or for `only_table`. Read-only.
    pub fn compare_branches(&self, source: &str, target: &str, only_table: Option<&str>) -> Result<BranchComparison> {
        let (source_name, source_as_of) = split_branch_as_of(self, source)?;
        let (target_name, target_as_of) = split_branch_as_of(self, target)?;
        if self.is_ghost_branch(source_name) || self.is_ghost_branch(target_name) {
            return Err(Error::query_execution(format!(
                "[GB001] ghost branch cannot be diffed (source='{source_name}', target='{target_name}')"
            )));
        }
        let manager = self
            .branch_manager()
            .ok_or_else(|| Error::storage("Branch manager not available"))?;
        let source_meta = manager.get_branch_by_name(source_name)?;
        let target_meta = manager.get_branch_by_name(target_name)?;
        if source_meta.parent_id.is_none() {
            return Err(Error::query_execution(format!(
                "branch diff {source_name} against {target_name}: main has no fork point to compare from; name a branch as the source"
            )));
        }
        if target_meta.parent_id.is_some() {
            return Err(Error::query_execution(format!(
                "a branch diff or a merge strategy with target \"{target_name}\" {}: compare against main",
                crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER
            )));
        }
        let three_way = source_meta.parent_id == Some(target_meta.branch_id)
            && self.time_travel_enabled()
            && source_meta.created_from_snapshot >= self.snapshot_manager().gc_low_watermark();
        let fork = source_meta.created_from_snapshot;
        let source_id = source_meta.branch_id;

        let catalog = self.catalog();
        let mut names = catalog.list_main_tables()?;
        names.retain(|table| only_table.is_none_or(|only| only == table));
        names.sort();
        // Rows the target has in another partition now: the merge brings them back, or
        // is refused.
        let mut strayed: HashMap<(String, u64), super::partition_merge::StrayedRow> = HashMap::new();
        if source_as_of.is_none() && target_as_of.is_none() {
            let chain = self.get_branch_chain(source_id)?;
            let target = (target_name, target_meta.branch_id, [].as_slice());
            // What cannot be told is not a change to list; the merge says it.
            for row in
                super::partition_merge::strayed_rows(self, (source_name, &chain), target, &names).unwrap_or_default()
            {
                strayed.insert((row.home.clone(), row.row_id), row);
            }
        }
        let mut tables = Vec::new();
        for table in names {
            let schema = catalog.main_table_schema(&table)?;
            let source_snap_map: Option<HashMap<u64, Tuple>> = match source_as_of {
                Some(ts) => {
                    let mut chain = Vec::new();
                    let mut cur = Some(source_id);
                    while let Some(bid) = cur {
                        let m = manager.get_branch_by_id(bid)?;
                        if m.parent_id.is_none() {
                            break;
                        }
                        chain.push(bid);
                        cur = m.parent_id;
                    }
                    chain.reverse();
                    let rows = if chain.is_empty() {
                        self.scan_table_at_snapshot(&table, ts)?
                    } else {
                        let view = super::branch_view::BranchView::for_chain(self, source_name, chain)?;
                        view.scan_at_snapshot(&table, &schema, ts)?
                    };
                    Some(rows.into_iter().filter_map(|r| r.row_id.map(|id| (id, r))).collect())
                }
                None => None,
            };
            let target_snap_map: Option<HashMap<u64, Tuple>> = match target_as_of {
                Some(ts) => Some(
                    self.scan_table_at_snapshot(&table, ts)?
                        .into_iter()
                        .filter_map(|r| r.row_id.map(|id| (id, r)))
                        .collect(),
                ),
                None => None,
            };
            let mut changed = self.branch_changed_row_ids(source_id, &table)?;
            if let Some(smap) = &source_snap_map {
                changed.extend(smap.keys().copied());
            }
            if let Some(tmap) = &target_snap_map {
                changed.extend(tmap.keys().copied());
            }
            if changed.is_empty() {
                continue;
            }
            let tombstones = self.branch_tombstone_row_ids(source_id, &table)?;
            let base: Option<HashMap<u64, Tuple>> = if three_way
                && catalog
                    .durable_table_layout(&table)?
                    .and_then(|layout| layout.first_cut_after_versioned(fork))
                    .is_none()
            {
                Some(
                    self.scan_table_at_snapshot(&table, fork)?
                        .into_iter()
                        .filter_map(|row| row.row_id.map(|id| (id, row)))
                        .collect(),
                )
            } else {
                None
            };
            if let Some(bmap) = &base {
                if source_snap_map.is_some() || target_snap_map.is_some() {
                    changed.extend(bmap.keys().copied());
                }
            }
            let mut ids: Vec<u64> = changed.into_iter().collect();
            ids.sort_unstable();
            let mut rows = Vec::new();
            for row_id in ids {
                let elsewhere = strayed.get(&(table.clone(), row_id));
                let source_row = if let Some(smap) = &source_snap_map {
                    smap.get(&row_id).cloned()
                } else if tombstones.contains(&row_id) {
                    None
                } else {
                    let key = branch_view::branch_row_key(source_id, &table, row_id);
                    match self.db.get(&key).map_err(|e| Error::storage(e.to_string()))? {
                        Some(stored) => {
                            let plain = super::tde::open_ref(self.key_manager_ref(), &key, &stored)?;
                            Some(self.decode_stored_row(&table, &schema, row_id, plain.as_ref())?)
                        }
                        None => None,
                    }
                };
                let target_row = if let Some(tmap) = &target_snap_map {
                    tmap.get(&row_id).cloned()
                } else {
                    match self.get(&Self::build_data_key(&table, row_id))? {
                        Some(stored) => Some(self.decode_stored_row(&table, &schema, row_id, &stored)?),
                        None => elsewhere.map(|row| row.row.clone()),
                    }
                };
                let cannot_return = elsewhere.is_some_and(|row| !row.moves_freely);
                let change = match &base {
                    Some(base) => {
                        let base_row = base.get(&row_id).cloned();
                        if same(base_row.as_ref(), source_row.as_ref()) {
                            continue;
                        }
                        let target_changed = !same(base_row.as_ref(), target_row.as_ref());
                        let conflict =
                            cannot_return || (target_changed && !same(target_row.as_ref(), source_row.as_ref()));
                        let kind = match (&base_row, &source_row) {
                            (None, _) => BranchChangeKind::Insert,
                            (_, None) => BranchChangeKind::Delete,
                            _ => BranchChangeKind::Update,
                        };
                        BranchRowChange {
                            row_id,
                            kind,
                            base: base_row,
                            source: source_row,
                            target: target_row,
                            conflict: Some(conflict),
                        }
                    }
                    None => {
                        if same(target_row.as_ref(), source_row.as_ref()) {
                            continue;
                        }
                        let kind = match (&target_row, &source_row) {
                            (None, _) => BranchChangeKind::Insert,
                            (_, None) => BranchChangeKind::Delete,
                            _ => BranchChangeKind::Update,
                        };
                        BranchRowChange {
                            row_id,
                            kind,
                            base: None,
                            source: source_row,
                            target: target_row,
                            conflict: None,
                        }
                    }
                };
                rows.push(change);
            }
            if !rows.is_empty() {
                tables.push(BranchTableDiff { table, schema, rows });
            }
        }
        Ok(BranchComparison {
            source: source.to_string(),
            target: target.to_string(),
            three_way,
            tables,
        })
    }

    /// Apply a merge's conflict strategy before its intent is written, under its
    /// table locks. `Auto` (the default): refuse on a conflict when conflicts are
    /// known, else merge as before (the source's rows win). `Manual` (`fail`):
    /// refuse on a conflict, and when conflicts cannot be known. `Theirs`
    /// (`source_wins`): nothing to do. `Ours` (`target_wins`): the source's row of
    /// every conflict is replaced by the target's, so the merge carries the target's
    /// own image there; refused when conflicts cannot be known.
    pub(crate) fn settle_merge_conflicts(
        &self,
        source: &str,
        target: &str,
        source_chain: &[u64],
        strategy: MergeStrategy,
    ) -> Result<()> {
        if strategy == MergeStrategy::Theirs {
            return Ok(());
        }
        let target_is_main = self
            .branch_manager()
            .ok_or_else(|| Error::storage("Branch manager not available"))?
            .get_branch_by_name(target)?
            .parent_id
            .is_none();
        if !target_is_main {
            if strategy == MergeStrategy::Auto {
                return Ok(());
            }
            return Err(Self::unknown_conflicts(source, target));
        }
        let comparison = self.compare_branches(source, target, None)?;
        if !comparison.three_way {
            if strategy == MergeStrategy::Auto {
                return Ok(());
            }
            return Err(Self::unknown_conflicts(source, target));
        }
        let count = comparison.conflict_count();
        if count == 0 {
            return Ok(());
        }
        if strategy == MergeStrategy::Ours {
            let source_id = *source_chain
                .last()
                .ok_or_else(|| Error::internal("a merge source has an empty chain"))?;
            let view = BranchView::for_chain(self, source, source_chain.to_vec())?;
            // The source is closed (drained, new statements refused) for the whole
            // merge: nothing else writes its level while these rows change.
            let _unlocked =
                super::table_locks::allow_unlocked_row_writes("a target_wins merge rewriting its closed source");
            for table in &comparison.tables {
                for row in table.rows.iter().filter(|row| row.conflict == Some(true)) {
                    let stored = self.get(&Self::build_data_key(&table.table, row.row_id))?;
                    view.apply_merged_row(&table.table, row.row_id, stored.as_deref())?;
                    self.row_cache().invalidate(&table.table, row.row_id);
                }
                branch_view::bump_write_generation(self.instance_id(), source_id, &table.table);
            }
            return Ok(());
        }
        let first: Vec<String> = comparison
            .tables
            .iter()
            .flat_map(|table| {
                table
                    .rows
                    .iter()
                    .filter(|row| row.conflict == Some(true))
                    .map(move |row| {
                        let key = row
                            .source
                            .as_ref()
                            .or(row.target.as_ref())
                            .or(row.base.as_ref())
                            .and_then(|image| primary_key_text(&table.schema, image))
                            .unwrap_or_else(|| format!("row {}", row.row_id));
                        format!("{} {}", table.table, key)
                    })
            })
            .take(5)
            .collect();
        Err(Error::query_execution(format!(
            "MERGE BRANCH {source} INTO {target}: {count} {MERGE_CONFLICTS_MARKER} changed on both sides ({}), {}; \
             see them with MERGE BRANCH {source} INTO {target} WITH (dry_run = true), or choose \
             strategy = 'source_wins' or 'target_wins'",
            first.join("; "),
            crate::error::BRANCH_MERGE_SCHEMA_REFUSED_MARKER
        )))
    }

    fn unknown_conflicts(source: &str, target: &str) -> Error {
        Error::query_execution(format!(
            "a conflict strategy for MERGE BRANCH {source} INTO {target} needs the fork point: the target must be \
             main, the source's parent, with time travel on; this merge {}: use strategy = 'source_wins'",
            crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER
        ))
    }

    /// `N-L09`: compare non-frozen DDL changes (`CREATE TABLE`, `DROP TABLE`,
    /// `ALTER TABLE ... ADD COLUMN`) stored on `source`'s catalog overlay against `target`.
    pub fn compare_branch_schemas(&self, source: &str, target: &str) -> Result<Vec<BranchSchemaChange>> {
        let (source_name, _) = split_branch_as_of(self, source)?;
        let (target_name, _) = split_branch_as_of(self, target)?;
        if self.is_ghost_branch(source_name) || self.is_ghost_branch(target_name) {
            return Err(Error::query_execution(format!(
                "[GB001] ghost branch cannot be diffed (source='{source_name}', target='{target_name}')"
            )));
        }
        let manager = self
            .branch_manager()
            .ok_or_else(|| Error::storage("Branch manager not available"))?;
        let source_meta = manager.get_branch_by_name(source_name)?;
        let target_meta = manager.get_branch_by_name(target_name)?;
        if source_meta.parent_id.is_none() {
            return Err(Error::query_execution(format!(
                "branch schema diff {source_name} against {target_name}: main has no fork point to compare from"
            )));
        }
        if target_meta.parent_id.is_some() {
            return Err(Error::query_execution(format!(
                "a branch schema diff with target \"{target_name}\" {}: compare against main",
                crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER
            )));
        }
        let prefix = super::branch_catalog::branch_tables_prefix(source_meta.branch_id);
        let entries = self.meta_blobs_with_prefix(&prefix)?;
        let catalog = self.catalog();
        let mut out = Vec::new();
        for (table, bytes) in entries {
            let record = super::branch_catalog::BranchTableRecord::decode(&table, &bytes)?;
            if record.frozen {
                continue;
            }
            match record.state {
                super::branch_catalog::BranchTableState::Dropped => {
                    if catalog.main_table_schema(&table).is_ok() {
                        out.push(BranchSchemaChange {
                            object_type: "TABLE".to_string(),
                            object_name: table.clone(),
                            change_kind: "DROP".to_string(),
                            ddl_sql: format!("DROP TABLE {};", super::dump::sql_text::quote_table_name(&table)),
                        });
                    }
                }
                super::branch_catalog::BranchTableState::Defined(def) => {
                    if record.created {
                        let ddl_sql = super::dump::sql_text::table_ddl(&table, &def.schema, &def.constraints)
                            .unwrap_or_else(|_| {
                                format!(
                                    "CREATE TABLE {} (...);",
                                    super::dump::sql_text::quote_table_name(&table)
                                )
                            });
                        out.push(BranchSchemaChange {
                            object_type: "TABLE".to_string(),
                            object_name: table.clone(),
                            change_kind: "ADD".to_string(),
                            ddl_sql,
                        });
                    } else {
                        for added in &record.added_columns {
                            let col_sql = super::dump::sql_text::column_ddl(&added.column, false, false)
                                .unwrap_or_else(|_| {
                                    format!(
                                        "{} {}",
                                        super::dump::sql_text::quote_ident(&added.column.name),
                                        added.column.data_type
                                    )
                                });
                            out.push(BranchSchemaChange {
                                object_type: "COLUMN".to_string(),
                                object_name: format!("{table}.{}", added.column.name),
                                change_kind: "ADD".to_string(),
                                ddl_sql: format!(
                                    "ALTER TABLE {} ADD COLUMN {col_sql};",
                                    super::dump::sql_text::quote_table_name(&table)
                                ),
                            });
                        }
                    }
                }
            }
        }
        out.sort_by(|a, b| {
            (&a.object_name, &a.change_kind, &a.object_type).cmp(&(&b.object_name, &b.change_kind, &b.object_type))
        });
        Ok(out)
    }

    /// `N-L10`: generate deterministic forward and compensating inverse SQL/JSON
    /// patch entries from `compare_branches(source, target, only_table)`.
    pub fn generate_branch_patch(
        &self,
        source: &str,
        target: &str,
        only_table: Option<&str>,
    ) -> Result<Vec<BranchPatchEntry>> {
        let comparison = self.compare_branches(source, target, only_table)?;
        let mut out = Vec::new();
        let mut seq = 1u64;
        for table in &comparison.tables {
            let quoted_table = super::dump::sql_text::quote_table_name(&table.table);
            for row in &table.rows {
                let Some(ref_image) = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref()) else {
                    continue;
                };
                let pk_json = primary_key_json(&table.schema, ref_image).unwrap_or_else(|| "{}".to_string());
                let where_clause = pk_where_clause(&table.schema, ref_image)?;
                let before_img = if comparison.three_way {
                    row.base.as_ref().or(row.target.as_ref())
                } else {
                    row.target.as_ref()
                };
                let before_json = before_img.map(|t| row_json(&table.schema, t));
                let after_json = row.source.as_ref().map(|t| row_json(&table.schema, t));

                let (op, forward_sql, inverse_sql) = match row.kind {
                    BranchChangeKind::Insert => {
                        let Some(src) = row.source.as_ref() else { continue };
                        let fwd = super::dump::sql_text::insert_statement(&table.table, &table.schema, src)?;
                        let inv = match &where_clause {
                            Some(w) => format!("DELETE FROM {quoted_table} WHERE {w};"),
                            None => {
                                let all_w = all_cols_where_clause(&table.schema, src)?;
                                format!("DELETE FROM {quoted_table} WHERE {all_w};")
                            }
                        };
                        ("INSERT", fwd, inv)
                    }
                    BranchChangeKind::Update => {
                        let Some(src) = row.source.as_ref() else { continue };
                        let Some(old) = before_img else { continue };
                        let w = match &where_clause {
                            Some(w) => w.clone(),
                            None => all_cols_where_clause(&table.schema, old)?,
                        };
                        let w_inv = match &where_clause {
                            Some(w) => w.clone(),
                            None => all_cols_where_clause(&table.schema, src)?,
                        };
                        let fwd = update_statement(&quoted_table, &table.schema, old, src, &w)?;
                        let inv = update_statement(&quoted_table, &table.schema, src, old, &w_inv)?;
                        ("UPDATE", fwd, inv)
                    }
                    BranchChangeKind::Delete => {
                        let Some(old) = before_img else { continue };
                        let w = match &where_clause {
                            Some(w) => w.clone(),
                            None => all_cols_where_clause(&table.schema, old)?,
                        };
                        let fwd = format!("DELETE FROM {quoted_table} WHERE {w};");
                        let inv = super::dump::sql_text::insert_statement(&table.table, &table.schema, old)?;
                        ("DELETE", fwd, inv)
                    }
                };
                out.push(BranchPatchEntry {
                    seq,
                    table: table.table.clone(),
                    op: op.to_string(),
                    primary_key_json: pk_json,
                    forward_sql,
                    inverse_sql,
                    before_json,
                    after_json,
                });
                seq = seq.saturating_add(1);
            }
        }
        Ok(out)
    }

    /// `N-L12`: return structured 3-way conflict rows with exact conflicting column names.
    pub fn branch_conflicts(&self, source: &str, target: &str) -> Result<Vec<BranchConflictRow>> {
        let comparison = self.compare_branches(source, target, None)?;
        let mut out = Vec::new();
        for table in &comparison.tables {
            for row in table.rows.iter().filter(|row| row.conflict == Some(true)) {
                let image = row.source.as_ref().or(row.target.as_ref()).or(row.base.as_ref());
                let pk_json = image
                    .and_then(|img| primary_key_json(&table.schema, img))
                    .unwrap_or_else(|| format!("{{\"row_id\":{}}}", row.row_id));
                let mut diff_cols = Vec::new();
                for (idx, col) in table.schema.columns.iter().enumerate() {
                    let s_val = row.source.as_ref().and_then(|t| t.values.get(idx));
                    let t_val = row.target.as_ref().and_then(|t| t.values.get(idx));
                    if s_val != t_val {
                        diff_cols.push(col.name.clone());
                    }
                }
                let conflict_columns = serde_json::to_string(&diff_cols).unwrap_or_else(|_| "[]".to_string());
                out.push(BranchConflictRow {
                    table_name: table.table.clone(),
                    primary_key_json: pk_json,
                    ancestor_row: row.base.as_ref().map(|t| row_json(&table.schema, t)),
                    source_row: row.source.as_ref().map(|t| row_json(&table.schema, t)),
                    target_row: row.target.as_ref().map(|t| row_json(&table.schema, t)),
                    conflict_columns,
                });
            }
        }
        Ok(out)
    }
}

/// One non-frozen DDL change on a branch (`N-L09`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BranchSchemaChange {
    pub object_type: String,
    pub object_name: String,
    pub change_kind: String,
    pub ddl_sql: String,
}

/// One deterministic row patch entry with forward and inverse SQL (`N-L10`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BranchPatchEntry {
    pub seq: u64,
    pub table: String,
    pub op: String,
    pub primary_key_json: String,
    pub forward_sql: String,
    pub inverse_sql: String,
    pub before_json: Option<String>,
    pub after_json: Option<String>,
}

/// One 3-way merge conflict row with differing column names (`N-L12`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BranchConflictRow {
    pub table_name: String,
    pub primary_key_json: String,
    pub ancestor_row: Option<String>,
    pub source_row: Option<String>,
    pub target_row: Option<String>,
    pub conflict_columns: String,
}

fn sql_eq_expr(col_name: &str, val: &Value, declared: &crate::DataType) -> Result<String> {
    let quoted = super::dump::sql_text::quote_ident(col_name);
    if matches!(val, Value::Null) {
        Ok(format!("{quoted} IS NULL"))
    } else {
        Ok(format!(
            "{quoted} = {}",
            super::dump::sql_text::value_literal(val, declared)?
        ))
    }
}

pub(crate) fn pk_where_clause(schema: &Schema, row: &Tuple) -> Result<Option<String>> {
    let mut parts = Vec::new();
    for (col, val) in schema.columns.iter().zip(row.values.iter()) {
        if col.primary_key {
            parts.push(sql_eq_expr(&col.name, val, &col.data_type)?);
        }
    }
    if parts.is_empty() {
        Ok(None)
    } else {
        Ok(Some(parts.join(" AND ")))
    }
}

fn all_cols_where_clause(schema: &Schema, row: &Tuple) -> Result<String> {
    let mut parts = Vec::with_capacity(schema.columns.len());
    for (col, val) in schema.columns.iter().zip(row.values.iter()) {
        parts.push(sql_eq_expr(&col.name, val, &col.data_type)?);
    }
    Ok(parts.join(" AND "))
}

fn update_statement(
    quoted_table: &str,
    schema: &Schema,
    from_row: &Tuple,
    to_row: &Tuple,
    where_clause: &str,
) -> Result<String> {
    let mut sets = Vec::new();
    for (idx, col) in schema.columns.iter().enumerate() {
        let old_v = from_row.values.get(idx);
        let new_v = to_row.values.get(idx);
        if old_v != new_v {
            if let Some(val) = new_v {
                sets.push(format!(
                    "{} = {}",
                    super::dump::sql_text::quote_ident(&col.name),
                    super::dump::sql_text::value_literal(val, &col.data_type)?
                ));
            }
        }
    }
    if sets.is_empty() {
        // Emit deterministic full-row assignment if caller requested an update with unchanged tuple values.
        for (col, val) in schema.columns.iter().zip(to_row.values.iter()) {
            if !col.primary_key {
                sets.push(format!(
                    "{} = {}",
                    super::dump::sql_text::quote_ident(&col.name),
                    super::dump::sql_text::value_literal(val, &col.data_type)?
                ));
            }
        }
    }
    Ok(format!(
        "UPDATE {quoted_table} SET {} WHERE {where_clause};",
        sets.join(", ")
    ))
}

/// The values of a summary row: inserted, updated, deleted, conflicting.
pub fn summary_counts(table: &BranchTableDiff, three_way: bool) -> [Value; 4] {
    let count = |kind: BranchChangeKind| table.rows.iter().filter(|row| row.kind == kind).count() as i64;
    let conflicts = if three_way {
        Value::Int8(table.rows.iter().filter(|row| row.conflict == Some(true)).count() as i64)
    } else {
        Value::Null
    };
    [
        Value::Int8(count(BranchChangeKind::Insert)),
        Value::Int8(count(BranchChangeKind::Update)),
        Value::Int8(count(BranchChangeKind::Delete)),
        conflicts,
    ]
}
