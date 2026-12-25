//! What `MERGE BRANCH` has to know about partitions whose rows or keys no partition can
//! judge alone: the clusters of a table `PARTITION BY VECTOR`, the mirrors of one
//! `PARTITION BY REFERENCE`, and the partitions of a table that such a mirror follows.
//! The merge copies rows partition by partition and routes none.
//!
//! Everything here runs while the merge holds its tables exclusively, among them the
//! tables above its partitions ([`tables_above_sharing_keys`]): no statement stores a key
//! in one of their other partitions meanwhile.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::rc::Rc;

use super::branch_catalog::BranchTableDefinition;
use super::branch_view::BranchView;
use super::partition_catalog::{self as catalog, PartitionedTable};
use super::{DdlBatch, StorageEngine};
use crate::sql::partition::{PartitionBound, PartitionStrategy, PARTITION_CONSTRAINT_VIOLATED_BY_ROW};
use crate::{Error, Result, Schema, Tuple, Value};

fn short(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// The tables above partition `leaf`, in the catalog of `chain`, whose partitions share
/// unique keys (`crate::partition_keys_exec`).
fn sharing_above(engine: &StorageEngine, chain: &[u64], leaf: &str) -> Result<Vec<PartitionedTable>> {
    let mut found = Vec::new();
    let mut at = catalog::parent_of_for_chain(engine, chain, leaf)?;
    for _ in 0..64 {
        let Some(name) = at else {
            break;
        };
        at = catalog::parent_of_for_chain(engine, chain, &name)?;
        let Some(table) = catalog::partitioned_table_for_chain(engine, chain, &name)? else {
            break;
        };
        // A table of hidden transforms is like any RANGE table while no key is shared.
        let concerned = table.placing.is_none()
            || table.referenced
            || engine
                .art_indexes()
                .unique_column_sets(&table.name)
                .iter()
                .any(|columns| table.shares_key(columns));
        if table.placed_by().is_some() && concerned {
            found.push(table);
        }
    }
    Ok(found)
}

/// The names of the tables above `tables` that a merge into `chain` locks with them.
pub(super) fn tables_above_sharing_keys(
    engine: &StorageEngine,
    chain: &[u64],
    tables: &[String],
) -> Result<Vec<String>> {
    if !engine.has_partitions() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for table in tables {
        names.extend(sharing_above(engine, chain, table)?.into_iter().map(|above| above.name));
    }
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

/// Which tables hold the rows of a partitioned table before and after a merge. A foreign
/// key names the partitioned table; its rows are in the leaves under it.
pub(super) struct MergedPartitions<'a> {
    engine: &'a StorageEngine,
    source_chain: &'a [u64],
    target_chain: &'a [u64],
    /// The partitioned tables whose partitions the source changed. The target has theirs as
    /// the source found them (a merge of two changes is refused) and takes the source's.
    changed: BTreeSet<String>,
}

impl<'a> MergedPartitions<'a> {
    pub(super) fn new(engine: &'a StorageEngine, source_chain: &'a [u64], target_chain: &'a [u64]) -> Result<Self> {
        let mut changed = BTreeSet::new();
        if let Some(source) = source_chain.last().filter(|_| engine.has_partitions()) {
            let overlay = catalog::load_branch_partition_overlay(engine, *source)?;
            changed.extend(overlay.partkeys.into_keys());
            changed.extend(overlay.partchildren.into_keys());
        }
        Ok(Self {
            engine,
            source_chain,
            target_chain,
            changed,
        })
    }

    /// The tables that hold the rows of `table` on the target as it is.
    pub(super) fn holders_before(&self, table: &str) -> Result<Vec<String>> {
        self.holders(table, &|_| self.target_chain)
    }

    /// The tables that hold the rows of `table` once the merge is through.
    pub(super) fn holders_after(&self, table: &str) -> Result<Vec<String>> {
        self.holders(table, &|name| {
            if self.changed.contains(name) {
                self.source_chain
            } else {
                self.target_chain
            }
        })
    }

    fn holders<'c>(&self, table: &str, chain_of: &dyn Fn(&str) -> &'c [u64]) -> Result<Vec<String>> {
        let mut holders = Vec::new();
        if self.engine.has_partitions() {
            collect_leaves(self.engine, chain_of, table, 0, &mut holders)?;
        } else {
            holders.push(table.to_string());
        }
        Ok(holders)
    }
}

/// `table`, or the leaves under it when it is partitioned.
fn collect_leaves<'c>(
    engine: &StorageEngine,
    chain_of: &dyn Fn(&str) -> &'c [u64],
    table: &str,
    depth: usize,
    out: &mut Vec<String>,
) -> Result<()> {
    match catalog::partitioned_table_for_chain(engine, chain_of(table), table)? {
        Some(partitioned) if depth < 64 => partitioned
            .partitions
            .iter()
            .try_for_each(|partition| collect_leaves(engine, chain_of, &partition.name, depth + 1, out)),
        _ => {
            out.push(table.to_string());
            Ok(())
        }
    }
}

/// A partition under a table whose partitions share keys.
struct Sibling {
    name: String,
    schema: Schema,
    /// Rows of it that the merge changes or removes: main's version of them is no obstacle.
    merged: HashSet<u64>,
}

/// The partitions under each table above the ones a merge changes, read once.
#[derive(Default)]
pub(super) struct Families(RefCell<HashMap<String, Rc<Vec<Sibling>>>>);

/// The rows a merge brings into one partition, checked against the others.
pub(super) struct ArrivingRows<'v, 'e> {
    engine: &'e StorageEngine,
    partition: &'v str,
    source: &'v BranchView<'e>,
    target: &'v BranchView<'e>,
    source_id: u64,
    target_chain: &'v [u64],
    above: Vec<PartitionedTable>,
    /// The partitions under each table of `above`, this one among them.
    siblings: Vec<Rc<Vec<Sibling>>>,
    /// For a partition of a REFERENCE table: the partition it mirrors.
    mirrored: Option<(Sibling, String)>,
}

impl<'v, 'e> ArrivingRows<'v, 'e> {
    /// `None` for a table none of this concerns, after one look at the catalog.
    pub(super) fn into_partition(
        engine: &'e StorageEngine,
        partition: &'v str,
        source_id: u64,
        target_chain: &'v [u64],
        source: &'v BranchView<'e>,
        target: &'v BranchView<'e>,
        families: &Families,
    ) -> Result<Option<Self>> {
        if !engine.has_partitions() {
            return Ok(None);
        }
        let above = sharing_above(engine, target_chain, partition)?;
        if above.is_empty() {
            return Ok(None);
        }
        let mut arriving = Self {
            engine,
            partition,
            source,
            target,
            source_id,
            target_chain,
            above,
            siblings: Vec::new(),
            mirrored: None,
        };
        for table in &arriving.above {
            let known = families.0.borrow().get(&table.name).map(Rc::clone);
            let family = match known {
                Some(family) => family,
                None => {
                    let mut leaves = Vec::new();
                    collect_leaves(engine, &|_| target_chain, &table.name, 0, &mut leaves)?;
                    let mut family = Vec::with_capacity(leaves.len());
                    for leaf in &leaves {
                        family.extend(arriving.sibling(leaf)?);
                    }
                    let family = Rc::new(family);
                    families.0.borrow_mut().insert(table.name.clone(), Rc::clone(&family));
                    family
                }
            };
            arriving.siblings.push(family);
        }
        let mirrors = arriving.above.first().and_then(|table| {
            let bound = &table.partition(partition)?.bound;
            let PartitionBound::Reference { parent_partition } = bound else {
                return None;
            };
            Some((parent_partition.clone(), table.name.clone()))
        });
        if let Some((mirrored, table)) = mirrors {
            arriving.mirrored = arriving.sibling(&mirrored)?.map(|mirrored| (mirrored, table));
        }
        Ok(Some(arriving))
    }

    fn sibling(&self, name: &str) -> Result<Option<Sibling>> {
        let Some((definition, _)) = self.engine.chain_table_definition(self.target_chain, name)? else {
            return Ok(None);
        };
        let BranchTableDefinition { schema, .. } = definition;
        Ok(Some(Sibling {
            name: name.to_string(),
            schema,
            merged: self.engine.branch_changed_row_ids(self.source_id, name)?,
        }))
    }

    /// Each table above whose partitions share keys, with its partitions but this one.
    fn families(&self) -> impl Iterator<Item = (&PartitionedTable, impl Iterator<Item = &Sibling> + '_)> + '_ {
        let this = self.partition;
        self.above
            .iter()
            .zip(&self.siblings)
            .map(move |(table, family)| (table, family.iter().filter(move |other| other.name != this)))
    }

    /// Does another partition keep a row with `key` in the columns of a unique key?
    pub(super) fn key_is_elsewhere(&self, columns: &[String], key: &[Value]) -> Result<bool> {
        for (table, others) in self.families() {
            if !table.shares_key(columns) {
                continue;
            }
            for other in others {
                let holders = self
                    .target
                    .rows_with_key(None, &other.name, &other.schema, columns, key)?;
                let stays = |row: &Tuple| row.row_id.is_none_or(|id| !other.merged.contains(&id));
                if holders.iter().any(stays) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Refuse a `row` of a mirror partition whose parent row will not be in the
    /// partition it mirrors.
    pub(super) fn check_place(&self, source_name: &str, schema: &Schema, row: &Tuple) -> Result<()> {
        let Some((mirrored, table)) = &self.mirrored else {
            return Ok(());
        };
        let Some(spec) = self
            .above
            .iter()
            .find(|above| above.name == *table)
            .and_then(|above| above.reference_spec.as_ref())
        else {
            return Ok(());
        };
        let key: Option<Vec<Value>> = spec
            .fk_columns
            .iter()
            .map(|column| row.values.get(schema.get_column_index(column)?).cloned())
            .collect();
        let key = key.ok_or_else(|| Error::internal("a REFERENCE partition lacks its foreign key columns"))?;
        let key = crate::EmbeddedDatabase::coerce_fk_probe_values(&mirrored.schema, &spec.ref_columns, &key);
        let parents =
            |view: &BranchView<'_>| view.rows_with_key(None, &mirrored.name, &mirrored.schema, &spec.ref_columns, &key);
        let on_branch = parents(self.source)?;
        let comes_along = on_branch
            .iter()
            .any(|parent| parent.row_id.is_some_and(|id| mirrored.merged.contains(&id)));
        if comes_along || (!on_branch.is_empty() && !parents(self.target)?.is_empty()) {
            return Ok(());
        }
        Err(Error::constraint_violation(format!(
            "MERGE BRANCH {source_name}: a row of partition \"{}\" on the branch no longer belongs in it (the row of \
             \"{}\" it references is in another partition now); {PARTITION_CONSTRAINT_VIOLATED_BY_ROW}. Move or \
             delete the row on the branch, then merge again",
            short(self.partition),
            short(&spec.parent_table),
        )))
    }

    /// The rows `taken_out` of this partition by the merge: refuse one that went to
    /// another partition while a row that references it stays behind, in a mirror of this
    /// partition. Those the branch saw went with it.
    pub(super) fn check_followers(&self, source_name: &str, schema: &Schema, taken_out: &HashSet<u64>) -> Result<()> {
        for (at, (table, _)) in self.families().enumerate() {
            if !table.referenced || taken_out.is_empty() {
                continue;
            }
            for child in catalog::reference_children(self.engine, &table.name)? {
                let Some(child) = catalog::partitioned_table_for_chain(self.engine, self.target_chain, &child)? else {
                    continue;
                };
                let mirror = child.partitions.iter().find(|p| {
                    matches!(&p.bound, PartitionBound::Reference { parent_partition } if parent_partition == self.partition)
                });
                let (Some(spec), Some(mirror)) = (&child.reference_spec, mirror) else {
                    continue;
                };
                let Some(mirror) = self.sibling(&mirror.name)? else {
                    continue;
                };
                for row_id in taken_out {
                    let Some(gone) = self.target.get(None, self.partition, *row_id, schema)? else {
                        continue;
                    };
                    let key: Option<Vec<Value>> = spec
                        .ref_columns
                        .iter()
                        .map(|column| gone.values.get(schema.get_column_index(column)?).cloned())
                        .collect();
                    let key =
                        key.ok_or_else(|| Error::internal("a referenced partition lacks the referenced columns"))?;
                    let mut moved = false;
                    for other in self.families().skip(at).take(1).flat_map(|(_, others)| others) {
                        moved |= !self
                            .source
                            .rows_with_key(None, &other.name, &other.schema, &spec.ref_columns, &key)?
                            .is_empty();
                    }
                    let left_behind = moved
                        && self
                            .target
                            .rows_with_key(None, &mirror.name, &mirror.schema, &spec.fk_columns, &key)?
                            .iter()
                            .any(|row| row.row_id.is_none_or(|id| !mirror.merged.contains(&id)));
                    if left_behind {
                        return Err(Error::constraint_violation(format!(
                            "MERGE BRANCH {source_name}: the branch moved a row of \"{}\" out of partition \"{}\", \
                             and partition \"{}\" has got rows that reference it since the branch was made; \
                             {PARTITION_CONSTRAINT_VIOLATED_BY_ROW}. Delete those rows, or move the referenced row \
                             back on the branch, then merge again",
                            short(&table.name),
                            short(self.partition),
                            short(&mirror.name),
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// A row the branch changed in the partition it knows it in, and that the target has in
/// another one now.
pub(super) struct StrayedRow {
    /// Where the branch knows it, and by which id.
    pub(super) home: String,
    pub(super) row_id: u64,
    /// Where the target has it, by which id, and what it reads there.
    pub(super) now: String,
    pub(super) now_row_id: u64,
    pub(super) row: Tuple,
    /// The two are vector clusters: a row can be in either.
    pub(super) moves_freely: bool,
}

impl StrayedRow {
    pub(super) fn refusal(&self, source_name: &str, target_name: &str) -> Error {
        Error::query_execution(format!(
            "MERGE BRANCH {source_name} INTO {target_name}: 1 {} changed on both sides (a row the branch changed in \
             partition \"{}\" is in partition \"{}\" on {target_name} now), {}; make the branch's change again on a \
             branch made now",
            super::branch_diff::MERGE_CONFLICTS_MARKER,
            short(&self.home),
            short(&self.now),
            crate::error::BRANCH_MERGE_SCHEMA_REFUSED_MARKER,
        ))
    }
}

/// The rows of `tables` that the source branch changed and the target has in another
/// partition now. A row that changes its partition gets a new id there, and the branch's
/// change, which goes by the id, would miss it: a row it deleted would stay. A row is found
/// again by a unique key the partitions share; partitions that share none say nothing
/// here.
///
/// `source`: its name and chain. `target`: its name, id and chain (empty for main).
pub(super) fn strayed_rows(
    engine: &StorageEngine,
    source: (&str, &[u64]),
    target: (&str, u64, &[u64]),
    tables: &[String],
) -> Result<Vec<StrayedRow>> {
    let mut strayed = Vec::new();
    let (source_name, source_chain) = source;
    let (target_name, target_id, target_chain) = target;
    let Some(source_id) = source_chain.last().copied().filter(|_| engine.has_partitions()) else {
        return Ok(strayed);
    };
    let concerned: Vec<&String> = {
        let mut concerned = Vec::new();
        for table in tables {
            if !sharing_above(engine, target_chain, table)?.is_empty() {
                concerned.push(table);
            }
        }
        concerned
    };
    if concerned.is_empty() {
        return Ok(strayed);
    }
    let _memo = super::OverlayCacheScope::enter();
    let source_view = BranchView::for_chain(engine, source_name, source_chain.to_vec())?;
    let target_view = if target_chain.is_empty() {
        BranchView::for_chain(engine, "main", vec![target_id])?
    } else {
        BranchView::for_chain(engine, target_name, target_chain.to_vec())?
    };
    let forked = main_as_forked(engine, source_chain)?;
    let families = Families::default();
    for table in concerned {
        let arriving = ArrivingRows::into_partition(
            engine,
            table,
            source_id,
            target_chain,
            &source_view,
            &target_view,
            &families,
        )?;
        if let Some(arriving) = arriving {
            arriving.find_strayed((source_name, target_name), forked, &mut strayed)?;
        }
    }
    Ok(strayed)
}

/// The moment whose rows of main the branches of `chain` build on, if history still
/// reaches it.
fn main_as_forked(engine: &StorageEngine, chain: &[u64]) -> Result<Option<u64>> {
    // The chain may name main itself as its oldest level.
    let first = chain.iter().find(|level| **level != super::branch_freeze::MAIN_LEVEL);
    let (Some(first), Some(manager)) = (first, engine.branch_manager()) else {
        return Ok(None);
    };
    let forked = manager.get_branch_by_id(*first)?.created_from_snapshot;
    let known = engine.time_travel_enabled() && forked >= engine.snapshot_manager().gc_low_watermark();
    Ok(known.then_some(forked))
}

impl ArrivingRows<'_, '_> {
    fn find_strayed(&self, names: (&str, &str), forked: Option<u64>, out: &mut Vec<StrayedRow>) -> Result<()> {
        let Some((definition, _)) = self.engine.chain_table_definition(self.target_chain, self.partition)? else {
            return Ok(());
        };
        let schema = definition.schema;
        let history = self.engine.snapshot_manager();
        let deleted = self.engine.branch_tombstone_row_ids(self.source_id, self.partition)?;
        let mut keys: Option<Vec<Vec<String>>> = None;
        for row_id in self.engine.branch_changed_row_ids(self.source_id, self.partition)? {
            if self.target.get(None, self.partition, row_id, &schema)?.is_some() {
                continue;
            }
            let cannot_tell = |why: &str| {
                let (source_name, target_name) = names;
                Error::query_execution(format!(
                    "MERGE BRANCH {source_name} INTO {target_name}: the branch changed a row of partition \"{}\" that \
                     {target_name} no longer has there, and {why} whether it is in another partition now, {}; make the \
                     change again on a branch made now",
                    short(self.partition),
                    crate::error::BRANCH_MERGE_SCHEMA_REFUSED_MARKER,
                ))
            };
            let was = match forked {
                Some(moment) => history.read_row_tuple_at_snapshot(self.partition, row_id, moment)?,
                None if deleted.contains(&row_id) => {
                    return Err(cannot_tell("the history that would tell does not reach back to"));
                }
                // Its keys are looked for in the other partitions before it lands.
                None => None,
            };
            // `None`: it is new on the branch.
            let Some(was) = was else {
                continue;
            };
            if keys.is_none() {
                keys = Some(self.shared_keys()?);
            }
            let keys = keys.as_deref().unwrap_or_default();
            if keys.is_empty() {
                return Err(cannot_tell("the table has no unique key that would tell"));
            }
            if let Some(found) = self.find_by_key(&schema, &was, keys, forked)? {
                out.push(StrayedRow {
                    home: self.partition.to_string(),
                    row_id,
                    ..found
                });
            }
        }
        Ok(())
    }

    /// The columns of each unique key that the partitions share.
    fn shared_keys(&self) -> Result<Vec<Vec<String>>> {
        let rules = self.target.unique_rules(self.partition)?;
        Ok(rules
            .into_iter()
            .map(|rule| rule.columns)
            .filter(|columns| self.above.iter().any(|table| table.shares_key(columns)))
            .collect())
    }

    /// The row with a key of `was`, which was in this partition, in another one, where it
    /// was not at the moment `forked`.
    fn find_by_key(
        &self,
        schema: &Schema,
        was: &Tuple,
        keys: &[Vec<String>],
        forked: Option<u64>,
    ) -> Result<Option<StrayedRow>> {
        for columns in keys {
            let key: Option<Vec<Value>> = columns
                .iter()
                .map(|column| was.values.get(schema.get_column_index(column)?).cloned())
                .collect();
            // Without a value in one of its columns a key names no row.
            let Some(key) = key.filter(|key| !key.contains(&Value::Null)) else {
                continue;
            };
            for (table, others) in self.families() {
                if !table.shares_key(columns) {
                    continue;
                }
                for other in others {
                    for row in self
                        .target
                        .rows_with_key(None, &other.name, &other.schema, columns, &key)?
                    {
                        let Some(now_row_id) = row.row_id else {
                            continue;
                        };
                        let was_there = match forked {
                            Some(moment) => self
                                .engine
                                .snapshot_manager()
                                .read_row_tuple_at_snapshot(&other.name, now_row_id, moment)?
                                .is_some(),
                            None => false,
                        };
                        if !was_there {
                            return Ok(Some(StrayedRow {
                                home: String::new(),
                                row_id: 0,
                                now: other.name.clone(),
                                now_row_id,
                                row,
                                moves_freely: table.moves_rows_itself(),
                            }));
                        }
                    }
                }
            }
        }
        Ok(None)
    }
}

/// Before the rows of a merge land in `tables` of main: the clusters among them may get
/// rows that belong in another one now, so queries read them whatever their distance,
/// until those rows have moved.
pub(super) fn rows_arrive_in_clusters(engine: &StorageEngine, tables: &[String]) -> Result<()> {
    if !engine.has_partitions() {
        return Ok(());
    }
    let mut arriving_vector: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let mut arriving_curve: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let mut arriving_community: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let mut known: HashMap<String, Option<PartitionedTable>> = HashMap::new();
    for table in tables {
        let Some(parent) = catalog::parent_of_for_chain(engine, &[], table)? else {
            continue;
        };
        if !known.contains_key(&parent) {
            let loaded = catalog::partitioned_table_for_chain(engine, &[], &parent)?;
            known.insert(parent.clone(), loaded.filter(|table| table.moves_rows_itself()));
        }
        let parent_table = known.get(&parent).and_then(Option::as_ref);
        let bound = parent_table
            .and_then(|above| above.partition(table))
            .map(|partition| &partition.bound);
        match (parent_table.map(|t| t.key.strategy), bound) {
            (Some(PartitionStrategy::Vector), Some(PartitionBound::VectorCluster { cluster_id })) => {
                arriving_vector.entry(parent).or_default().push(*cluster_id);
            }
            (
                Some(PartitionStrategy::Hilbert | PartitionStrategy::Zorder),
                Some(PartitionBound::VectorCluster { cluster_id }),
            ) => {
                arriving_curve.entry(parent).or_default().push(*cluster_id);
            }
            (_, Some(PartitionBound::Community { id })) => {
                arriving_community.entry(parent).or_default().push(*id);
            }
            _ => {}
        }
    }
    for (parent, clusters) in arriving_vector {
        let writes = engine.layout_epochs().centroid_writes(&parent);
        let _one_at_a_time = writes.lock();
        let mut centroids = catalog::vector_centroids(engine, &parent)?;
        if centroids.is_trained() {
            centroids.rows_arrived(&clusters);
            let mut ddl = DdlBatch::new(engine);
            catalog::stage_vector_centroids(&parent, Some(&centroids), &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
    }
    for (parent, clusters) in arriving_curve {
        let writes = engine.layout_epochs().centroid_writes(&parent);
        let _one_at_a_time = writes.lock();
        if let Some(mut layout) = catalog::curve_layout(engine, &parent)? {
            layout.state.rows_arrived(&clusters);
            let mut ddl = DdlBatch::new(engine);
            catalog::stage_curve_layout(&parent, Some(&layout), &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
    }
    for (parent, ids) in arriving_community {
        let writes = engine.layout_epochs().centroid_writes(&parent);
        let _one_at_a_time = writes.lock();
        let mut head = catalog::community_head_uncached(engine, &parent)?;
        head.mark_strays(&ids);
        let mut ddl = DdlBatch::new(engine);
        catalog::stage_community_head(&parent, &head, &mut ddl)?;
        ddl.commit()?.wait_replicated();
    }
    Ok(())
}
