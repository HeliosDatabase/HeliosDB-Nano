//! Keeping a `PARTITION BY VECTOR` table clustered: its clusters are created,
//! trained and split here, while shared row settling, sweeping, and upkeep
//! scheduling live in `partition_settle`.
//!
//! **New centroids move no row.** Training and splitting publish them in one
//! catalog write that marks every cluster whose rows may now belong elsewhere
//! *unsettled*. The rows follow, a few at a time ([`EmbeddedDatabase::settle_placement`]).

use std::borrow::Cow;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::partition_settle::{LOCK_WAIT, Patience, PlacementBackend, PlacementSnapshot};
use crate::sql::logical_plan::LogicalExpr;
use crate::sql::partition::{self, VectorPartitionSpec};
use crate::storage::partition_catalog::{self as catalog, Partition, PartitionedTable};
use crate::storage::partition_vector::{self, Training, VectorCentroidTable};
use crate::storage::table_locks::{ShortWait, MAIN_LEVEL};
use crate::storage::{self, ddl_journal};
use crate::{sql, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// How long it may train new centroids: until that is done every search reads all rows.
/// At most this part of the statement's timeout.
const TRAINING_SLICE: Duration = Duration::from_millis(200);
const PART_OF_TIMEOUT: u32 = 4;
/// With this many rows per cluster, centroids trained on fewer are trained again.
const ROWS_PER_CLUSTER_TO_TRAIN: u64 = 40;
/// A cluster with fewer rows is not split, whatever `auto_split_rows` says.
const FEWEST_ROWS_TO_SPLIT: u64 = 4;
/// The most clusters automatic splits make of one table.
const MOST_CLUSTERS: usize = 4096;

/// A training that later INSERTs go on with.
struct TrainingRun {
    /// The version of the centroids it replaces.
    version: u64,
    /// How many rows the table had.
    rows: u64,
    of: Training<Vec<f32>>,
}

/// Strategy backend plugging `PARTITION BY VECTOR` into the shared placement engine.
pub(crate) struct VectorPlacement;

/// The vector-partitioned table `table` with what every step here needs of it.
pub(crate) struct Clustered<'a> {
    table: &'a PartitionedTable,
    spec: &'a VectorPartitionSpec,
    centroids: &'a VectorCentroidTable,
    /// Position of the clustered column.
    column: usize,
    schema: Schema,
}

impl Clustered<'_> {
    fn vector<'r>(&self, row: &'r Tuple) -> Option<&'r [f32]> {
        match row.values.get(self.column) {
            Some(Value::Vector(vector)) => Some(vector),
            _ => None,
        }
    }
}

impl PlacementSnapshot for Clustered<'_> {
    fn table(&self) -> &PartitionedTable {
        self.table
    }

    fn version(&self) -> u64 {
        self.centroids.version
    }

    fn unsettled(&self) -> &[u32] {
        &self.centroids.unsettled
    }

    fn partition(&self, id: u32) -> Option<&Partition> {
        self.table.cluster_partition(id)
    }

    fn home(&self, row: &Tuple) -> Result<Option<&Partition>> {
        Ok(self.table.partition_of_vector(self.vector(row)))
    }

    fn partition_id(&self, partition: &Partition) -> Option<u32> {
        match partition.bound {
            partition::PartitionBound::VectorCluster { cluster_id } => Some(cluster_id),
            _ => None,
        }
    }
}

impl PlacementBackend for VectorPlacement {
    type Snapshot<'a> = Clustered<'a>;

    fn kind_label(&self) -> &'static str {
        "VECTOR"
    }

    fn load<'a>(&self, db: &EmbeddedDatabase, table: &'a PartitionedTable) -> Result<Option<Self::Snapshot<'a>>> {
        db.vector_clustered(table)
    }

    fn table_version(&self, table: &PartitionedTable) -> Option<u64> {
        table.centroids.as_ref().map(|centroids| centroids.version)
    }

    fn report_clean(
        &self,
        db: &EmbeddedDatabase,
        parent: &str,
        version: u64,
        clean: &[u32],
        settled_at: u64,
    ) -> Result<bool> {
        db.vector_publish(parent, |stored| {
            let current = stored.version == version;
            if current {
                stored.unsettled.retain(|cluster| !clean.contains(cluster));
                stored.settled_at = settled_at;
            }
            current
        })
    }

    fn mark_restored_unsettled(&self, db: &EmbeddedDatabase, parent: &str, ids: &[u32]) -> Result<bool> {
        db.vector_publish(parent, |centroids| {
            let trained = centroids.is_trained();
            if trained {
                centroids.rows_arrived(ids);
            }
            trained
        })
    }

    fn partition_ids(&self, table: &PartitionedTable) -> Vec<u32> {
        table.cluster_ids()
    }
}

/// `ALTER TABLE t TRAIN VECTOR CENTROIDS` or `ALTER TABLE t SPLIT VECTOR PARTITION p`:
/// which of the two `sql` is.
pub fn vector_command(sql: &str) -> Option<&'static str> {
    let mut words = partition::words(sql).map(|word| word.trim_end_matches(';'));
    let is = |word: Option<&str>, name: &str| word.is_some_and(|w| w.eq_ignore_ascii_case(name));
    if !is(words.next(), "ALTER") || !is(words.next(), "TABLE") {
        return None;
    }
    while let Some(word) = words.next() {
        for (verb, name) in [("TRAIN", "TRAIN VECTOR CENTROIDS"), ("SPLIT", "SPLIT VECTOR PARTITION")] {
            if word.eq_ignore_ascii_case(verb) {
                return is(words.next(), "VECTOR").then_some(name);
            }
        }
    }
    None
}

impl EmbeddedDatabase {
    fn vector_clustered<'a>(&self, table: &'a PartitionedTable) -> Result<Option<Clustered<'a>>> {
        let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) else {
            return Ok(None);
        };
        let schema = self.storage.catalog().get_table_schema(&table.name)?;
        let column = schema
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&spec.column))
            .ok_or_else(|| Error::internal(format!("column \"{}\" does not exist", spec.column)))?;
        Ok(Some(Clustered {
            table,
            spec,
            centroids,
            column,
            schema,
        }))
    }

    /// The clusters of the new table `parent`, all empty.
    pub(crate) fn vector_create_clusters(
        &self,
        parent: &str,
        spec: &VectorPartitionSpec,
        txn: Option<&storage::Transaction>,
    ) -> Result<()> {
        ddl_journal::run_atomic_ddl(&self.storage, || {
            for cluster in 0..spec.clusters {
                self.vector_create_cluster(parent, cluster, txn)?;
            }
            self.vector_publish(parent, |centroids| {
                *centroids = VectorCentroidTable::untrained(spec.clusters);
                true
            })
            .map(|_| ())
        })?;
        catalog::forget(&self.storage);
        self.placement_upkeep.forget(parent);
        Ok(())
    }

    /// The partition for `cluster` of `parent`, named after both.
    fn vector_create_cluster(&self, parent: &str, cluster: u32, txn: Option<&storage::Transaction>) -> Result<String> {
        let meta = self.storage.catalog();
        let base = format!("{parent}_vc_{cluster}");
        let mut name = base.clone();
        let mut attempt = 0_u32;
        while meta.table_exists(&name)? {
            attempt = attempt.saturating_add(1);
            name = format!("{base}_{attempt}");
        }
        self.partition_create_child(
            parent,
            &name,
            &partition::PartitionBound::VectorCluster { cluster_id: cluster },
            txn,
        )?;
        Ok(name)
    }

    /// Change the stored centroids of `parent` by `change`, which says whether it
    /// changed anything. The caller holds the table (any lock of it), so it is not
    /// dropped meanwhile. No statement counts the write as its own.
    fn vector_publish(&self, parent: &str, change: impl FnOnce(&mut VectorCentroidTable) -> bool) -> Result<bool> {
        self.publish_placement(parent, |ddl| {
            let mut centroids = catalog::vector_centroids(&self.storage, parent)?;
            if !change(&mut centroids) {
                return Ok(false);
            }
            catalog::stage_vector_centroids(parent, Some(&centroids), ddl)?;
            Ok(true)
        })
    }

    // -----------------------------------------------------------------
    // Routing
    // -----------------------------------------------------------------

    /// The position of the partition each row of an INSERT goes to. Those partitions
    /// are locked (shared) until the transaction ends, so the rows are where the
    /// centroids say when a sweep comes to look for misplaced ones.
    pub(crate) fn vector_route(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        schema: &Schema,
        columns: &mut Vec<String>,
        rows: &mut [Vec<LogicalExpr>],
        evaluator: &sql::Evaluator,
        txn: Option<&storage::Transaction>,
    ) -> Result<Vec<usize>> {
        let spec = match &table.vector_spec {
            Some(spec) => spec.clone(),
            None => return Err(Error::internal("VECTOR-partitioned table is missing vector_spec")),
        };
        let column = spec.column.clone();
        let values = Self::partition_routing_values(schema, &column, columns, rows, evaluator)?;
        let vectors: Vec<Option<&[f32]>> = values
            .iter()
            .map(|value| match value {
                Value::Vector(vector) => Some(vector.as_slice()),
                _ => None,
            })
            .collect();
        let reload = |table: &mut Cow<'_, PartitionedTable>| -> Result<()> {
            let now = catalog::partitioned_table(&self.storage, &table.name)?
                .ok_or_else(|| Error::internal("a vector-partitioned table disappeared under an INSERT"))?;
            let same = match (&now.centroids, &table.centroids) {
                (Some(now), Some(known)) => std::sync::Arc::ptr_eq(now, known),
                _ => false,
            };
            if !same {
                *table = Cow::Owned((*now).clone());
            }
            Ok(())
        };
        if table.partitions.is_empty() {
            // The clusters are created after their table, and a crash can come between.
            self.vector_create_clusters(&table.name, &spec, txn)?;
            reload(table)?;
        }
        if self.vector_train_on_insert(table, &vectors.iter().flatten().copied().collect::<Vec<_>>())? {
            reload(table)?;
        }
        self.route_and_lock(
            table,
            |table, positions| {
                let mut targets = Vec::with_capacity(vectors.len());
                for vector in &vectors {
                    let target = table
                        .partition_of_vector(*vector)
                        .and_then(|partition| positions.get(partition.name.as_str()))
                        .ok_or_else(|| partition::wrong_object(format!("\"{}\" has no vector cluster", table.name)))?;
                    targets.push(*target);
                }
                Ok(targets)
            },
            |table| table.centroids.as_ref().map(|centroids| centroids.version),
            reload,
        )
    }

    // -----------------------------------------------------------------
    // Upkeep steps
    // -----------------------------------------------------------------

    /// The next thing `parent` needs. `true`: there is more to do.
    pub(crate) fn vector_upkeep_step(&self, parent: &str, until: Instant) -> Result<bool> {
        let has_unsettled = {
            let locks = self.storage.table_locks().statement_scope();
            locks.lock_shared(MAIN_LEVEL, parent)?;
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                self.placement_upkeep.forget(parent);
                return Ok(false);
            };
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Ok(false);
            };
            !clustered.centroids.unsettled.is_empty()
        };
        // Rows go where they belong before that changes again.
        if has_unsettled {
            let (_, done) = self.settle_placement(&VectorPlacement, parent, Some(until), None)?;
            // A row that cannot move leaves its cluster unsettled; the others go on growing.
            let only_stuck = done && {
                let locks = self.storage.table_locks().statement_scope();
                locks.lock_shared(MAIN_LEVEL, parent)?;
                let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                    self.placement_upkeep.forget(parent);
                    return Ok(false);
                };
                let Some(clustered) = self.vector_clustered(&table)? else {
                    return Ok(false);
                };
                self.placement_upkeep.with(parent, |upkeep| {
                    let stuck = upkeep
                        .sweep
                        .as_ref()
                        .filter(|sweep| sweep.version == clustered.centroids.version);
                    stuck.is_some_and(|sweep| {
                        !sweep.stuck.is_empty()
                            && clustered
                                .centroids
                                .unsettled
                                .iter()
                                .all(|cluster| sweep.stuck.contains_key(cluster))
                    })
                })
            };
            if !only_stuck {
                return Ok(!done);
            }
        }
        let next_split = {
            let locks = self.storage.table_locks().statement_scope();
            locks.lock_shared(MAIN_LEVEL, parent)?;
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                self.placement_upkeep.forget(parent);
                return Ok(false);
            };
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Ok(false);
            };
            let clusters = clustered.table.partitions.len() as u64;
            let enough = clusters.saturating_mul(ROWS_PER_CLUSTER_TO_TRAIN);
            if clustered.centroids.trained_on < enough {
                let version = clustered.centroids.version;
                let begun = self
                    .placement_upkeep
                    .with(parent, |upkeep| {
                        upkeep
                            .training
                            .take()
                            .and_then(|run| run.downcast::<TrainingRun>().ok())
                            .map(|run| *run)
                    })
                    .filter(|run| run.version == version);
                let run = match begun {
                    Some(run) => Some(run),
                    None => {
                        let rows = self.vector_rows(&table)?;
                        match rows.values().sum::<u64>() >= enough {
                            true => Some(self.vector_begin_training(&clustered, rows)?),
                            false => None,
                        }
                    }
                };
                if let Some(run) = run {
                    return self.vector_train_on(&clustered, run, enough);
                }
            } else {
                // Somebody else was faster.
                self.placement_upkeep.with(parent, |upkeep| upkeep.training = None);
            }
            self.vector_cluster_to_split(&clustered)?
        };
        match next_split {
            Some(cluster) => self.vector_split(parent, cluster, None).map(|_| true),
            None => Ok(false),
        }
    }

    /// `added` rows went to each of these clusters: note what that makes due.
    pub(crate) fn vector_rows_added(&self, table: &PartitionedTable, added: &[(u32, u64)]) {
        let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) else {
            return;
        };
        let known = self.placement_upkeep.has_rows(&table.name);
        let at_most = if known {
            HashMap::new()
        } else {
            self.vector_rows_at_most(table)
        };
        let clusters = table.partitions.len();
        let enough = (clusters as u64).saturating_mul(ROWS_PER_CLUSTER_TO_TRAIN);
        self.placement_upkeep.with(&table.name, |upkeep| {
            if upkeep.rows.is_empty() {
                // Counted after the rows were stored, so with them.
                upkeep.rows = at_most;
            } else {
                for (cluster, rows) in added {
                    let count = upkeep.rows.entry(*cluster).or_default();
                    *count = count.saturating_add(*rows);
                }
            }
            let too_large = |cluster: u32| {
                spec.auto_split_rows.is_some_and(|limit| {
                    let limit = limit.max(FEWEST_ROWS_TO_SPLIT);
                    let limit = limit.max(upkeep.inseparable.get(&cluster).copied().unwrap_or(0));
                    upkeep.rows.get(&cluster).is_some_and(|rows| *rows > limit)
                })
            };
            let split = centroids.is_trained()
                && clusters < MOST_CLUSTERS
                && added.iter().any(|(cluster, _)| too_large(*cluster));
            let train = centroids.trained_on < enough && upkeep.rows.values().sum::<u64>() >= enough;
            let settle = upkeep.has_workable_unsettled(centroids.version, &centroids.unsettled);
            upkeep.due |= split || train || settle;
        });
    }

    /// At least as many rows as are in each cluster: the highest number a row in it
    /// can have. Integer keys raise that, so it may be far too high.
    fn vector_rows_at_most(&self, table: &PartitionedTable) -> HashMap<u32, u64> {
        let rows_ever = |id| {
            table
                .cluster_partition(id)
                .map_or(0, |p| self.storage.current_row_counter_high_water(&p.name))
        };
        table.cluster_ids().into_iter().map(|id| (id, rows_ever(id))).collect()
    }

    /// The rows in each cluster, counted now.
    fn vector_rows(&self, table: &PartitionedTable) -> Result<HashMap<u32, u64>> {
        let mut rows = HashMap::new();
        for cluster in table.cluster_ids() {
            if let Some(partition) = table.cluster_partition(cluster) {
                rows.insert(cluster, self.storage.count_table_rows(&partition.name)? as u64);
            }
        }
        self.placement_upkeep
            .with(&table.name, |upkeep| upkeep.rows.clone_from(&rows));
        Ok(rows)
    }

    /// A cluster with more rows than `auto_split_rows`, counted now.
    fn vector_cluster_to_split(&self, clustered: &Clustered<'_>) -> Result<Option<u32>> {
        let Some(limit) = clustered.spec.auto_split_rows else {
            return Ok(None);
        };
        if !clustered.centroids.is_trained() || clustered.table.partitions.len() >= MOST_CLUSTERS {
            return Ok(None);
        }
        let limit = limit.max(FEWEST_ROWS_TO_SPLIT);
        for cluster in clustered.table.cluster_ids() {
            let (at_most, limit) = self.placement_upkeep.with(&clustered.table.name, |upkeep| {
                (
                    upkeep.rows.get(&cluster).copied().unwrap_or(0),
                    limit.max(upkeep.inseparable.get(&cluster).copied().unwrap_or(0)),
                )
            });
            let Some(partition) = clustered.table.cluster_partition(cluster).filter(|_| at_most > limit) else {
                continue;
            };
            let rows = self.storage.count_table_rows(&partition.name)? as u64;
            self.placement_upkeep
                .with(&clustered.table.name, |upkeep| upkeep.rows.insert(cluster, rows));
            if rows > limit {
                return Ok(Some(cluster));
            }
        }
        Ok(None)
    }

    // -----------------------------------------------------------------
    // New centroids
    // -----------------------------------------------------------------

    /// The first rows of an untrained table: if `vectors`, which an INSERT is about
    /// to store in it, are distinct enough to tell its clusters apart, train on them
    /// now, so that they go to their own cluster at once. `true`: the table changed.
    pub(crate) fn vector_train_on_insert(&self, table: &PartitionedTable, vectors: &[&[f32]]) -> Result<bool> {
        let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) else {
            return Ok(false);
        };
        let ids = table.cluster_ids();
        if centroids.is_trained() || vectors.len() < ids.len() || self.storage.is_branch_active() {
            return Ok(false);
        }
        let dim = vectors.first().map_or(0, |v| v.len());
        let wanted = partition_vector::training_sample_size(ids.len(), dim);
        let every = vectors.len().div_ceil(wanted).max(1);
        let sample: Vec<&[f32]> = vectors.iter().step_by(every).copied().collect();
        let points = partition_vector::train_kmeans(&sample, ids.len(), spec.metric);
        if points.len() < ids.len() {
            return Ok(false);
        }
        // Centroids are no data: they stay when the statement's transaction does not.
        // Unless the table itself is only this transaction's yet. (A transaction that
        // changed an older table leaves the training to others.)
        let _commits_itself = match ddl_journal::current_non_empty() {
            None => Some(ddl_journal::unbound()),
            Some(_) if catalog::is_committed(&self.storage, &table.name)? => return Ok(false),
            Some(_) => None,
        };
        let _soon_or_not_now = ShortWait::at_most(LOCK_WAIT);
        let mut version = 0;
        let trained = self.vector_publish(&table.name, |stored| {
            let first = !stored.is_trained();
            if first {
                stored.retrain(spec.metric, points, &ids, vectors.len() as u64);
                version = stored.version;
            }
            first
        });
        if let (Ok(true), Some(lowest)) = (&trained, ids.first()) {
            if let Err(e) = self.vector_was_empty(table, *lowest, version) {
                tracing::debug!(table = %table.name, error = %e, "its first cluster is searched later");
            }
        }
        trained.or_else(|e| {
            tracing::debug!(table = %table.name, error = %e, "training on the inserted rows put off");
            Ok(false)
        })
    }

    /// Before its first training, `version`, all rows of a table went to its `lowest`
    /// cluster. If none ever did, there is nothing to search that for.
    fn vector_was_empty(&self, table: &PartitionedTable, lowest: u32, version: u64) -> Result<()> {
        let Some(partition) = table.cluster_partition(lowest) else {
            return Ok(());
        };
        let unused = || self.storage.current_row_counter_high_water(&partition.name) == 0;
        if !unused() {
            return Ok(());
        }
        // Every writer that found the table untrained is done once this is granted.
        drop(self.storage.lock_tables_exclusive(
            MAIN_LEVEL,
            &[&partition.name],
            "training the first vector clusters",
        )?);
        if unused() {
            self.vector_publish(&table.name, |stored| {
                let current = stored.version == version;
                if current {
                    stored.unsettled.retain(|cluster| *cluster != lowest);
                }
                current
            })?;
        }
        Ok(())
    }

    /// Train the centroids of `parent` on the rows each cluster holds (RS-4 per-step locking).
    /// `false`: there is no vector.
    #[allow(clippy::option_option)]
    fn vector_train(&self, parent: &str, expected_incarnation: Option<Option<u64>>) -> Result<bool> {
        let patience = Patience::new(self);
        let (rows, version, metric, clusters, dim) = {
            let (_step_lock, table) = self.verify_table_step(parent, expected_incarnation)?;
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by VECTOR",
                    parent.rsplit('.').next().unwrap_or(parent)
                )));
            };
            let dim = clustered
                .schema
                .columns
                .get(clustered.column)
                .map_or(0, |c| match c.data_type {
                    crate::DataType::Vector(dim) => dim,
                    _ => 0,
                });
            (
                self.vector_rows(&table)?,
                clustered.centroids.version,
                clustered.spec.metric,
                clustered.table.cluster_ids().len(),
                dim,
            )
        };
        let total: u64 = rows.values().sum();
        let mut non_empty = rows;
        non_empty.retain(|_, count| *count > 0);
        let wanted = partition_vector::training_sample_size(clusters, dim) as u64;
        let mut sample = Vec::new();
        for (cluster, count) in &non_empty {
            patience.check()?;
            let (_step_lock, table) = self.verify_table_step(parent, expected_incarnation)?;
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by VECTOR",
                    parent.rsplit('.').next().unwrap_or(parent)
                )));
            };
            if let Some(partition) = clustered.table.cluster_partition(*cluster) {
                let share = (wanted.saturating_mul(*count) / total.max(1)).max(1);
                self.vector_sample(&clustered, partition, *count, share, &mut sample)?;
            }
        }
        let mut run = TrainingRun {
            version,
            rows: total.max(sample.len() as u64),
            of: Training::new(sample, clusters, metric),
        };
        let mut stopped = None;
        run.of.go_on(&mut || {
            stopped = patience.check().err();
            stopped.is_some()
        });
        if let Some(error) = stopped {
            return Err(error);
        }
        let (_step_lock, table) = self.verify_table_step(parent, expected_incarnation)?;
        let Some(clustered) = self.vector_clustered(&table)? else {
            return Err(partition::wrong_object(format!(
                "\"{}\" is not partitioned by VECTOR",
                parent.rsplit('.').next().unwrap_or(parent)
            )));
        };
        self.vector_end_training(&clustered, &run)
    }

    /// Go on with `run` for a slice of the time of the INSERT this is done in front of. It is
    /// kept for the next one if that was not enough. `true`: there is more to do.
    fn vector_train_on(&self, clustered: &Clustered<'_>, mut run: TrainingRun, enough: u64) -> Result<bool> {
        // Neither the timeout nor a cancel ends it: they are the statement's, which has yet to
        // begin, and a training that is given up helps nobody.
        let slice = match self.effective_statement_timeout_ms() {
            Some(limit) => TRAINING_SLICE.min(Duration::from_millis(limit) / PART_OF_TIMEOUT),
            None => TRAINING_SLICE,
        };
        let until = Instant::now() + slice;
        if !run.of.go_on(&mut || Instant::now() >= until) {
            self.vector_keep_training(clustered, run);
            return Ok(true);
        }
        // Rows deleted since it began count for nothing: it begins again with those to come.
        let rows = self.vector_rows(clustered.table)?;
        if rows.values().sum::<u64>() < enough {
            return Ok(false);
        }
        match self.vector_end_training(clustered, &run) {
            Ok(true) => Ok(true),
            // Not again with the next INSERT.
            Ok(false) => Err(Error::query_execution("no vector to train the centroids on")),
            Err(error) => {
                self.vector_keep_training(clustered, run);
                Err(error)
            }
        }
    }

    fn vector_keep_training(&self, clustered: &Clustered<'_>, run: TrainingRun) {
        self.placement_upkeep
            .with(&clustered.table.name, |upkeep| upkeep.training = Some(Box::new(run)));
    }

    /// Read what the centroids are trained on: vectors from the `rows` each cluster holds.
    fn vector_begin_training(&self, clustered: &Clustered<'_>, mut rows: HashMap<u32, u64>) -> Result<TrainingRun> {
        let clusters = clustered.table.cluster_ids().len();
        let total: u64 = rows.values().sum();
        rows.retain(|_, rows| *rows > 0);
        let dim = clustered
            .schema
            .columns
            .get(clustered.column)
            .map_or(0, |c| match c.data_type {
                crate::DataType::Vector(dim) => dim,
                _ => 0,
            });
        let wanted = partition_vector::training_sample_size(clusters, dim) as u64;
        let mut sample = Vec::new();
        for (cluster, rows) in &rows {
            if let Some(partition) = clustered.table.cluster_partition(*cluster) {
                let share = (wanted.saturating_mul(*rows) / total.max(1)).max(1);
                self.vector_sample(clustered, partition, *rows, share, &mut sample)?;
            }
        }
        Ok(TrainingRun {
            version: clustered.centroids.version,
            rows: total.max(sample.len() as u64),
            of: Training::new(sample, clusters, clustered.spec.metric),
        })
    }

    /// Publish what `run`, which is finished, found. `false`: there is no vector.
    fn vector_end_training(&self, clustered: &Clustered<'_>, run: &TrainingRun) -> Result<bool> {
        if run.of.centroids().is_empty() {
            return Ok(false);
        }
        let ids = clustered.table.cluster_ids();
        self.vector_publish(&clustered.table.name, |stored| {
            stored.retrain(clustered.spec.metric, run.of.centroids().to_vec(), &ids, run.rows);
            true
        })
    }

    /// Up to about `share` vectors of `partition`, which has `rows` rows, from all over it.
    fn vector_sample(
        &self,
        clustered: &Clustered<'_>,
        partition: &Partition,
        rows: u64,
        share: u64,
        sample: &mut Vec<Vec<f32>>,
    ) -> Result<()> {
        let schema = self.storage.catalog().get_table_schema(&partition.name)?;
        self.storage
            .visit_spread_rows(&partition.name, &schema, rows, share, &mut |row| {
                sample.extend(clustered.vector(&row).map(<[f32]>::to_vec));
            })
    }

    /// Split `cluster` of `parent` in two by its own rows: it keeps its partition, and a
    /// new one is added for the other half. The rows follow later. `None`: no two points
    /// separate them (RS-4 per-step locking).
    #[allow(clippy::option_option)]
    fn vector_split(
        &self,
        parent: &str,
        cluster: u32,
        expected_incarnation: Option<Option<u64>>,
    ) -> Result<Option<String>> {
        let (version, metric, rows, sample) = {
            let (_step_lock, table) = self.verify_table_step(parent, expected_incarnation)?;
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by VECTOR",
                    parent.rsplit('.').next().unwrap_or(parent)
                )));
            };
            let Some(partition) = clustered.table.cluster_partition(cluster) else {
                return Err(partition::wrong_object(format!(
                    "\"{parent}\" has no cluster {cluster}"
                )));
            };
            let rows = self.storage.count_table_rows(&partition.name)? as u64;
            let dim = clustered.centroids.dim();
            let wanted = partition_vector::training_sample_size(2, dim) as u64;
            let mut sample = Vec::new();
            self.vector_sample(&clustered, partition, rows, wanted, &mut sample)?;
            (clustered.centroids.version, clustered.spec.metric, rows, sample)
        };
        let vectors: Vec<&[f32]> = sample.iter().map(Vec::as_slice).collect();
        let Some((kept, added)) = partition_vector::train_split(&vectors, metric) else {
            self.placement_upkeep.with(parent, |upkeep| {
                upkeep.inseparable.insert(cluster, rows.saturating_mul(2));
            });
            return Ok(None);
        };
        // The partition and the centroid that sends rows to it appear together.
        let _alone = self
            .storage
            .lock_tables_exclusive(MAIN_LEVEL, &[parent], "splitting a vector cluster")?;
        let name = ddl_journal::run_atomic_ddl(&self.storage, || {
            if let Some(expected) = expected_incarnation {
                if self.storage.catalog().main_table_incarnation(parent)? != expected {
                    return Err(partition::wrong_object(format!(
                        "table \"{}\" was dropped or replaced",
                        parent.rsplit('.').next().unwrap_or(parent)
                    )));
                }
            }
            let id = catalog::vector_centroids(&self.storage, parent)?.next_cluster_id;
            let name = self.vector_create_cluster(parent, id, None)?;
            let split = self.vector_publish(parent, |stored| {
                stored.version == version && stored.split(cluster, kept.clone(), id, added.clone())
            })?;
            if !split {
                return Err(Error::concurrent_update(parent));
            }
            Ok(name)
        })?;
        catalog::forget(&self.storage);
        Ok(Some(name))
    }

    // -----------------------------------------------------------------
    // The commands
    // -----------------------------------------------------------------

    /// `ALTER TABLE … TRAIN VECTOR CENTROIDS`: train every vector-partitioned table of
    /// the hierarchy `name` on the rows it holds, and move the rows. How many moved.
    pub(crate) fn vector_train_command(&self, name: &str) -> Result<u64> {
        let mut tables = Vec::new();
        self.vector_tables_under(name, 0, &mut tables)?;
        if tables.is_empty() {
            return Err(partition::wrong_object(format!(
                "\"{}\" has no partitions by VECTOR",
                name.rsplit('.').next().unwrap_or(name)
            )));
        }
        let mut moved = 0_u64;
        for parent in tables {
            moved = moved.saturating_add(self.command_on(&VectorPlacement, &parent, |db, incarnation| {
                db.vector_train(&parent, Some(incarnation)).map(|_| ())
            })?);
        }
        Ok(moved)
    }

    /// `ALTER TABLE parent SPLIT VECTOR PARTITION child`. How many rows moved.
    pub(crate) fn vector_split_command(&self, parent: &str, child: &str) -> Result<u64> {
        self.command_on(&VectorPlacement, parent, |db, incarnation| {
            let cluster = {
                let (_step_lock, table) = db.verify_table_step(parent, Some(incarnation))?;
                let Some(clustered) = db.vector_clustered(&table)? else {
                    return Err(partition::wrong_object(format!(
                        "\"{}\" is not partitioned by VECTOR",
                        parent.rsplit('.').next().unwrap_or(parent)
                    )));
                };
                let short = child.rsplit('.').next().unwrap_or(child);
                let cluster = match clustered.table.partition(child).map(|p| &p.bound) {
                    Some(partition::PartitionBound::VectorCluster { cluster_id }) => *cluster_id,
                    _ => {
                        return Err(partition::wrong_object(format!(
                            "\"{short}\" is not a cluster of \"{}\"",
                            parent.rsplit('.').next().unwrap_or(parent)
                        )))
                    }
                };
                if !clustered.centroids.is_trained() {
                    return Err(partition::wrong_object(format!(
                        "\"{}\" has no centroids yet: run ALTER TABLE … TRAIN VECTOR CENTROIDS first",
                        parent.rsplit('.').next().unwrap_or(parent)
                    )));
                }
                cluster
            };
            match db.vector_split(parent, cluster, Some(incarnation))? {
                Some(_) => Ok(()),
                None => Err(Error::query_execution(format!(
                    "cluster \"{}\" cannot be split: its vectors do not form two groups",
                    child.rsplit('.').next().unwrap_or(child)
                ))),
            }
        })
    }

    /// `name` and the tables below it that are partitioned by VECTOR.
    fn vector_tables_under(&self, name: &str, depth: usize, out: &mut Vec<String>) -> Result<()> {
        let Some(table) = catalog::partitioned_table(&self.storage, name)?.filter(|_| depth < 64) else {
            return Ok(());
        };
        if table.vector_spec.is_some() {
            out.push(table.name.clone());
        } else {
            for partition in &table.partitions {
                self.vector_tables_under(&partition.name, depth + 1, out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{catalog, vector_command};
    use crate::EmbeddedDatabase;

    #[test]
    fn nothing_is_kept_for_a_table_that_is_gone() {
        for gone in ["DROP TABLE q", "ALTER TABLE q RENAME TO r"] {
            let db = EmbeddedDatabase::new_in_memory().unwrap();
            db.execute("CREATE TABLE o (id INT)").unwrap();
            db.execute("CREATE TABLE q (id INT, emb VECTOR(2)) PARTITION BY VECTOR (emb USING l2, CLUSTERS 2)")
                .unwrap();
            // One by one: an INSERT of several rows would be trained on at once.
            for id in 0..80 {
                db.execute(&format!("INSERT INTO q VALUES ({id}, '[{id},{}]')", id % 7))
                    .unwrap();
            }
            let known = || db.placement_upkeep.contains_table("q");
            assert!(known());
            db.execute(gone).unwrap();
            db.execute("INSERT INTO o SELECT 1").unwrap();
            assert!(!known(), "{gone}");
        }
    }

    #[test]
    fn only_its_own_table_can_put_a_first_training_off() {
        let create = "PARTITION BY VECTOR (emb USING l2, CLUSTERS 2)";
        let rows = "(1, '[0,0]'), (2, '[0,1]'), (3, '[9,9]'), (4, '[9,8]')";
        let open = || {
            let db = EmbeddedDatabase::new_in_memory().unwrap();
            for table in ["q", "other"] {
                db.execute(&format!("CREATE TABLE {table} (id INT, emb VECTOR(2)) {create}"))
                    .unwrap();
            }
            db
        };
        let trained = |db: &EmbeddedDatabase| {
            let table = catalog::partitioned_table(&db.storage, "q").unwrap().unwrap();
            table.centroids.as_ref().is_some_and(|centroids| centroids.is_trained())
        };
        let insert = |db: &EmbeddedDatabase| db.execute(&format!("INSERT INTO q VALUES {rows}")).unwrap();
        let (db, elsewhere) = (open(), open());
        let of_another_table = db.storage.layout_epochs().centroid_writes("other");
        let in_another_database = elsewhere.storage.layout_epochs().centroid_writes("q");
        let held = (of_another_table.lock(), in_another_database.lock());
        insert(&db);
        assert!(trained(&db));

        // Its own centroids are being written: the rows are stored, and a later INSERT trains.
        insert(&elsewhere);
        assert!(!trained(&elsewhere));
        drop(held);
        insert(&elsewhere);
        assert!(trained(&elsewhere));
    }

    #[test]
    fn vector_commands_are_told_from_other_alters() {
        for (sql, command) in [
            ("ALTER TABLE t TRAIN VECTOR CENTROIDS", Some("TRAIN VECTOR CENTROIDS")),
            (
                "alter table if exists only s.t train vector centroids;",
                Some("TRAIN VECTOR CENTROIDS"),
            ),
            ("ALTER TABLE t SPLIT VECTOR PARTITION p", Some("SPLIT VECTOR PARTITION")),
            (
                "ALTER TABLE \"to train vector\" TRAIN VECTOR CENTROIDS",
                Some("TRAIN VECTOR CENTROIDS"),
            ),
            ("ALTER TABLE \"to train vector\" ADD COLUMN x text", None),
            ("ALTER TABLE train ADD COLUMN vector text", None),
            ("ALTER TABLE t PARTITION BY VECTOR (v)", None),
            ("SELECT 'ALTER TABLE t TRAIN VECTOR CENTROIDS'", None),
        ] {
            assert_eq!(vector_command(sql), command, "{sql}");
        }
    }
}
