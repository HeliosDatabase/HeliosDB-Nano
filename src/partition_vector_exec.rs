//! Keeping a `PARTITION BY VECTOR` table clustered: its clusters are created,
//! trained and split here, and rows move to the cluster they belong to.
//! `storage::partition_vector` says which one that is.
//!
//! **New centroids move no row.** Training and splitting publish them in one
//! catalog write that marks every cluster whose rows may now belong elsewhere
//! *unsettled*. The rows follow, a few at a time ([`EmbeddedDatabase::vector_settle`]).
//!
//! **No background thread does it.** `ALTER TABLE … TRAIN VECTOR CENTROIDS` and
//! `… SPLIT VECTOR PARTITION …` run to the end. Whatever else a table needs is
//! done in slices of some milliseconds before an INSERT into it takes its first
//! lock ([`EmbeddedDatabase::vector_upkeep_before`]): the statements that make a
//! cluster grow pay for its split. A training that needs more time than one slice
//! goes on where it was with the next INSERT.
//!
//! **No row is missed or lost on the way:**
//!
//! * A query reads the unsettled clusters whatever their distance.
//! * A writer that has routed its rows locks their clusters (shared, until its
//!   transaction ends) and looks at the centroids again. A cluster is searched
//!   for misplaced rows only after it was locked exclusively once: from then on
//!   every writer in it has routed by the new centroids, so one pass finds all.
//! * A move holds both clusters exclusively, for one short transaction. An
//!   UPDATE or DELETE that has read one of them holds it shared, so no row jumps
//!   over the scan of a statement that changes rows. A SELECT locks nothing: it
//!   is told that rows moved, and runs again
//!   (`storage::layout_epochs::LayoutEpochs::rows_moving`).

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::sql::logical_plan::{LogicalExpr, LogicalPlan};
use crate::sql::partition::{self, VectorPartitionSpec};
use crate::storage::partition_catalog::{self as catalog, Partition, PartitionedTable};
use crate::storage::partition_vector::{self, Training, VectorCentroidTable};
use crate::storage::table_locks::{ShortWait, MAIN_LEVEL};
use crate::storage::{self, ddl_journal, layout_epochs};
use crate::{sql, EmbeddedDatabase, Error, LockedRow, Result, Schema, Tuple, Value};

/// How long the upkeep before one INSERT may take.
const SLICE: Duration = Duration::from_millis(20);
/// How long it may train new centroids: until that is done every search reads all rows.
/// At most this part of the statement's timeout.
const TRAINING_SLICE: Duration = Duration::from_millis(200);
const PART_OF_TIMEOUT: u32 = 4;
/// How long it waits for each lock, and how long it is left alone after it failed.
const LOCK_WAIT: Duration = Duration::from_millis(20);
const PAUSE_AFTER_FAILURE: Duration = Duration::from_millis(500);
/// The most rows one transaction moves: their clusters are locked meanwhile.
const MOST_ROWS_MOVED_AT_ONCE: usize = 64;
/// With this many rows per cluster, centroids trained on fewer are trained again.
const ROWS_PER_CLUSTER_TO_TRAIN: u64 = 40;
/// A cluster with fewer rows is not split, whatever `auto_split_rows` says.
const FEWEST_ROWS_TO_SPLIT: u64 = 4;
/// The most clusters automatic splits make of one table.
const MOST_CLUSTERS: usize = 4096;

/// What the `PARTITION BY VECTOR` tables of one database still need done. Kept in
/// memory only: what a restart forgets, the next INSERTs find out again.
#[derive(Default)]
pub struct VectorUpkeep {
    /// Whether any table needs anything: all that an INSERT into another table reads.
    any_due: AtomicBool,
    tables: Mutex<HashMap<String, Upkeep>>,
}

/// What is known of one table.
#[derive(Default)]
struct Upkeep {
    due: bool,
    /// Not before this moment.
    not_before: Option<Instant>,
    /// How often in a row, or almost, others had not let go of its clusters in time.
    failures: u32,
    /// At most this many rows are in each cluster.
    rows: HashMap<u32, u64>,
    /// Clusters no two points separate, and the number of rows to try again at.
    inseparable: HashMap<u32, u64>,
    sweep: Option<Sweep>,
    training: Option<TrainingRun>,
    /// What moving one row took lately.
    per_row: Option<Duration>,
}

/// Did a move fail for a reason that has nothing to do with the row: another transaction
/// was in the way, or the statement was stopped?
/// The time a command has, and its user: it moves rows for as long as it takes.
struct Patience {
    began: Instant,
    limit: Option<Duration>,
}

impl Patience {
    fn check(&self) -> Result<()> {
        if crate::session_take_cancel_request() {
            return Err(Error::query_cancelled("canceling statement due to user request"));
        }
        match self.limit {
            Some(limit) if self.began.elapsed() >= limit => Err(Error::query_timeout(
                "canceling statement due to statement timeout. The rows that have not moved follow with later INSERTs",
            )),
            _ => Ok(()),
        }
    }
}

fn goes_on_later(error: &Error) -> bool {
    error.is_retryable() || matches!(error, Error::QueryTimeout(_) | Error::QueryCancelled(_))
}

/// A training that later INSERTs go on with.
struct TrainingRun {
    /// The version of the centroids it replaces.
    version: u64,
    /// How many rows the table had.
    rows: u64,
    of: Training<Vec<f32>>,
}

/// The search for misplaced rows, under one version of the centroids.
struct Sweep {
    version: u64,
    /// The clusters it is through with.
    clean: Vec<u32>,
    /// Those that keep a row that would not move.
    stuck: Vec<u32>,
    /// The cluster it is in, and the key of the last row it looked at.
    at: Option<(u32, Option<Vec<u8>>)>,
}

impl VectorUpkeep {
    fn with<T>(&self, table: &str, act: impl FnOnce(&mut Upkeep) -> T) -> T {
        let mut tables = self.tables.lock();
        let out = act(tables.entry(table.to_string()).or_default());
        self.any_due
            .store(tables.values().any(|upkeep| upkeep.due), Ordering::Relaxed);
        out
    }

    /// Is something due for `table`, and may it be done now? Then it is this
    /// caller's to do.
    fn take_due(&self, table: &str) -> bool {
        if !self.tables.lock().get(table).is_some_and(|upkeep| upkeep.due) {
            return false;
        }
        self.with(table, |upkeep| {
            let now = upkeep.not_before.is_none_or(|moment| Instant::now() >= moment);
            upkeep.due = !now;
            now
        })
    }

    /// The tables something is due for, if it may be done now.
    fn due_tables(&self) -> Vec<String> {
        let now = Instant::now();
        let ready = |upkeep: &Upkeep| upkeep.due && upkeep.not_before.is_none_or(|moment| now >= moment);
        let tables = self.tables.lock();
        tables
            .iter()
            .filter(|(_, upkeep)| ready(upkeep))
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn forget(&self, table: &str) {
        self.with(table, |upkeep| *upkeep = Upkeep::default());
        self.tables.lock().remove(table);
    }
}

/// A row that is in another cluster than its vector belongs to.
struct Misplaced {
    row: Tuple,
    key: Vec<u8>,
}

/// The vector-partitioned table `table` with what every step here needs of it.
struct Clustered<'a> {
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

    fn home(&self, row: &Tuple) -> Option<&Partition> {
        self.table.partition_of_vector(self.vector(row))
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
        self.vector_upkeep.forget(parent);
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
        let written = {
            let writes = self.storage.layout_epochs().centroid_writes(parent);
            let _one_at_a_time = writes
                .try_lock_for(self.storage.table_locks().timeout())
                .ok_or_else(|| Error::table_lock_timeout(parent, "its centroids are being changed", Duration::ZERO))?;
            let mut centroids = catalog::vector_centroids(&self.storage, parent)?;
            if !change(&mut centroids) {
                return Ok(false);
            }
            layout_epochs::outside_statement(|| {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                catalog::stage_vector_centroids(parent, Some(&centroids), &mut ddl)?;
                ddl.commit()
            })?
        };
        written.wait_replicated();
        Ok(true)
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
        let locks = self.storage.table_locks().statement_scope();
        loop {
            let mut positions: HashMap<&str, usize> = HashMap::new();
            for (position, partition) in table.partitions.iter().enumerate() {
                positions.insert(&partition.name, position);
            }
            let mut targets = Vec::with_capacity(vectors.len());
            for vector in &vectors {
                let target = table
                    .partition_of_vector(*vector)
                    .and_then(|partition| positions.get(partition.name.as_str()))
                    .ok_or_else(|| partition::wrong_object(format!("\"{}\" has no vector cluster", table.name)))?;
                targets.push(*target);
            }
            if self.storage.is_branch_active() {
                return Ok(targets);
            }
            // By name, as whoever locks several of them exclusively does.
            let mut distinct: Vec<&str> = targets
                .iter()
                .filter_map(|at| table.partitions.get(*at))
                .map(|partition| partition.name.as_str())
                .collect();
            distinct.sort_unstable();
            distinct.dedup();
            for partition in distinct {
                locks.lock_shared(MAIN_LEVEL, partition)?;
            }
            let routed_by = table.centroids.as_ref().map(|centroids| centroids.version);
            reload(table)?;
            if routed_by == table.centroids.as_ref().map(|centroids| centroids.version) {
                return Ok(targets);
            }
        }
    }

    // -----------------------------------------------------------------
    // Before and after an INSERT
    // -----------------------------------------------------------------

    /// `plan` is about to run in `txn` and has locked nothing yet: if it is an INSERT
    /// into a table that needs upkeep, do a slice of it. One atomic load otherwise.
    #[inline]
    pub(crate) fn vector_upkeep_before(&self, plan: &LogicalPlan, txn: Option<&storage::Transaction>) {
        if self.vector_upkeep.any_due.load(Ordering::Relaxed) {
            self.vector_upkeep_slice(plan, txn);
        }
    }

    #[cold]
    fn vector_upkeep_slice(&self, plan: &LogicalPlan, txn: Option<&storage::Transaction>) {
        let (LogicalPlan::Insert { table_name, .. } | LogicalPlan::InsertSelect { table_name, .. }) = plan else {
            return;
        };
        // Upkeep commits on its own. The transaction it runs in front of must hold no
        // lock it would wait for, and no snapshot that a moved row would conflict with.
        let unburdened = |txn: &storage::Transaction| !txn.has_any_writes() && !txn.validates_writes();
        let free = match txn {
            Some(txn) => unburdened(txn),
            None if self.global_txn_visible() => {
                let open = self.lock_owned_global_txn();
                open.as_ref().and_then(|txn| txn.as_ref()).is_some_and(unburdened)
            }
            None => true,
        };
        if !free || self.storage.is_branch_active() || ddl_journal::current_non_empty().is_some() {
            return;
        }
        let own_locks = self.storage.table_locks().separate_owner();
        let mut due_tables = self.vector_upkeep.due_tables();
        due_tables.retain(|due| {
            // It was dropped or has another name now.
            let gone = matches!(catalog::partitioned_table(&self.storage, due), Ok(None));
            if gone {
                self.vector_upkeep.forget(due);
            }
            !gone
        });
        let due = due_tables
            .into_iter()
            .find(|due| due == table_name || catalog::top_of(&self.storage, due).is_ok_and(|top| top == *table_name));
        let Some(table_name) = &due else {
            return;
        };
        if own_locks.outer_holds(MAIN_LEVEL, table_name) || !self.vector_upkeep.take_due(table_name) {
            return;
        }
        let _commits_itself = ddl_journal::unbound();
        // Where writers never pause, it waits longer for them, but more rarely.
        let failures = self.vector_upkeep.with(table_name, |upkeep| upkeep.failures);
        let _soon_or_not_now = ShortWait::at_most(LOCK_WAIT * (1 << failures.min(4)));
        let outcome = layout_epochs::outside_statement(|| self.vector_upkeep_step(table_name, Instant::now() + SLICE));
        match outcome {
            Ok(more) => self.vector_upkeep.with(table_name, |upkeep| {
                upkeep.not_before = None;
                upkeep.failures = failures.saturating_sub(1);
                upkeep.due |= more;
            }),
            Err(e) => {
                tracing::debug!(table = %table_name, error = %e, "vector cluster upkeep put off");
                self.vector_upkeep.with(table_name, |upkeep| {
                    upkeep.not_before = Some(Instant::now() + PAUSE_AFTER_FAILURE * (1 << failures.min(3)));
                    upkeep.failures = failures.saturating_add(1);
                    upkeep.due = true;
                });
            }
        }
    }

    /// `tables` were emptied: forget what was found out about their rows.
    pub(crate) fn vector_rows_gone(&self, tables: &[String]) {
        if self.vector_upkeep.tables.lock().is_empty() {
            return;
        }
        for table in tables {
            self.vector_upkeep.forget(table);
            // A cluster may have been emptied by its own name.
            if let Ok(Some(parent)) = catalog::parent_of(&self.storage, table) {
                self.vector_upkeep.forget(&parent);
            }
        }
    }

    /// The next thing `parent` needs. `true`: there is more to do.
    fn vector_upkeep_step(&self, parent: &str, until: Instant) -> Result<bool> {
        let locks = self.storage.table_locks().statement_scope();
        locks.lock_shared(MAIN_LEVEL, parent)?;
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            self.vector_upkeep.forget(parent);
            return Ok(false);
        };
        let Some(clustered) = self.vector_clustered(&table)? else {
            return Ok(false);
        };
        // Rows go where they belong before that changes again.
        if !clustered.centroids.unsettled.is_empty() {
            let (_, done) = self.vector_settle(parent, Some(until))?;
            // A row that cannot move leaves its cluster unsettled; the others go on growing.
            let only_stuck = done
                && self.vector_upkeep.with(parent, |upkeep| {
                    let stuck = upkeep.sweep.as_ref().map_or(&[][..], |sweep| sweep.stuck.as_slice());
                    !stuck.is_empty()
                        && clustered
                            .centroids
                            .unsettled
                            .iter()
                            .all(|cluster| stuck.contains(cluster))
                });
            if !only_stuck {
                return Ok(!done);
            }
        }
        let clusters = clustered.table.partitions.len() as u64;
        let enough = clusters.saturating_mul(ROWS_PER_CLUSTER_TO_TRAIN);
        if clustered.centroids.trained_on < enough {
            let version = clustered.centroids.version;
            let begun = self
                .vector_upkeep
                .with(parent, |upkeep| upkeep.training.take())
                .filter(|run| run.version == version);
            let run = match begun {
                Some(run) => Some(run),
                None => {
                    let rows = self.vector_rows(&table)?;
                    match rows.values().sum::<u64>() >= enough {
                        true => Some(self.vector_begin_training(&clustered, rows, None)?),
                        false => None,
                    }
                }
            };
            if let Some(run) = run {
                return self.vector_train_on(&clustered, run, enough);
            }
        } else {
            // Somebody else was faster.
            self.vector_upkeep.with(parent, |upkeep| upkeep.training = None);
        }
        match self.vector_cluster_to_split(&clustered)? {
            Some(cluster) => self.vector_split(&clustered, cluster).map(|_| true),
            None => Ok(false),
        }
    }

    /// `added` rows went to each of these clusters: note what that makes due.
    pub(crate) fn vector_rows_added(&self, table: &PartitionedTable, added: &[(u32, u64)]) {
        let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) else {
            return;
        };
        let known = self
            .vector_upkeep
            .tables
            .lock()
            .get(&table.name)
            .is_some_and(|u| !u.rows.is_empty());
        let at_most = if known {
            HashMap::new()
        } else {
            self.vector_rows_at_most(table)
        };
        let clusters = table.partitions.len();
        let enough = (clusters as u64).saturating_mul(ROWS_PER_CLUSTER_TO_TRAIN);
        self.vector_upkeep.with(&table.name, |upkeep| {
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
            upkeep.due |= split || train || !centroids.unsettled.is_empty();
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
        self.vector_upkeep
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
            let (at_most, limit) = self.vector_upkeep.with(&clustered.table.name, |upkeep| {
                (
                    upkeep.rows.get(&cluster).copied().unwrap_or(0),
                    limit.max(upkeep.inseparable.get(&cluster).copied().unwrap_or(0)),
                )
            });
            let Some(partition) = clustered.table.cluster_partition(cluster).filter(|_| at_most > limit) else {
                continue;
            };
            let rows = self.storage.count_table_rows(&partition.name)? as u64;
            self.vector_upkeep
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

    /// Train the centroids on the `rows` each cluster holds. `false`: there is no vector.
    fn vector_train(&self, clustered: &Clustered<'_>, rows: HashMap<u32, u64>) -> Result<bool> {
        let patience = self.vector_patience();
        let mut run = self.vector_begin_training(clustered, rows, Some(&patience))?;
        let mut stopped = None;
        run.of.go_on(&mut || {
            stopped = patience.check().err();
            stopped.is_some()
        });
        match stopped {
            Some(error) => Err(error),
            None => self.vector_end_training(clustered, &run),
        }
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
        self.vector_upkeep
            .with(&clustered.table.name, |upkeep| upkeep.training = Some(run));
    }

    /// Read what the centroids are trained on: vectors from the `rows` each cluster holds.
    fn vector_begin_training(
        &self,
        clustered: &Clustered<'_>,
        mut rows: HashMap<u32, u64>,
        patience: Option<&Patience>,
    ) -> Result<TrainingRun> {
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
            if let Some(patience) = patience {
                patience.check()?;
            }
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

    fn vector_patience(&self) -> Patience {
        Patience {
            began: Instant::now(),
            limit: self.effective_statement_timeout_ms().map(Duration::from_millis),
        }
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

    /// Split `cluster` in two by its own rows: it keeps its partition, and a new one
    /// is added for the other half. The rows follow later. `None`: no two points
    /// separate them.
    fn vector_split(&self, clustered: &Clustered<'_>, cluster: u32) -> Result<Option<String>> {
        let parent = clustered.table.name.as_str();
        let Some(partition) = clustered.table.cluster_partition(cluster) else {
            return Err(partition::wrong_object(format!(
                "\"{parent}\" has no cluster {cluster}"
            )));
        };
        let rows = self.storage.count_table_rows(&partition.name)? as u64;
        let dim = clustered.centroids.dim();
        let wanted = partition_vector::training_sample_size(2, dim) as u64;
        let mut sample = Vec::new();
        self.vector_sample(clustered, partition, rows, wanted, &mut sample)?;
        let vectors: Vec<&[f32]> = sample.iter().map(Vec::as_slice).collect();
        let Some((kept, added)) = partition_vector::train_split(&vectors, clustered.spec.metric) else {
            self.vector_upkeep.with(parent, |upkeep| {
                upkeep.inseparable.insert(cluster, rows.saturating_mul(2));
            });
            return Ok(None);
        };
        // The partition and the centroid that sends rows to it appear together.
        let _alone = self
            .storage
            .lock_tables_exclusive(MAIN_LEVEL, &[parent], "splitting a vector cluster")?;
        let name = ddl_journal::run_atomic_ddl(&self.storage, || {
            let id = catalog::vector_centroids(&self.storage, parent)?.next_cluster_id;
            let name = self.vector_create_cluster(parent, id, None)?;
            let split = self.vector_publish(parent, |stored| {
                stored.version == clustered.centroids.version && stored.split(cluster, kept, id, added)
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
    // Rows follow
    // -----------------------------------------------------------------

    /// Move the rows of `parent`'s unsettled clusters to where they belong, until
    /// that moment if there is one. How many moved, and whether that is all.
    fn vector_settle(&self, parent: &str, until: Option<Instant>) -> Result<(u64, bool)> {
        let mut moved = 0_u64;
        let patience = self.vector_patience();
        loop {
            if until.is_none() {
                patience.check()?;
            }
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                return Ok((moved, true));
            };
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Ok((moved, true));
            };
            let version = clustered.centroids.version;
            let mut sweep = self
                .vector_upkeep
                .with(parent, |upkeep| upkeep.sweep.take())
                .filter(|sweep| sweep.version == version)
                .unwrap_or(Sweep {
                    version,
                    clean: Vec::new(),
                    stuck: Vec::new(),
                    at: None,
                });
            let unsettled = &clustered.centroids.unsettled;
            let next = unsettled
                .iter()
                .copied()
                .find(|cluster| !sweep.clean.contains(cluster) && !sweep.stuck.contains(cluster));
            let outcome = match next {
                Some(cluster) => self.vector_sweep_on(&clustered, cluster, &mut sweep, until),
                None => Ok(0),
            };
            // Each write of the list rewrites all centroids, so not after every cluster.
            let through = next.is_none();
            let report = !sweep.clean.is_empty() && (through || sweep.clean.len() * 8 >= unsettled.len());
            if report && outcome.is_ok() {
                self.vector_publish(parent, |stored| {
                    let current = stored.version == version;
                    if current {
                        stored.unsettled.retain(|cluster| !sweep.clean.contains(cluster));
                        stored.settled_at = self.storage.next_timestamp();
                    }
                    current
                })?;
                sweep.clean.clear();
            }
            self.vector_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
            moved = moved.saturating_add(outcome?);
            if through {
                return Ok((moved, true));
            }
            if until.is_some_and(|moment| Instant::now() >= moment) {
                return Ok((moved, false));
            }
        }
    }

    /// The rows of `table`, if it is clustered, come from a dump whose centroids can be a
    /// little newer than they are: see that each is in its cluster.
    pub(crate) fn vector_settle_restored(&self, table: &str) -> Result<()> {
        let clusters = match catalog::partitioned_table(&self.storage, table)? {
            Some(table) if table.vector_spec.is_some() => table.cluster_ids(),
            _ => return Ok(()),
        };
        self.vector_publish(table, |centroids| {
            let trained = centroids.is_trained();
            if trained {
                centroids.rows_arrived(&clusters);
            }
            trained
        })?;
        if let Err(e) = self.vector_settle(table, None) {
            if matches!(e, Error::QueryTimeout(_) | Error::QueryCancelled(_)) {
                return Err(e);
            }
            // Queries read every cluster until a later INSERT has finished it.
            tracing::warn!(table = %table, error = %e, "the rows of a restored table were not settled in its clusters");
        }
        Ok(())
    }

    /// Search on in `cluster` for rows of other clusters and move what is found first.
    fn vector_sweep_on(
        &self,
        clustered: &Clustered<'_>,
        cluster: u32,
        sweep: &mut Sweep,
        until: Option<Instant>,
    ) -> Result<u64> {
        let Some(partition) = clustered.table.cluster_partition(cluster) else {
            sweep.clean.push(cluster);
            return Ok(0);
        };
        if sweep.at.as_ref().is_none_or(|(at, _)| *at != cluster) {
            // Every writer that routed by older centroids is done once this is granted.
            drop(self.storage.lock_tables_exclusive(
                MAIN_LEVEL,
                &[&partition.name],
                "starting to settle a vector cluster",
            )?);
            sweep.at = Some((cluster, None));
        }
        // Not all of the slice may go by waiting for that.
        let until = until.map(|moment| moment.max(Instant::now() + SLICE / 4));
        let after = sweep.at.take().and_then(|(_, key)| key);
        let per_row = self
            .vector_upkeep
            .with(&clustered.table.name, |upkeep| upkeep.per_row)
            .filter(|_| until.is_some());
        let most = per_row.map_or(MOST_ROWS_MOVED_AT_ONCE, |per_row| {
            let fit = SLICE.as_nanos() / per_row.as_nanos().max(1);
            usize::try_from(fit).unwrap_or(1).clamp(1, MOST_ROWS_MOVED_AT_ONCE)
        });

        let epoch = self.storage.row_locks().table_epoch(&partition.name);
        let schema = self.storage.catalog().get_table_schema(&partition.name)?;
        let mut last = after.clone();
        let mut found: Vec<Misplaced> = Vec::new();
        let mut stopped = false;
        self.storage.visit_rows(
            &partition.name,
            &schema,
            after.as_deref(),
            after.is_some(),
            &mut |key, row| {
                last = Some(key.to_vec());
                if clustered.home(&row).is_some_and(|home| home.name != partition.name) {
                    found.push(Misplaced { row, key: key.to_vec() });
                }
                stopped = found.len() >= most || until.is_some_and(|moment| Instant::now() >= moment);
                Ok(!stopped)
            },
        )?;

        let started = Instant::now();
        let mut moved = 0_u64;
        if !found.is_empty() {
            let count = found.len();
            let mut left_behind = false;
            match self.vector_move(clustered, partition, &schema, epoch, &found) {
                Ok(done) => moved = done,
                Err(e) if goes_on_later(&e) => {
                    // Try the same rows again.
                    sweep.at = Some((cluster, after));
                    return Err(e);
                }
                // One row that cannot move must not keep the others.
                Err(_) => {
                    for one in found.chunks(1) {
                        match self.vector_move(clustered, partition, &schema, epoch, one) {
                            Ok(done) => moved = moved.saturating_add(done),
                            Err(e) if goes_on_later(&e) => {
                                sweep.at = Some((cluster, after));
                                return Err(e);
                            }
                            Err(e) => {
                                left_behind = true;
                                tracing::warn!(
                                    table = %clustered.table.name,
                                    partition = %partition.name,
                                    row = %String::from_utf8_lossy(&one.first().map(|m| m.key.clone()).unwrap_or_default()),
                                    error = %e,
                                    "a row cannot be moved to its vector cluster; queries keep reading this cluster"
                                );
                            }
                        }
                    }
                }
            }
            if left_behind {
                sweep.stuck.push(cluster);
                return Ok(moved);
            }
            let took = started.elapsed() / u32::try_from(count).unwrap_or(u32::MAX);
            self.vector_upkeep
                .with(&clustered.table.name, |upkeep| upkeep.per_row = Some(took));
        }
        if stopped {
            sweep.at = Some((cluster, last));
        } else {
            sweep.clean.push(cluster);
        }
        Ok(moved)
    }

    /// Move `rows`, read from `from` after `epoch`, to where they belong.
    ///
    /// This holds locks while it waits for others, and so do transactions, in whatever
    /// order their statements came: it never waits long, but lets go and begins again.
    fn vector_move(
        &self,
        clustered: &Clustered<'_>,
        from: &Partition,
        schema: &Schema,
        epoch: u64,
        rows: &[Misplaced],
    ) -> Result<u64> {
        if ShortWait::in_force() {
            return self.vector_move_now(clustered, from, schema, epoch, rows);
        }
        let give_up = Instant::now() + self.storage.table_locks().timeout();
        let mut pause = Duration::from_millis(5);
        loop {
            let outcome = {
                let _not_long = ShortWait::at_most(LOCK_WAIT * 5);
                self.vector_move_now(clustered, from, schema, epoch, rows)
            };
            match outcome {
                Err(e) if e.is_retryable() && Instant::now() < give_up => {
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(LOCK_WAIT * 5);
                }
                outcome => return outcome,
            }
        }
    }

    fn vector_move_now(
        &self,
        clustered: &Clustered<'_>,
        from: &Partition,
        schema: &Schema,
        epoch: u64,
        rows: &[Misplaced],
    ) -> Result<u64> {
        let mut targets: HashMap<&str, Schema> = HashMap::new();
        for misplaced in rows {
            if let Some(home) = clustered.home(&misplaced.row) {
                if !targets.contains_key(home.name.as_str()) {
                    targets.insert(&home.name, self.storage.catalog().get_table_schema(&home.name)?);
                }
            }
        }
        let root = catalog::top_of(&self.storage, &clustered.table.name)?;
        let mut names: Vec<&str> = targets.keys().copied().collect();
        names.push(&from.name);
        let _locked = self
            .storage
            .lock_tables_exclusive(MAIN_LEVEL, &names, "moving rows to their vector cluster")?;
        // With other centroids the rows may belong elsewhere: a new search finds them.
        let now = catalog::partitioned_table(&self.storage, &clustered.table.name)?;
        let version = now.and_then(|table| table.centroids.as_ref().map(|centroids| centroids.version));
        if version != Some(clustered.centroids.version) {
            return Ok(0);
        }
        let _readers_told = self.storage.layout_epochs().rows_moving(&root);
        let shared_keys = self.partition_shared_keys(clustered.table)?;
        let mut counts: HashMap<u32, u64> = HashMap::new();
        let moved = self.in_own_transaction(true, |txn| {
            let mut moved = 0_u64;
            for misplaced in rows {
                let row = match self.lock_row_for_change(txn, &from.name, schema, misplaced.row.clone(), epoch)? {
                    LockedRow::Same(row) | LockedRow::Moved(row) => row,
                    LockedRow::Gone => continue,
                };
                // It may have been given another vector since.
                let Some(home) = clustered.home(&row).filter(|home| home.name != from.name) else {
                    continue;
                };
                let Some(target) = targets.get(home.name.as_str()) else {
                    continue;
                };
                shared_keys.hold(txn, schema, &row)?;
                self.relocate_row(txn, None, (&from.name, schema), (&home.name, target), &row)?;
                if let partition::PartitionBound::VectorCluster { cluster_id } = home.bound {
                    *counts.entry(cluster_id).or_default() += 1;
                }
                moved = moved.saturating_add(1);
            }
            Ok(moved)
        })?;
        self.vector_upkeep.with(&clustered.table.name, |upkeep| {
            if let partition::PartitionBound::VectorCluster { cluster_id } = from.bound {
                if let Some(rows) = upkeep.rows.get_mut(&cluster_id) {
                    *rows = rows.saturating_sub(moved);
                }
            }
            for (cluster, more) in counts {
                let rows = upkeep.rows.entry(cluster).or_default();
                *rows = rows.saturating_add(more);
            }
        });
        Ok(moved)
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
            moved = moved.saturating_add(self.vector_command_on(&parent, |clustered| {
                self.vector_train(clustered, self.vector_rows(clustered.table)?)
                    .map(|_| ())
            })?);
        }
        Ok(moved)
    }

    /// `ALTER TABLE parent SPLIT VECTOR PARTITION child`. How many rows moved.
    pub(crate) fn vector_split_command(&self, parent: &str, child: &str) -> Result<u64> {
        self.vector_command_on(parent, |clustered| {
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
            match self.vector_split(clustered, cluster)? {
                Some(_) => Ok(()),
                None => Err(Error::query_execution(format!(
                    "cluster \"{short}\" cannot be split: its vectors do not form two groups"
                ))),
            }
        })
    }

    /// Settle `parent`, change its centroids by `change` and settle it again.
    fn vector_command_on(&self, parent: &str, change: impl FnOnce(&Clustered<'_>) -> Result<()>) -> Result<u64> {
        let _own = self.storage.table_locks().separate_owner();
        let locks = self.storage.table_locks().statement_scope();
        locks.lock_shared(MAIN_LEVEL, parent)?;
        layout_epochs::outside_statement(|| {
            let (before, _) = self.vector_settle(parent, None)?;
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                return Ok(before);
            };
            let Some(clustered) = self.vector_clustered(&table)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by VECTOR",
                    parent.rsplit('.').next().unwrap_or(parent)
                )));
            };
            change(&clustered)?;
            let (after, _) = self.vector_settle(parent, None)?;
            Ok(before.saturating_add(after))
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
            let known = || db.vector_upkeep.tables.lock().contains_key("q");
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
