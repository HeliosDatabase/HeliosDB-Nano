//! Shared placement-driven settling, sweeping, row relocation, and upkeep
//! scheduling for self-partitioned tables (`VECTOR`, `HILBERT`, `ZORDER`,
//! `COMMUNITY`).
//!
//! Strategy-specific routing, training, splitting, and re-clustering implement
//! [`PlacementBackend`] and [`PlacementSnapshot`] and delegate all row
//! movement, fencing, per-step locking, and slice upkeep here.

use std::any::Any;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::sql::logical_plan::LogicalPlan;
use crate::sql::partition;
use crate::storage::partition_catalog::{self as catalog, Partition, PartitionedTable};
use crate::storage::table_locks::{SeparateLockOwner, ShortWait, MAIN_LEVEL};
use crate::storage::{self, ddl_journal, layout_epochs};
use crate::{EmbeddedDatabase, Error, LockedRow, Result, Schema, Tuple};

/// How long the upkeep before one INSERT may take.
pub const SLICE: Duration = Duration::from_millis(20);
/// How long it waits for each lock, and how long it is left alone after it failed.
pub const LOCK_WAIT: Duration = Duration::from_millis(20);
pub const PAUSE_AFTER_FAILURE: Duration = Duration::from_millis(500);
/// The most rows one transaction moves: their partitions are locked meanwhile.
pub const MOST_ROWS_MOVED_AT_ONCE: usize = 64;
/// How often `sweep_on` checks for cancel/timeout during an explicit command scan.
const CANCEL_CHECK_INTERVAL_ROWS: usize = 1024;
/// Maximum inter-batch pause on explicit settle commands (RS-2(c)).
const MAX_INTER_BATCH_PAUSE: Duration = Duration::from_millis(5);

/// Per-database in-memory upkeep and active-command registry for placement-driven
/// partitioned tables.
#[derive(Default)]
pub struct PlacementUpkeep {
    /// Whether any table needs anything: all that an INSERT into another table reads.
    any_due: AtomicBool,
    tables: Mutex<HashMap<String, Upkeep>>,
    /// Tables with an explicit placement command (`TRAIN`, `SPLIT`, `REBALANCE`) in flight (S-10).
    active_commands: Mutex<HashSet<String>>,
    /// Tables whose last explicit command was cancelled or timed out (`S-10` suppresses INSERT upkeep).
    cancelled: Mutex<HashSet<String>>,
}

/// What is known of one table's placement upkeep.
#[derive(Default)]
pub struct Upkeep {
    pub(crate) due: bool,
    /// Not before this moment.
    pub(crate) not_before: Option<Instant>,
    /// How often in a row, or almost, others had not let go of its partitions in time.
    pub(crate) failures: u32,
    /// At most this many rows are in each partition.
    pub(crate) rows: HashMap<u32, u64>,
    /// Partitions that could not be split yet, and the row count to retry at.
    pub(crate) inseparable: HashMap<u32, u64>,
    pub(crate) sweep: Option<Sweep>,
    /// Stuck partition id -> `(layout_version, reason)` for system views (RS-16).
    pub(crate) stuck: HashMap<u32, (u64, String)>,
    pub(crate) training: Option<Box<dyn Any + Send + Sync>>,
    /// What moving one row took lately.
    pub(crate) per_row: Option<Duration>,
}

impl Upkeep {
    /// True when at least one cluster in `unsettled` is not recorded stuck under `version`.
    pub(crate) fn has_workable_unsettled(&self, version: u64, unsettled: &[u32]) -> bool {
        if unsettled.is_empty() {
            return false;
        }
        let Some(sweep) = self.sweep.as_ref().filter(|s| s.version == version) else {
            return true;
        };
        unsettled.iter().any(|id| !sweep.stuck.contains_key(id))
    }
}

/// The search for misplaced rows, under one version of the placement layout.
pub struct Sweep {
    pub(crate) version: u64,
    /// The partitions it is through with.
    pub(crate) clean: Vec<u32>,
    /// Partitions that keep a row that would not move, mapped to the reason (RS-16).
    pub(crate) stuck: HashMap<u32, String>,
    /// The partition it is in, and the key of the last row it looked at.
    pub(crate) at: Option<(u32, Option<Vec<u8>>)>,
}

/// A row that is in another partition than its placement layout says.
pub struct Misplaced {
    pub(crate) row: Tuple,
    pub(crate) key: Vec<u8>,
}

/// Snapshot of a placement-partitioned table under one layout version.
pub trait PlacementSnapshot {
    fn table(&self) -> &PartitionedTable;
    fn version(&self) -> u64;
    fn unsettled(&self) -> &[u32];
    fn partition(&self, id: u32) -> Option<&Partition>;
    fn home(&self, row: &Tuple) -> Result<Option<&Partition>>;
    fn partition_id(&self, partition: &Partition) -> Option<u32>;
}

/// Strategy-specific placement backend used by [`EmbeddedDatabase::settle_placement`].
pub trait PlacementBackend {
    type Snapshot<'a>: PlacementSnapshot
    where
        Self: 'a;

    fn kind_label(&self) -> &'static str;
    fn load<'a>(&self, db: &EmbeddedDatabase, table: &'a PartitionedTable) -> Result<Option<Self::Snapshot<'a>>>;
    fn table_version(&self, table: &PartitionedTable) -> Option<u64>;
    fn report_clean(
        &self,
        db: &EmbeddedDatabase,
        parent: &str,
        version: u64,
        clean: &[u32],
        settled_at: u64,
    ) -> Result<bool>;
    fn mark_restored_unsettled(&self, db: &EmbeddedDatabase, parent: &str, ids: &[u32]) -> Result<bool>;
    fn partition_ids(&self, table: &PartitionedTable) -> Vec<u32>;
}

/// RAII guard preventing concurrent commands and background upkeep slices on one table (S-10).
pub struct ActiveCommandGuard<'a> {
    upkeep: &'a PlacementUpkeep,
    table: String,
}

impl Drop for ActiveCommandGuard<'_> {
    fn drop(&mut self) {
        self.upkeep.active_commands.lock().remove(&self.table);
    }
}

/// Cancel, termination, role-limit, and statement-timeout tracker (RS-23).
pub struct Patience {
    began: Instant,
    limit: Option<Duration>,
}

impl Patience {
    pub(crate) fn new(db: &EmbeddedDatabase) -> Self {
        Self {
            began: crate::statement_started_tls().unwrap_or_else(Instant::now),
            limit: db.effective_statement_timeout_ms().map(Duration::from_millis),
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
        if let Some(scoped) = crate::session_scoped_state_tls() {
            if scoped.is_terminated() {
                let _ = crate::session_take_cancel_request();
                return Err(Error::query_execution(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE));
            }
        }
        if crate::session_take_cancel_request() {
            return Err(Error::query_cancelled("canceling statement due to user request"));
        }
        crate::session::role_limits::check_role_statement_timeout()?;
        match self.limit {
            Some(limit) if self.began.elapsed() >= limit => Err(Error::query_timeout(
                "canceling statement due to statement timeout. The rows that have not moved follow with later INSERTs",
            )),
            _ => Ok(()),
        }
    }

    pub(crate) fn remaining(&self) -> Option<Duration> {
        self.limit.map(|l| l.saturating_sub(self.began.elapsed()))
    }
}

/// True when `error` is a transient lock retry or a statement cancel/timeout/termination
/// that must propagate out of `sweep_on` rather than marking a partition stuck (RS-23).
pub fn is_transient_or_abort(error: &Error) -> bool {
    error.is_retryable()
        || matches!(error, Error::QueryTimeout(_) | Error::QueryCancelled(_))
        || crate::session::role_limits::is_limit_exceeded_error(error)
        || matches!(
            error,
            Error::QueryExecution(msg) if msg.contains(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE)
        )
        || matches!(error, Error::Raised { sqlstate, .. } if sqlstate == "57014")
}

impl PlacementUpkeep {
    pub(crate) fn with<T>(&self, table: &str, act: impl FnOnce(&mut Upkeep) -> T) -> T {
        let mut tables = self.tables.lock();
        let out = act(tables.entry(table.to_string()).or_default());
        self.any_due
            .store(tables.values().any(|upkeep| upkeep.due), Ordering::Relaxed);
        out
    }

    pub(crate) fn has_rows(&self, table: &str) -> bool {
        self.tables.lock().get(table).is_some_and(|u| !u.rows.is_empty())
    }

    #[cfg(test)]
    pub(crate) fn contains_table(&self, table: &str) -> bool {
        self.tables.lock().contains_key(table)
    }

    pub(crate) fn is_command_active(&self, table: &str) -> bool {
        self.active_commands.lock().contains(table)
    }

    pub(crate) fn mark_cancelled(&self, table: &str) {
        self.cancelled.lock().insert(table.to_string());
    }

    pub(crate) fn clear_cancelled(&self, table: &str) {
        self.cancelled.lock().remove(table);
    }

    pub(crate) fn is_cancelled(&self, table: &str) -> bool {
        self.cancelled.lock().contains(table)
    }

    pub(crate) fn begin_command(&self, table: &str) -> Result<ActiveCommandGuard<'_>> {
        let mut active = self.active_commands.lock();
        if !active.insert(table.to_string()) {
            return Err(Error::sql_state(
                "55006",
                format!(
                    "another placement command is already running on \"{}\"",
                    table.rsplit('.').next().unwrap_or(table)
                ),
            ));
        }
        self.cancelled.lock().remove(table);
        Ok(ActiveCommandGuard {
            upkeep: self,
            table: table.to_string(),
        })
    }

    /// Last recorded stuck reason for `cluster` of `table` under `version`, if any (RS-16).
    #[allow(dead_code)]
    pub(crate) fn stuck_reason(&self, table: &str, cluster: u32, version: u64) -> Option<String> {
        let tables = self.tables.lock();
        let upkeep = tables.get(table)?;
        upkeep
            .stuck
            .get(&cluster)
            .filter(|(v, _)| *v == version)
            .map(|(_, reason)| reason.clone())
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

    pub(crate) fn forget(&self, table: &str) {
        self.with(table, |upkeep| *upkeep = Upkeep::default());
        self.tables.lock().remove(table);
    }
}

impl EmbeddedDatabase {
    /// Publish a placement metadata mutation for `parent` under `centroid_writes(parent)`
    /// mutex and `outside_statement`, waiting for replication before returning.
    pub(crate) fn publish_placement(
        &self,
        parent: &str,
        stage: impl FnOnce(&mut storage::DdlBatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let written = {
            let writes = self.storage.layout_epochs().centroid_writes(parent);
            let _one_at_a_time = writes
                .try_lock_for(self.storage.table_locks().timeout())
                .ok_or_else(|| Error::table_lock_timeout(parent, "its placement is being changed", Duration::ZERO))?;
            layout_epochs::outside_statement(|| {
                let mut ddl = storage::DdlBatch::new(&self.storage);
                if !stage(&mut ddl)? {
                    return Ok(None);
                }
                ddl.commit().map(Some)
            })?
        };
        let Some(written) = written else {
            return Ok(false);
        };
        written.wait_replicated();
        Ok(true)
    }

    /// Acquire short shared lock on `parent` and verify existence + optional incarnation (RS-4).
    /// `None` skips the incarnation check; `Some(expected)` requires `main_table_incarnation == expected`.
    #[allow(clippy::option_option)]
    pub(crate) fn verify_table_step(
        &self,
        parent: &str,
        expected_incarnation: Option<Option<u64>>,
    ) -> Result<(SeparateLockOwner, Arc<PartitionedTable>)> {
        let own = self.storage.table_locks().separate_owner();
        let locks = self.storage.table_locks().statement_scope();
        locks.lock_shared(MAIN_LEVEL, parent)?;
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Err(partition::wrong_object(format!(
                "table \"{}\" does not exist",
                parent.rsplit('.').next().unwrap_or(parent)
            )));
        };
        if let Some(expected) = expected_incarnation {
            if self.storage.catalog().main_table_incarnation(parent)? != expected {
                return Err(partition::wrong_object(format!(
                    "table \"{}\" was dropped or replaced",
                    parent.rsplit('.').next().unwrap_or(parent)
                )));
            }
        }
        Ok((own, table))
    }

    /// Route rows using `targets_for`, lock distinct target partitions shared in
    /// sorted name order, reload `table`, and repeat if `version_of` changed.
    pub(crate) fn route_and_lock(
        &self,
        table: &mut Cow<'_, PartitionedTable>,
        mut targets_for: impl FnMut(&PartitionedTable, &HashMap<&str, usize>) -> Result<Vec<usize>>,
        mut version_of: impl FnMut(&PartitionedTable) -> Option<u64>,
        mut reload: impl FnMut(&mut Cow<'_, PartitionedTable>) -> Result<()>,
    ) -> Result<Vec<usize>> {
        let locks = self.storage.table_locks().statement_scope();
        loop {
            let targets = {
                let mut positions: HashMap<&str, usize> = HashMap::with_capacity(table.partitions.len());
                for (position, partition) in table.partitions.iter().enumerate() {
                    positions.insert(&partition.name, position);
                }
                targets_for(table, &positions)?
            };
            if self.storage.is_branch_active() {
                return Ok(targets);
            }
            // By name, as whoever locks several of them exclusively does.
            let mut distinct: Vec<String> = targets
                .iter()
                .filter_map(|at| table.partitions.get(*at))
                .map(|partition| partition.name.clone())
                .collect();
            distinct.sort_unstable();
            distinct.dedup();
            for partition in &distinct {
                locks.lock_shared(MAIN_LEVEL, partition)?;
            }
            let routed_by = version_of(table);
            reload(table)?;
            if routed_by == version_of(table) {
                return Ok(targets);
            }
        }
    }

    /// `plan` is about to run in `txn` and has locked nothing yet: if it is an INSERT
    /// into a table that needs upkeep, do a slice of it. One atomic load otherwise.
    #[inline]
    pub(crate) fn placement_upkeep_before(&self, plan: &LogicalPlan, txn: Option<&storage::Transaction>) {
        if self.placement_upkeep.any_due.load(Ordering::Relaxed) {
            self.placement_upkeep_slice(plan, txn);
        }
    }

    #[cold]
    fn placement_upkeep_slice(&self, plan: &LogicalPlan, txn: Option<&storage::Transaction>) {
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
        let mut due_tables = self.placement_upkeep.due_tables();
        due_tables.retain(|due| {
            let gone = matches!(catalog::partitioned_table(&self.storage, due), Ok(None));
            if gone {
                self.placement_upkeep.forget(due);
            }
            !gone
        });
        let due = due_tables
            .into_iter()
            .find(|due| due == table_name || catalog::top_of(&self.storage, due).is_ok_and(|top| top == *table_name));
        let Some(table_name) = &due else {
            return;
        };
        if self.placement_upkeep.is_command_active(table_name)
            || self.placement_upkeep.is_cancelled(table_name)
            || own_locks.outer_holds(MAIN_LEVEL, table_name)
            || !self.placement_upkeep.take_due(table_name)
        {
            return;
        }
        let _commits_itself = ddl_journal::unbound();
        let failures = self.placement_upkeep.with(table_name, |upkeep| upkeep.failures);
        let _soon_or_not_now = ShortWait::at_most(LOCK_WAIT * (1 << failures.min(4)));
        let outcome =
            layout_epochs::outside_statement(|| self.placement_upkeep_step(table_name, Instant::now() + SLICE));
        match outcome {
            Ok(more) => self.placement_upkeep.with(table_name, |upkeep| {
                upkeep.not_before = None;
                upkeep.failures = failures.saturating_sub(1);
                upkeep.due |= more;
            }),
            Err(e) => {
                tracing::debug!(table = %table_name, error = %e, "placement upkeep put off");
                self.placement_upkeep.with(table_name, |upkeep| {
                    upkeep.not_before = Some(Instant::now() + PAUSE_AFTER_FAILURE * (1 << failures.min(3)));
                    upkeep.failures = failures.saturating_add(1);
                    upkeep.due = true;
                });
            }
        }
    }

    fn placement_upkeep_step(&self, parent: &str, until: Instant) -> Result<bool> {
        let Some(table) = ({
            let locks = self.storage.table_locks().statement_scope();
            locks.lock_shared(MAIN_LEVEL, parent)?;
            catalog::partitioned_table(&self.storage, parent)?
        }) else {
            self.placement_upkeep.forget(parent);
            return Ok(false);
        };
        match table.key.strategy {
            partition::PartitionStrategy::Vector => self.vector_upkeep_step(parent, until),
            partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder => {
                self.curve_upkeep_step(parent, until)
            }
            partition::PartitionStrategy::Community => self.community_upkeep_step(parent, until),
            _ => Ok(false),
        }
    }

    /// `tables` were emptied: forget what was found out about their rows.
    pub(crate) fn placement_rows_gone(&self, tables: &[String]) {
        if self.placement_upkeep.tables.lock().is_empty() {
            return;
        }
        for table in tables {
            self.placement_upkeep.forget(table);
            if let Ok(Some(parent)) = catalog::parent_of(&self.storage, table) {
                self.placement_upkeep.forget(&parent);
            }
        }
    }

    /// Settle a table whose rows came from a dump whose placement metadata may be
    /// newer than the rows.
    pub(crate) fn placement_settle_restored(&self, table: &str) -> Result<()> {
        let Some(pt) = catalog::partitioned_table(&self.storage, table)? else {
            return Ok(());
        };
        match pt.key.strategy {
            partition::PartitionStrategy::Vector => {
                self.settle_restored_with(&crate::partition_vector_exec::VectorPlacement, &pt)
            }
            partition::PartitionStrategy::Hilbert | partition::PartitionStrategy::Zorder => {
                self.settle_restored_with(&crate::partition_curve_exec::CurvePlacement, &pt)
            }
            partition::PartitionStrategy::Community => {
                self.settle_restored_with(&crate::partition_community_exec::CommunityPlacement, &pt)
            }
            _ => Ok(()),
        }
    }

    fn settle_restored_with<B: PlacementBackend>(&self, backend: &B, table: &PartitionedTable) -> Result<()> {
        let ids = backend.partition_ids(table);
        backend.mark_restored_unsettled(self, &table.name, &ids)?;
        let incarnation = self.storage.catalog().main_table_incarnation(&table.name)?;
        if let Err(e) = self.settle_placement(backend, &table.name, None, Some(incarnation)) {
            if is_transient_or_abort(&e) && !e.is_retryable() {
                return Err(e);
            }
            tracing::warn!(
                table = %table.name,
                error = %e,
                "the rows of a restored table were not settled in its partitions"
            );
        }
        Ok(())
    }

    /// Run an explicit placement command (`TRAIN`, `SPLIT`, `REBALANCE`) on `parent`
    /// with active-command isolation (S-10) and per-step table locking (RS-4).
    pub(crate) fn command_on<B: PlacementBackend>(
        &self,
        backend: &B,
        parent: &str,
        change: impl FnOnce(&EmbeddedDatabase, Option<u64>) -> Result<()>,
    ) -> Result<u64> {
        let _active = self.placement_upkeep.begin_command(parent)?;
        let _own = self.storage.table_locks().separate_owner();
        let incarnation = {
            let locks = self.storage.table_locks().statement_scope();
            locks.lock_shared(MAIN_LEVEL, parent)?;
            let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by {}",
                    parent.rsplit('.').next().unwrap_or(parent),
                    backend.kind_label(),
                )));
            };
            if backend.load(self, &table)?.is_none() {
                return Err(partition::wrong_object(format!(
                    "\"{}\" is not partitioned by {}",
                    parent.rsplit('.').next().unwrap_or(parent),
                    backend.kind_label(),
                )));
            }
            self.storage.catalog().main_table_incarnation(parent)?
        };
        layout_epochs::outside_statement(|| {
            let (before, _) = self.settle_placement(backend, parent, None, Some(incarnation))?;
            change(self, incarnation)?;
            let (after, _) = self.settle_placement(backend, parent, None, Some(incarnation))?;
            Ok(before.saturating_add(after))
        })
    }

    /// Move the rows of `parent`'s unsettled partitions to where they belong, until
    /// `until` if set. Returns `(moved_count, all_done)`.
    #[allow(clippy::option_option)]
    pub(crate) fn settle_placement<B: PlacementBackend>(
        &self,
        backend: &B,
        parent: &str,
        until: Option<Instant>,
        expected_incarnation: Option<Option<u64>>,
    ) -> Result<(u64, bool)> {
        let mut moved = 0_u64;
        let patience = Patience::new(self);
        let mut deferred_locked: Vec<u32> = Vec::new();
        loop {
            if until.is_none() {
                patience.check()?;
            }
            let (version, unsettled, next, target_name, deferring_now, primary_done) = {
                let _step_lock = if until.is_none() {
                    Some(self.verify_table_step(parent, expected_incarnation)?)
                } else {
                    None
                };
                let table = match &_step_lock {
                    Some((_, t)) => Arc::clone(t),
                    None => match catalog::partitioned_table(&self.storage, parent)? {
                        Some(t) => t,
                        None => return Ok((moved, true)),
                    },
                };
                let Some(snapshot) = backend.load(self, &table)? else {
                    return Ok((moved, true));
                };
                let version = snapshot.version();
                let unsettled = snapshot.unsettled().to_vec();
                let sweep = self
                    .placement_upkeep
                    .with(parent, |upkeep| upkeep.sweep.take())
                    .filter(|sweep| sweep.version == version)
                    .unwrap_or(Sweep {
                        version,
                        clean: Vec::new(),
                        stuck: HashMap::new(),
                        at: None,
                    });
                let primary = unsettled.iter().copied().find(|cluster| {
                    !sweep.clean.contains(cluster)
                        && !sweep.stuck.contains_key(cluster)
                        && !deferred_locked.contains(cluster)
                });
                let (next, deferring_now, primary_done) = match primary {
                    Some(c) => (Some(c), false, false),
                    None if until.is_none() && !deferred_locked.is_empty() => {
                        let c = deferred_locked.remove(0);
                        (unsettled.contains(&c).then_some(c), true, true)
                    }
                    None => (None, false, true),
                };
                let target_name = next.and_then(|c| snapshot.partition(c).map(|p| p.name.clone()));
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                (version, unsettled, next, target_name, deferring_now, primary_done)
            };

            let mut move_elapsed = Duration::ZERO;
            let mut batch_moved = 0_u64;
            let outcome = match next {
                Some(cluster) => {
                    let res = self.sweep_on(
                        backend,
                        parent,
                        version,
                        cluster,
                        target_name.as_deref(),
                        until,
                        expected_incarnation,
                        &patience,
                        &mut move_elapsed,
                    );
                    if let Ok(m) = res {
                        batch_moved = m;
                    }
                    res
                }
                None => Ok(0),
            };

            let mut sweep = self
                .placement_upkeep
                .with(parent, |upkeep| upkeep.sweep.take())
                .filter(|sweep| sweep.version == version)
                .unwrap_or(Sweep {
                    version,
                    clean: Vec::new(),
                    stuck: HashMap::new(),
                    at: None,
                });
            let through = next.is_none() && deferred_locked.is_empty();
            let flush_clean = outcome.is_ok() || (until.is_none() && deferring_now);
            let report = !sweep.clean.is_empty()
                && flush_clean
                && (through || primary_done || sweep.clean.len() * 8 >= unsettled.len());
            if report {
                if until.is_none() {
                    if let Err(e) = patience.check() {
                        self.placement_upkeep.with(parent, |upkeep| {
                            upkeep
                                .stuck
                                .retain(|id, (v, _)| *v == version && unsettled.contains(id));
                            for (id, reason) in &sweep.stuck {
                                upkeep.stuck.insert(*id, (version, reason.clone()));
                            }
                            upkeep.sweep = Some(sweep);
                        });
                        return Err(e);
                    }
                }
                let _step_lock = if until.is_none() {
                    Some(self.verify_table_step(parent, expected_incarnation)?)
                } else {
                    None
                };
                let settled_at = self.storage.next_timestamp();
                backend.report_clean(self, parent, version, &sweep.clean, settled_at)?;
                sweep.clean.clear();
            }
            self.placement_upkeep.with(parent, |upkeep| {
                upkeep.stuck.retain(|id, (v, _)| *v == version && unsettled.contains(id));
                for (id, reason) in &sweep.stuck {
                    upkeep.stuck.insert(*id, (version, reason.clone()));
                }
                upkeep.sweep = Some(sweep);
            });

            match outcome {
                Ok(m) => moved = moved.saturating_add(m),
                Err(e) if until.is_none() && e.is_retryable() && !deferring_now => {
                    if let Some(cluster) = next {
                        if !deferred_locked.contains(&cluster) {
                            deferred_locked.push(cluster);
                        }
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
            if until.is_none() {
                patience.check()?;
            }
            if through {
                return Ok((moved, true));
            }
            if until.is_some_and(|moment| Instant::now() >= moment) {
                return Ok((moved, false));
            }
            if until.is_none() && batch_moved > 0 && !through {
                crate::storage::partition_community::hit_failpoint_for(
                    self.storage.instance_id(),
                    "settle_batch",
                )?;
                patience.check()?;
                let mut pause = (move_elapsed / 2).min(MAX_INTER_BATCH_PAUSE);
                if let Some(rem) = patience.remaining() {
                    pause = pause.min(rem);
                }
                if !pause.is_zero() {
                    crate::runtime_offload::off_worker(|| std::thread::sleep(pause));
                    patience.check()?;
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::option_option)]
    fn sweep_on<B: PlacementBackend>(
        &self,
        backend: &B,
        parent: &str,
        version: u64,
        cluster: u32,
        partition_name: Option<&str>,
        until: Option<Instant>,
        expected_incarnation: Option<Option<u64>>,
        patience: &Patience,
        move_elapsed: &mut Duration,
    ) -> Result<u64> {
        let Some(partition_name) = partition_name else {
            self.placement_upkeep.with(parent, |upkeep| {
                if let Some(sweep) = upkeep.sweep.as_mut().filter(|s| s.version == version) {
                    sweep.clean.push(cluster);
                }
            });
            return Ok(0);
        };
        let needs_fence = self.placement_upkeep.with(parent, |upkeep| {
            upkeep
                .sweep
                .as_ref()
                .filter(|s| s.version == version)
                .is_none_or(|s| s.at.as_ref().is_none_or(|(at, _)| *at != cluster))
        });
        if needs_fence {
            // Every writer that routed by older layout is done once this is granted.
            // Parent shared lock is NOT held across this exclusive partition fence (RS-4).
            drop(self.storage.lock_tables_exclusive(
                MAIN_LEVEL,
                &[partition_name],
                "starting to settle a partition",
            )?);
            self.placement_upkeep.with(parent, |upkeep| {
                if let Some(sweep) = upkeep.sweep.as_mut().filter(|s| s.version == version) {
                    sweep.at = Some((cluster, None));
                }
            });
        }
        let until = until.map(|moment| moment.max(Instant::now() + SLICE / 4));
        let mut sweep = self
            .placement_upkeep
            .with(parent, |upkeep| upkeep.sweep.take())
            .filter(|s| s.version == version)
            .unwrap_or(Sweep {
                version,
                clean: Vec::new(),
                stuck: HashMap::new(),
                at: Some((cluster, None)),
            });
        let after = sweep.at.take().and_then(|(_, key)| key);
        let per_row = self
            .placement_upkeep
            .with(parent, |upkeep| upkeep.per_row)
            .filter(|_| until.is_some());
        let most = per_row.map_or(MOST_ROWS_MOVED_AT_ONCE, |per_row| {
            let fit = SLICE.as_nanos() / per_row.as_nanos().max(1);
            usize::try_from(fit).unwrap_or(1).clamp(1, MOST_ROWS_MOVED_AT_ONCE)
        });

        let (partition, schema, epoch, last, found, stopped) = {
            let _scan_lock = if until.is_none() {
                Some(self.verify_table_step(parent, expected_incarnation)?)
            } else {
                None
            };
            let table = match &_scan_lock {
                Some((_, t)) => Arc::clone(t),
                None => match catalog::partitioned_table(&self.storage, parent)? {
                    Some(t) => t,
                    None => {
                        self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                        return Ok(0);
                    }
                },
            };
            let Some(snapshot) = backend.load(self, &table)? else {
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                return Ok(0);
            };
            if snapshot.version() != version {
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                return Ok(0);
            }
            let Some(partition) = snapshot.partition(cluster).cloned() else {
                sweep.clean.push(cluster);
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                return Ok(0);
            };
            let epoch = self.storage.row_locks().table_epoch(&partition.name);
            let schema = self.storage.catalog().get_table_schema(&partition.name)?;
            let mut last = after.clone();
            let mut found: Vec<Misplaced> = Vec::new();
            let mut stopped = false;
            let mut scanned = 0usize;
            let scan_res = self.storage.visit_rows(
                &partition.name,
                &schema,
                after.as_deref(),
                after.is_some(),
                &mut |key, row| {
                    scanned = scanned.wrapping_add(1);
                    if until.is_none() && (scanned & (CANCEL_CHECK_INTERVAL_ROWS - 1)) == 0 {
                        patience.check()?;
                    }
                    last = Some(key.to_vec());
                    if snapshot.home(&row)?.is_some_and(|home| home.name != partition.name) {
                        found.push(Misplaced {
                            row,
                            key: key.to_vec(),
                        });
                    }
                    stopped = found.len() >= most || until.is_some_and(|moment| Instant::now() >= moment);
                    Ok(!stopped)
                },
            );
            if let Err(e) = scan_res {
                sweep.at = Some((cluster, after));
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                return Err(e);
            }
            (partition, schema, epoch, last, found, stopped)
        };
        // `_scan_lock` dropped before exclusive partition locks in `move_rows` (RS-4).

        let started = Instant::now();
        let mut moved = 0_u64;
        if !found.is_empty() {
            let count = found.len();
            let mut stuck_reason: Option<String> = None;
            match self.move_rows(backend, parent, version, &partition, &schema, epoch, &found, patience, until) {
                Ok(done) => moved = done,
                Err(e) if is_transient_or_abort(&e) => {
                    sweep.at = Some((cluster, after));
                    self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                    return Err(e);
                }
                Err(_) => {
                    for one in found.chunks(1) {
                        match self.move_rows(
                            backend,
                            parent,
                            version,
                            &partition,
                            &schema,
                            epoch,
                            one,
                            patience,
                            until,
                        ) {
                            Ok(done) => moved = moved.saturating_add(done),
                            Err(e) if is_transient_or_abort(&e) => {
                                sweep.at = Some((cluster, after));
                                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                                return Err(e);
                            }
                            Err(e) => {
                                let reason = e.to_string();
                                tracing::warn!(
                                    table = %parent,
                                    partition = %partition.name,
                                    row = %String::from_utf8_lossy(
                                        &one.first().map(|m| m.key.clone()).unwrap_or_default()
                                    ),
                                    error = %reason,
                                    "a row cannot be moved to its home partition; queries keep reading this partition"
                                );
                                stuck_reason.get_or_insert(reason);
                            }
                        }
                    }
                }
            }
            *move_elapsed = started.elapsed();
            if let Some(reason) = stuck_reason {
                sweep.stuck.insert(cluster, reason);
                self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
                return Ok(moved);
            }
            let took = *move_elapsed / u32::try_from(count).unwrap_or(u32::MAX);
            self.placement_upkeep
                .with(parent, |upkeep| upkeep.per_row = Some(took));
        }
        if stopped {
            sweep.at = Some((cluster, last));
        } else {
            sweep.clean.push(cluster);
        }
        self.placement_upkeep.with(parent, |upkeep| upkeep.sweep = Some(sweep));
        Ok(moved)
    }

    #[allow(clippy::too_many_arguments)]
    fn move_rows<B: PlacementBackend>(
        &self,
        backend: &B,
        parent: &str,
        version: u64,
        from: &Partition,
        schema: &Schema,
        epoch: u64,
        rows: &[Misplaced],
        patience: &Patience,
        until: Option<Instant>,
    ) -> Result<u64> {
        let check_patience = until.is_none().then_some(patience);
        if ShortWait::in_force() {
            return self.move_now(backend, parent, version, from, schema, epoch, rows, check_patience);
        }
        let give_up = Instant::now() + self.storage.table_locks().timeout();
        let mut pause = Duration::from_millis(5);
        loop {
            if until.is_none() {
                patience.check()?;
            }
            let outcome = {
                let _not_long = ShortWait::at_most(LOCK_WAIT * 5);
                self.move_now(backend, parent, version, from, schema, epoch, rows, check_patience)
            };
            match outcome {
                Err(e) if e.is_retryable() && Instant::now() < give_up => {
                    if until.is_none() {
                        patience.check()?;
                    }
                    let wait = match until.is_none().then(|| patience.remaining()).flatten() {
                        Some(rem) => pause.min(rem),
                        None => pause,
                    };
                    if !wait.is_zero() {
                        crate::runtime_offload::off_worker(|| std::thread::sleep(wait));
                    }
                    pause = (pause * 2).min(LOCK_WAIT * 5);
                }
                outcome => return outcome,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn move_now<B: PlacementBackend>(
        &self,
        backend: &B,
        parent: &str,
        expected_version: u64,
        from: &Partition,
        schema: &Schema,
        epoch: u64,
        rows: &[Misplaced],
        patience: Option<&Patience>,
    ) -> Result<u64> {
        let Some(table) = catalog::partitioned_table(&self.storage, parent)? else {
            return Ok(0);
        };
        let Some(snapshot) = backend.load(self, &table)? else {
            return Ok(0);
        };
        if snapshot.version() != expected_version {
            return Ok(0);
        }
        let mut targets: HashMap<String, Schema> = HashMap::new();
        for misplaced in rows {
            if let Some(home) = snapshot.home(&misplaced.row)? {
                if !targets.contains_key(&home.name) {
                    targets.insert(home.name.clone(), self.storage.catalog().get_table_schema(&home.name)?);
                }
            }
        }
        let root = catalog::top_of(&self.storage, parent)?;
        let mut names: Vec<&str> = targets.keys().map(String::as_str).collect();
        names.push(&from.name);
        crate::storage::partition_community::hit_failpoint_for(
            self.storage.instance_id(),
            "move_before_lock",
        )?;
        if let Some(patience) = patience {
            patience.check()?;
        }
        let _locked = self
            .storage
            .lock_tables_exclusive(MAIN_LEVEL, &names, "moving rows to their partition")?;
        // With another layout version or dropped partitions, rows may belong elsewhere: a new search finds them.
        let Some(now) = catalog::partitioned_table(&self.storage, parent)? else {
            return Ok(0);
        };
        if backend.table_version(&now) != Some(expected_version)
            || now.partition(&from.name).is_none()
            || targets.keys().any(|t| now.partition(t).is_none())
        {
            return Ok(0);
        }
        let shared_keys = self.partition_shared_keys(snapshot.table())?;
        // RS-2(a): hold `rows_moving(&root)` only around `relocate_row` + commit, never when `ready.is_empty()`.
        let mut readers_told: Option<layout_epochs::RowsMoving> = None;
        let mut counts: HashMap<u32, u64> = HashMap::new();
        let moved = self.in_own_transaction(true, |txn| {
            let mut ready: Vec<(Tuple, String, &Schema, Option<u32>)> = Vec::with_capacity(rows.len());
            for misplaced in rows {
                let row = match self.lock_row_for_change(txn, &from.name, schema, misplaced.row.clone(), epoch)? {
                    LockedRow::Same(row) | LockedRow::Moved(row) => row,
                    LockedRow::Gone => continue,
                };
                let Some(home) = snapshot.home(&row)?.filter(|home| home.name != from.name) else {
                    continue;
                };
                let Some(target) = targets.get(&home.name) else {
                    continue;
                };
                shared_keys.hold(txn, schema, &row)?;
                ready.push((row, home.name.clone(), target, snapshot.partition_id(home)));
            }
            if ready.is_empty() {
                return Ok(0);
            }
            readers_told = Some(self.storage.layout_epochs().rows_moving(&root));
            let mut moved = 0_u64;
            for (row, home_name, target, home_id) in ready {
                self.relocate_row(txn, None, (&from.name, schema), (&home_name, target), &row)?;
                if let Some(id) = home_id {
                    *counts.entry(id).or_default() += 1;
                }
                moved = moved.saturating_add(1);
            }
            Ok(moved)
        })?;
        drop(readers_told);
        let from_id = snapshot.partition_id(from);
        self.placement_upkeep.with(parent, |upkeep| {
            if let Some(id) = from_id {
                if let Some(rows) = upkeep.rows.get_mut(&id) {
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
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::session::role_limits;
    use crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE;

    #[test]
    fn is_transient_or_abort_classifies_aborts_and_row_errors() {
        assert!(is_transient_or_abort(&Error::query_timeout("timeout")));
        assert!(is_transient_or_abort(&Error::query_cancelled("cancelled")));
        assert!(is_transient_or_abort(&Error::query_execution(ADMIN_SHUTDOWN_MESSAGE)));
        assert!(is_transient_or_abort(&role_limits::limit_exceeded_error(
            "statement_timeout (10ms) exceeded"
        )));
        assert!(is_transient_or_abort(&Error::sql_state("57014", "query_canceled")));
        assert!(is_transient_or_abort(&Error::table_lock_timeout(
            "t",
            "busy",
            Duration::from_millis(10)
        )));

        assert!(!is_transient_or_abort(&Error::constraint_violation("duplicate key")));
        assert!(!is_transient_or_abort(&Error::query_execution("row check failed")));
    }

    #[test]
    fn placement_upkeep_stuck_reason_and_active_command_guard() {
        let upkeep = PlacementUpkeep::default();
        assert!(upkeep.with("t", |u| u.has_workable_unsettled(1, &[0, 1])));
        upkeep.with("t", |u| {
            let mut stuck = HashMap::new();
            stuck.insert(0, "23505 duplicate key".to_string());
            u.sweep = Some(Sweep {
                version: 1,
                clean: Vec::new(),
                stuck,
                at: None,
            });
            u.stuck.insert(0, (1, "23505 duplicate key".to_string()));
        });
        // Cluster 1 is still workable, so has_workable_unsettled is true.
        assert!(upkeep.with("t", |u| u.has_workable_unsettled(1, &[0, 1])));
        // When only stuck cluster 0 remains, INSERTs must not thrash due.
        assert!(!upkeep.with("t", |u| u.has_workable_unsettled(1, &[0])));
        // New version makes cluster 0 workable again.
        assert!(upkeep.with("t", |u| u.has_workable_unsettled(2, &[0])));
        assert_eq!(
            upkeep.stuck_reason("t", 0, 1).as_deref(),
            Some("23505 duplicate key")
        );
        assert_eq!(upkeep.stuck_reason("t", 0, 2), None);

        let guard = upkeep.begin_command("t").unwrap();
        assert!(upkeep.is_command_active("t"));
        assert!(upkeep.begin_command("t").is_err());
        drop(guard);
        assert!(!upkeep.is_command_active("t"));
        assert!(upkeep.begin_command("t").is_ok());
    }

    #[test]
    fn patience_check_detects_timeout_and_role_limit() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let expired = Patience {
            began: Instant::now().checked_sub(Duration::from_secs(5)).unwrap(),
            limit: Some(Duration::from_millis(1)),
        };
        let err = expired.check().unwrap_err();
        assert!(matches!(err, Error::QueryTimeout(_)), "{err:?}");

        let ok = Patience::new(&db);
        assert!(ok.check().is_ok());
    }

    #[test]
    fn move_before_lock_checks_patience_and_leaves_unsettled_on_timeout() {
        struct Reset(u64);
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::storage::partition_community::set_test_failpoint_for(self.0, None);
            }
        }

        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute(
            "CREATE TABLE settle_timeout_curve (id INT PRIMARY KEY, a INT, b INT) \
             PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 4)",
        )
        .unwrap();
        let init_rows: Vec<String> = (0..40_i32).map(|i| format!("({i}, {}, {})", i % 5, i * 10)).collect();
        db.execute(&format!("INSERT INTO settle_timeout_curve VALUES {}", init_rows.join(", ")))
            .unwrap();
        db.execute("ALTER TABLE settle_timeout_curve REBALANCE PARTITIONS")
            .unwrap();
        let shift_rows: Vec<String> = (40..80_i32)
            .map(|i| format!("({i}, {}, {})", 1000 + i, 5000 - i))
            .collect();
        db.execute(&format!("INSERT INTO settle_timeout_curve VALUES {}", shift_rows.join(", ")))
            .unwrap();

        let _reset = Reset(db.instance_id());
        let sid = db
            .create_session("cancel_rebalance", crate::session::IsolationLevel::ReadCommitted)
            .unwrap();
        let pid = db.session_backend_pid(sid).unwrap();
        let engine_id = db.instance_id();
        let hit = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hit_c = Arc::clone(&hit);
        crate::storage::partition_community::set_test_failpoint_for(
            engine_id,
            Some(Arc::new(move |stage| {
                if stage == "move_before_lock" {
                    hit_c.store(true, Ordering::Release);
                    crate::session::scoped::live_backend(engine_id, pid)
                        .unwrap()
                        .request_cancel_now();
                }
                Ok(())
            })),
        );
        let err = db
            .execute_for_session(sid, "ALTER TABLE settle_timeout_curve REBALANCE PARTITIONS")
            .unwrap_err();
        drop(_reset);
        db.destroy_session(sid).unwrap();

        assert!(hit.load(Ordering::Acquire), "move_before_lock failpoint not hit");
        assert!(matches!(err, Error::QueryCancelled(_)), "expected QueryCancelled, got {err:?}");

        let unsettled_rows = db
            .query(
                "SELECT count(*) FROM hdb_curve_partitions \
                 WHERE parent_table LIKE '%settle_timeout_curve' AND settled = false",
                &[],
            )
            .unwrap();
        let unsettled: i64 = unsettled_rows
            .first()
            .and_then(|row| row.values.first())
            .unwrap()
            .to_string()
            .parse()
            .unwrap();
        assert!(unsettled > 0, "expected unsettled partitions after timeout");

        db.execute("ALTER TABLE settle_timeout_curve REBALANCE PARTITIONS")
            .unwrap();
        let settled_rows = db
            .query(
                "SELECT count(*) FROM hdb_curve_partitions \
                 WHERE parent_table LIKE '%settle_timeout_curve' AND settled = false",
                &[],
            )
            .unwrap();
        assert_eq!(
            settled_rows.first().and_then(|row| row.values.first()).unwrap().to_string(),
            "0"
        );
    }
}
