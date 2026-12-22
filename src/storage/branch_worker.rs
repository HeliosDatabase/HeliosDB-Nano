//! Demand-spawned background worker for branch detachment (`HARD`), adaptive table
//! hydration (`ADAPTIVE`), and periodic high-water mark (`HWM`) storage sweeps.

use super::branch::{
    BranchId, BranchMetadata, BranchState, BranchStorageMode, BRANCH_DETACH_RATE_LIMIT_MB_SEC, BRANCH_DETACH_STATE,
    BRANCH_DETACH_TABLES, BRANCH_DETACH_WAIT, BRANCH_DRAIN_TIMEOUT, BRANCH_EXPIRES_AT_UNIX_MS,
    BRANCH_HYDRATE_THRESHOLD_ROWS, BRANCH_LABEL, BRANCH_MVCC_FORK_TS, BRANCH_STORAGE_MODE,
};
use super::branch_catalog::{BranchTableRecord, BranchTableState};
use super::branch_freeze::MAIN_LEVEL;
use super::branch_view::{self, BranchView};
use super::{Catalog, StorageEngine};
use crate::sql::logical_plan::BranchOption;
use crate::{Error, Result};
use parking_lot::{Condvar, Mutex};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

#[derive(Default)]
struct BranchBgQueue {
    shutdown: bool,
    hwm_interval_secs: u64,
    pending_detaches: VecDeque<(BranchId, Option<Vec<String>>)>,
    queued_detaches: HashMap<BranchId, Option<Vec<String>>>,
    pending_hydrates: VecDeque<(BranchId, String)>,
    queued_hydrates: HashSet<(BranchId, String)>,
}

/// Lifecycle controller for the optional background branch worker thread.
///
/// Spawns zero threads when a database has no user child branches; starts on
/// demand when the first child branch is created or altered, or when an existing
/// multi-branch store opens with pending detach/telemetry work.
pub(super) struct BranchBgCoordinator {
    state: Arc<(Mutex<BranchBgQueue>, Condvar)>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl BranchBgCoordinator {
    pub(super) fn new(hwm_interval_secs: u64) -> Self {
        let queue = BranchBgQueue {
            hwm_interval_secs,
            ..Default::default()
        };
        Self {
            state: Arc::new((Mutex::new(queue), Condvar::new())),
            handle: Mutex::new(None),
        }
    }

    pub(super) fn is_shutting_down(&self) -> bool {
        self.state.0.lock().shutdown
    }

    pub(super) fn ensure_started(&self, engine: &Weak<StorageEngine>, hwm_interval_secs: u64) {
        let mut handle_guard = self.handle.lock();
        {
            let mut queue = self.state.0.lock();
            if queue.shutdown {
                return;
            }
            queue.hwm_interval_secs = hwm_interval_secs;
        }
        if handle_guard.is_some() {
            return;
        }
        let state = Arc::clone(&self.state);
        let weak = engine.clone();
        if let Ok(joined) = std::thread::Builder::new()
            .name("helios-branch-bg".to_string())
            .spawn(move || run_branch_bg_loop(state, weak))
        {
            *handle_guard = Some(joined);
        }
    }

    pub(super) fn enqueue_detach(
        &self,
        engine: &Weak<StorageEngine>,
        hwm_interval_secs: u64,
        branch_id: BranchId,
        tables: Option<Vec<String>>,
    ) {
        {
            let mut queue = self.state.0.lock();
            if queue.shutdown {
                return;
            }
            match queue.queued_detaches.get_mut(&branch_id) {
                Some(existing) => {
                    match tables {
                        None => *existing = None,
                        Some(add) => {
                            if let Some(prev) = existing.as_mut() {
                                for tbl in add {
                                    if !prev.iter().any(|p| p == &tbl) {
                                        prev.push(tbl);
                                    }
                                }
                            }
                        }
                    }
                    let updated_snapshot = existing.clone();
                    for (id, entry_tables) in &mut queue.pending_detaches {
                        if *id == branch_id {
                            *entry_tables = updated_snapshot.clone();
                        }
                    }
                }
                None => {
                    queue.queued_detaches.insert(branch_id, tables.clone());
                    queue.pending_detaches.push_back((branch_id, tables));
                }
            }
            self.state.1.notify_all();
        }
        self.ensure_started(engine, hwm_interval_secs);
    }

    pub(super) fn enqueue_hydrate(
        &self,
        engine: &Weak<StorageEngine>,
        hwm_interval_secs: u64,
        branch_id: BranchId,
        table: String,
    ) {
        {
            let mut queue = self.state.0.lock();
            if queue.shutdown {
                return;
            }
            let key = (branch_id, table.clone());
            if queue.queued_hydrates.insert(key) {
                queue.pending_hydrates.push_back((branch_id, table));
                self.state.1.notify_all();
            }
        }
        self.ensure_started(engine, hwm_interval_secs);
    }

    pub(super) fn stop(&self) {
        {
            let mut queue = self.state.0.lock();
            queue.shutdown = true;
            self.state.1.notify_all();
        }
        if let Some(handle) = self.handle.lock().take() {
            let _ = handle.join();
        }
    }
}

impl Drop for BranchBgCoordinator {
    fn drop(&mut self) {
        self.stop();
    }
}

enum NextBgJob {
    Detach(BranchId, Option<Vec<String>>),
    Hydrate(BranchId, String),
    HwmSweep,
    Shutdown,
}

fn run_branch_bg_loop(state: Arc<(Mutex<BranchBgQueue>, Condvar)>, weak_engine: Weak<StorageEngine>) {
    let (lock, cvar) = &*state;
    let mut last_hwm_sweep = Instant::now();

    loop {
        let next = {
            let mut queue = lock.lock();
            loop {
                if queue.shutdown {
                    break NextBgJob::Shutdown;
                }
                if let Some((branch_id, _)) = queue.pending_detaches.pop_front() {
                    let latest = queue.queued_detaches.get(&branch_id).cloned().flatten();
                    break NextBgJob::Detach(branch_id, latest);
                }
                if let Some((branch_id, table)) = queue.pending_hydrates.pop_front() {
                    break NextBgJob::Hydrate(branch_id, table);
                }
                let interval = queue.hwm_interval_secs;
                if interval == 0 {
                    cvar.wait(&mut queue);
                } else {
                    let period = Duration::from_secs(interval);
                    let elapsed = last_hwm_sweep.elapsed();
                    if elapsed >= period {
                        last_hwm_sweep = Instant::now();
                        break NextBgJob::HwmSweep;
                    }
                    let wait_for = period.saturating_sub(elapsed);
                    let res = cvar.wait_for(&mut queue, wait_for);
                    if res.timed_out()
                        && !queue.shutdown
                        && queue.pending_detaches.is_empty()
                        && queue.pending_hydrates.is_empty()
                    {
                        last_hwm_sweep = Instant::now();
                        break NextBgJob::HwmSweep;
                    }
                }
            }
        };

        let job = next;
        if matches!(job, NextBgJob::Shutdown) {
            break;
        }
        let Some(engine) = weak_engine.upgrade() else {
            break;
        };
        if !engine.engine_may_write() || !engine.write_gate().is_open() {
            continue;
        }

        match job {
            NextBgJob::Shutdown => break,
            NextBgJob::Detach(branch_id, tables) => {
                let done = match engine.detach_branch_step(branch_id, tables.clone(), false, None) {
                    Ok(completed) => completed,
                    Err(e) => {
                        tracing::warn!("background branch detach failed for branch_id={}: {}", branch_id, e);
                        true
                    }
                };
                if done {
                    let mut queue = lock.lock();
                    queue.queued_detaches.remove(&branch_id);
                } else {
                    {
                        let mut queue = lock.lock();
                        if !queue.shutdown {
                            let _ = cvar.wait_for(&mut queue, Duration::from_millis(25));
                        }
                    }
                    let mut queue = lock.lock();
                    if !queue.shutdown {
                        queue.pending_detaches.push_back((branch_id, tables));
                    }
                }
            }
            NextBgJob::Hydrate(branch_id, table) => {
                let done = match engine.hydrate_single_branch_table(branch_id, &table, false, None) {
                    Ok(completed) => completed,
                    Err(e) => {
                        tracing::debug!(
                            "background adaptive hydration skipped branch_id={} table={}: {}",
                            branch_id,
                            table,
                            e
                        );
                        true
                    }
                };
                if done {
                    let mut queue = lock.lock();
                    queue.queued_hydrates.remove(&(branch_id, table));
                } else {
                    {
                        let mut queue = lock.lock();
                        if !queue.shutdown {
                            let _ = cvar.wait_for(&mut queue, Duration::from_millis(25));
                        }
                    }
                    let mut queue = lock.lock();
                    if !queue.shutdown {
                        queue.pending_hydrates.push_back((branch_id, table));
                    }
                }
            }
            NextBgJob::HwmSweep => {
                if let Some(mgr) = engine.branch_manager() {
                    if let Err(e) = mgr.refresh_stale_branch_hwms() {
                        tracing::debug!("background branch HWM sweep error: {}", e);
                    }
                }
            }
        }
    }
}

impl StorageEngine {
    /// Ensure the lazy background branch worker is running once active child branches exist.
    pub(crate) fn ensure_branch_bg_worker(&self) {
        if !self.engine_may_write() || !self.write_gate().is_open() {
            return;
        }
        let Some(weak) = self.weak_self() else {
            return;
        };
        self.branch_bg.ensure_started(&weak, self.branch_hwm_interval_secs());
    }

    /// Resume queued/in-progress background detaches and start periodic HWM sweeps on open
    /// when user child branches exist.
    pub(crate) fn maybe_resume_pending_branch_work(&self) {
        if !self.engine_may_write() || !self.write_gate().is_open() {
            return;
        }
        let Some(mgr) = self.branch_manager() else {
            return;
        };
        if !mgr.has_user_branches_registered() {
            return;
        }
        self.ensure_branch_bg_worker();
        let Ok(branches) = mgr.list_branches() else {
            return;
        };
        for meta in branches {
            if meta.branch_id == MAIN_LEVEL {
                continue;
            }
            if matches!(meta.detach_state(), Some("queued") | Some("detaching")) {
                if let Some(weak) = self.weak_self() {
                    self.branch_bg.enqueue_detach(
                        &weak,
                        self.branch_hwm_interval_secs(),
                        meta.branch_id,
                        meta.detach_tables_filter(),
                    );
                }
            }
        }
    }

    /// Stop background branch worker cleanly on shutdown.
    pub(crate) fn stop_branch_bg_worker(&self) {
        self.branch_bg.stop();
    }

    /// Ad-hoc live storage + persisted HWM telemetry for `meta`.
    pub fn branch_telemetry(&self, meta: &BranchMetadata) -> Result<super::branch::BranchStorageTelemetry> {
        let mgr = self
            .branch_manager()
            .ok_or_else(|| Error::storage("BranchManager not initialized"))?;
        mgr.telemetry_for_branch(meta)
    }

    /// Enqueue background detach of `branch_id` if weak self is installed.
    pub(crate) fn enqueue_branch_detach(&self, branch_id: BranchId, tables: Option<Vec<String>>) {
        let Some(weak) = self.weak_self() else {
            return;
        };
        self.branch_bg
            .enqueue_detach(&weak, self.branch_hwm_interval_secs(), branch_id, tables);
    }

    /// Trigger per-table background hydration for `ADAPTIVE` branches when a scan crosses threshold.
    pub(crate) fn maybe_enqueue_adaptive_hydration(&self, branch_id: BranchId, table: &str, changed_rows: usize) {
        if branch_id == MAIN_LEVEL || !self.engine_may_write() || !self.write_gate().is_open() {
            return;
        }
        if self.branch_bg.is_shutting_down() {
            return;
        }
        let Some(mgr) = self.branch_manager() else {
            return;
        };
        let Ok(meta) = mgr.get_branch_by_id(branch_id) else {
            return;
        };
        if meta.state != BranchState::Active
            || meta.storage_mode() != BranchStorageMode::Adaptive
            || meta.mvcc_fork_ts().is_none()
        {
            return;
        }
        let threshold = meta
            .hydrate_threshold_rows()
            .unwrap_or_else(|| self.branch_hydrate_threshold_rows());
        if changed_rows < threshold {
            return;
        }
        if let Ok(Some(record)) = self.branch_table_record(branch_id, table) {
            if record.isolated || matches!(record.state, BranchTableState::Dropped) {
                return;
            }
        }
        let Some(weak) = self.weak_self() else {
            return;
        };
        self.branch_bg
            .enqueue_hydrate(&weak, self.branch_hwm_interval_secs(), branch_id, table.to_string());
    }

    /// Perform synchronous full or filtered detach on `branch_id`.
    pub(crate) fn detach_branch_now(
        &self,
        branch_id: BranchId,
        tables_override: Option<Vec<String>>,
        rate_limit_mb_sec: Option<u64>,
    ) -> Result<()> {
        let _done = self.detach_branch_step(branch_id, tables_override, true, rate_limit_mb_sec)?;
        Ok(())
    }

    /// Isolate `table` on `branch_id` into an independent frozen overlay (`isolated = true`).
    /// Returns `Ok(false)` when non-blocking background execution should retry because writers hold the table.
    pub(crate) fn hydrate_single_branch_table(
        &self,
        branch_id: BranchId,
        table: &str,
        wait_on_busy: bool,
        rate_limit_mb_sec: Option<u64>,
    ) -> Result<bool> {
        if branch_id == MAIN_LEVEL || !self.engine_may_write() || !self.write_gate().is_open() {
            return Ok(true);
        }
        let Some(mgr) = self.branch_manager() else {
            return Ok(true);
        };
        let Ok(meta) = mgr.get_branch_by_id(branch_id) else {
            return Ok(true);
        };
        if meta.state != BranchState::Active {
            return Ok(true);
        }
        if meta.is_ephemeral_horizon_expired() || meta.is_expired_at(chrono::Utc::now().timestamp_millis()) {
            return Ok(true);
        }
        if let Some(existing) = self.branch_table_record(branch_id, table)? {
            if existing.isolated || matches!(existing.state, BranchTableState::Dropped) {
                return Ok(true);
            }
        }
        if !wait_on_busy && self.branch_bg.is_shutting_down() {
            return Ok(true);
        }

        let _alone = self
            .branch_drains()
            .exclusive(branch_id, &meta.name, BRANCH_DRAIN_TIMEOUT)?;
        if branch_view::pending_writers(self.instance_id(), branch_id, table) > 0 {
            if wait_on_busy {
                return Err(Error::branch_table_busy(table, &meta.name));
            }
            return Ok(false);
        }
        let _table_lock = self.lock_tables_exclusive(branch_id, &[table], "branch table isolation")?;
        if let Some(existing) = self.branch_table_record(branch_id, table)? {
            if existing.isolated || matches!(existing.state, BranchTableState::Dropped) {
                return Ok(true);
            }
        }

        let chain = self.get_branch_chain(branch_id)?;
        let parent_chain = chain.get(..chain.len().saturating_sub(1)).unwrap_or(&[]);
        let parent_def = self.chain_table_definition(parent_chain, table)?;
        let record = match &parent_def {
            Some((definition, fp)) => BranchTableRecord {
                state: BranchTableState::Defined(definition.clone()),
                isolated: true,
                frozen: true,
                parent_fingerprint: Some(*fp),
                parent_incarnation: Some(definition.incarnation),
                created: false,
                added_columns: Vec::new(),
            },
            None => BranchTableRecord {
                state: BranchTableState::Dropped,
                isolated: true,
                frozen: true,
                parent_fingerprint: None,
                parent_incarnation: None,
                created: false,
                added_columns: Vec::new(),
            },
        };

        let _side = super::ddl_batch::allow_side_write("isolating branch table copy");
        let view = BranchView::for_chain(self, &meta.name, chain)?;
        if let Some((definition, _)) = parent_def {
            let rate_bytes_per_sec = rate_limit_mb_sec
                .or_else(|| meta.detach_rate_limit_mb_sec())
                .map(|mb| mb.saturating_mul(1024 * 1024))
                .unwrap_or_else(|| self.branch_detach_rate_limit_bytes_per_sec());
            view.materialize_with_rate_limit(
                table,
                &definition.schema,
                &record,
                &|| Ok(Vec::new()),
                rate_bytes_per_sec,
            )?;
        } else {
            self.put_branch_table_record(branch_id, table, &record, Default::default(), false)?;
        }
        mgr.bump_branch_write_gen(branch_id);
        let _ = mgr.refresh_branch_hwm(branch_id);
        Ok(true)
    }

    pub(crate) fn detach_branch_step(
        &self,
        branch_id: BranchId,
        tables_override: Option<Vec<String>>,
        wait_on_busy: bool,
        rate_limit_mb_sec: Option<u64>,
    ) -> Result<bool> {
        if branch_id == MAIN_LEVEL || !self.engine_may_write() || !self.write_gate().is_open() {
            return Ok(true);
        }
        let Some(mgr) = self.branch_manager() else {
            return Ok(true);
        };
        let Ok(meta) = mgr.get_branch_by_id(branch_id) else {
            return Ok(true);
        };
        if meta.state != BranchState::Active {
            return Ok(true);
        }
        let filter = tables_override.or_else(|| meta.detach_tables_filter());

        mgr.update_branch_metadata_entries(branch_id, &[(BRANCH_DETACH_STATE, Some("detaching".to_string()))])?;

        let fork_tables: Vec<String> = match self.branch_fork_record(branch_id)? {
            Some(fork) => fork
                .keys()
                .filter(|t| !crate::sql::temp_tables::is_temp_key(t))
                .cloned()
                .collect(),
            None => Catalog::new(self)
                .list_main_tables()?
                .into_iter()
                .filter(|t| !crate::sql::temp_tables::is_temp_key(t))
                .collect(),
        };

        let mut target_tables: Vec<String> = match &filter {
            Some(selected) => {
                let mut list = selected.clone();
                list.sort();
                list.dedup();
                list
            }
            None => fork_tables.clone(),
        };
        target_tables.sort();
        target_tables.dedup();

        for table in &target_tables {
            if !wait_on_busy && self.branch_bg.is_shutting_down() {
                return Ok(true);
            }
            let completed = self.hydrate_single_branch_table(branch_id, table, wait_on_busy, rate_limit_mb_sec)?;
            if !completed {
                return Ok(false);
            }
        }

        let mut all_isolated = true;
        for table in &fork_tables {
            let isolated = self
                .branch_table_record(branch_id, table)?
                .is_some_and(|r| r.isolated || matches!(r.state, BranchTableState::Dropped));
            if !isolated {
                all_isolated = false;
                break;
            }
        }

        if all_isolated && filter.is_none() {
            mgr.update_branch_metadata_entries(
                branch_id,
                &[
                    (BRANCH_DETACH_STATE, Some("detached".to_string())),
                    (BRANCH_MVCC_FORK_TS, None),
                ],
            )?;
            if let Some(freeze) = self.branch_freeze() {
                freeze.mark_detached_no_freeze(branch_id);
            }
        } else {
            mgr.update_branch_metadata_entries(branch_id, &[(BRANCH_DETACH_STATE, Some("partial".to_string()))])?;
        }
        mgr.bump_branch_write_gen(branch_id);
        let _ = mgr.refresh_branch_hwm(branch_id);
        Ok(true)
    }

    /// Execute `ALTER [DATABASE] BRANCH <name> DETACH [TABLE t1, ...] [WAIT]`.
    pub fn alter_branch_detach(&self, name: &str, tables: Option<Vec<String>>, wait: bool) -> Result<()> {
        if name.eq_ignore_ascii_case("main") {
            return Err(Error::sql_state("42809", "cannot detach base branch \"main\""));
        }
        let mgr = self
            .branch_manager()
            .ok_or_else(|| Error::storage("BranchManager not initialized"))?;
        let meta = match mgr.get_branch_by_name(name) {
            Ok(m) if m.state == BranchState::Active => m,
            _ => return Err(Error::branch_not_active(name)),
        };
        if meta.is_ephemeral_horizon_expired() {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "ephemeral branch \"{}\" fork history was collected by VersionGc; recreate the branch or use SOFT/EAGER/HARD mode",
                    meta.name
                ),
            ));
        }

        if let Some(ref tbls) = tables {
            let chain = self.get_branch_chain(meta.branch_id)?;
            for tbl in tbls {
                match self.resolve_branch_table(&chain, tbl)? {
                    super::branch_catalog::BranchTableResolution::Dropped { .. } => {
                        return Err(Error::query_execution(format!(
                            "table \"{tbl}\" does not exist on branch \"{name}\""
                        )));
                    }
                    super::branch_catalog::BranchTableResolution::Inherited => {
                        if !Catalog::new(self).main_table_exists(tbl)? {
                            return Err(Error::query_execution(format!(
                                "table \"{tbl}\" does not exist on branch \"{name}\""
                            )));
                        }
                    }
                    super::branch_catalog::BranchTableResolution::Defined { .. } => {}
                }
            }
        }

        let mut updates: Vec<(&str, Option<String>)> = vec![(BRANCH_DETACH_STATE, Some("queued".to_string()))];
        let joined_tables;
        if let Some(ref tbls) = tables {
            joined_tables = tbls.join(",");
            updates.push((BRANCH_DETACH_TABLES, Some(joined_tables)));
        } else {
            updates.push((BRANCH_STORAGE_MODE, Some(BranchStorageMode::Hard.as_str().to_string())));
            updates.push((BRANCH_DETACH_TABLES, None));
        }
        mgr.update_branch_metadata_entries(meta.branch_id, &updates)?;

        if wait {
            self.detach_branch_now(meta.branch_id, tables, None)?;
        } else {
            self.enqueue_branch_detach(meta.branch_id, tables);
        }
        Ok(())
    }

    /// Execute `ALTER [DATABASE] BRANCH <name> SET (<k> = <v>, ...)`.
    pub fn alter_branch_set_options(&self, name: &str, options: &[BranchOption]) -> Result<()> {
        if name.eq_ignore_ascii_case("main") {
            return Err(Error::sql_state("42809", "cannot alter base branch \"main\""));
        }
        let mgr = self
            .branch_manager()
            .ok_or_else(|| Error::storage("BranchManager not initialized"))?;
        let meta = match mgr.get_branch_by_name(name) {
            Ok(m) if m.state == BranchState::Active => m,
            _ => return Err(Error::branch_not_active(name)),
        };

        let mut requested_mode: Option<BranchStorageMode> = None;
        let mut requested_detach_wait = false;
        let mut requested_detach_tables: Option<Vec<String>> = None;
        let mut meta_updates: Vec<(&str, Option<String>)> = Vec::new();
        let mut dynamic_strings: Vec<(String, String)> = Vec::new();

        for opt in options {
            match opt {
                BranchOption::Metadata(k, v) if k == BRANCH_STORAGE_MODE => {
                    requested_mode = BranchStorageMode::parse(v);
                }
                BranchOption::Metadata(k, v) if k == BRANCH_DETACH_WAIT => {
                    requested_detach_wait = v.eq_ignore_ascii_case("true") || v == "1" || v.eq_ignore_ascii_case("on");
                    dynamic_strings.push((BRANCH_DETACH_WAIT.to_string(), v.clone()));
                }
                BranchOption::Metadata(k, v) if k == BRANCH_DETACH_TABLES => {
                    let parsed: Vec<String> = v
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect();
                    requested_detach_tables = (!parsed.is_empty()).then_some(parsed);
                    dynamic_strings.push((BRANCH_DETACH_TABLES.to_string(), v.clone()));
                }
                BranchOption::Metadata(k, v) if k == crate::sql::phase3::branching::EXPIRES_IN_MS => {
                    let ms: i64 = v
                        .parse()
                        .map_err(|_| Error::query_execution(format!("invalid expires_in: {v}")))?;
                    let at = chrono::Utc::now().timestamp_millis().saturating_add(ms);
                    dynamic_strings.push((BRANCH_EXPIRES_AT_UNIX_MS.to_string(), at.to_string()));
                }
                BranchOption::Metadata(k, v) if k == BRANCH_HYDRATE_THRESHOLD_ROWS => {
                    dynamic_strings.push((BRANCH_HYDRATE_THRESHOLD_ROWS.to_string(), v.clone()));
                }
                BranchOption::Metadata(k, v) if k == BRANCH_DETACH_RATE_LIMIT_MB_SEC => {
                    dynamic_strings.push((BRANCH_DETACH_RATE_LIMIT_MB_SEC.to_string(), v.clone()));
                }
                BranchOption::Metadata(k, v) if k == BRANCH_LABEL => {
                    dynamic_strings.push((BRANCH_LABEL.to_string(), v.clone()));
                }
                _ => {}
            }
        }

        for (k, v) in &dynamic_strings {
            meta_updates.push((k.as_str(), Some(v.clone())));
        }
        if !meta_updates.is_empty() {
            mgr.update_branch_metadata_entries(meta.branch_id, &meta_updates)?;
        }

        let Some(target_mode) = requested_mode else {
            return Ok(());
        };

        if meta.is_ephemeral_horizon_expired() {
            return Err(Error::sql_state(
                "55000",
                format!(
                    "ephemeral branch \"{}\" fork history was collected by VersionGc and cannot change mode",
                    meta.name
                ),
            ));
        }

        match target_mode {
            BranchStorageMode::Hard => {
                self.alter_branch_detach(name, requested_detach_tables, requested_detach_wait)?;
            }
            BranchStorageMode::Eager => {
                if let Some(fork_ts) = meta.mvcc_fork_ts() {
                    if let Some(freeze) = self.branch_freeze() {
                        self.transition_mvcc_root_to_eager(freeze, &mgr, meta.branch_id, fork_ts)?;
                    }
                }
                mgr.update_branch_metadata_entries(
                    meta.branch_id,
                    &[
                        (BRANCH_STORAGE_MODE, Some(BranchStorageMode::Eager.as_str().to_string())),
                        (BRANCH_DETACH_STATE, None),
                    ],
                )?;
            }
            BranchStorageMode::Soft | BranchStorageMode::Adaptive | BranchStorageMode::Ephemeral => {
                let effective = if !self.config().storage.time_travel_enabled {
                    BranchStorageMode::Eager
                } else {
                    target_mode
                };
                if effective == BranchStorageMode::Eager {
                    if let Some(fork_ts) = meta.mvcc_fork_ts() {
                        if let Some(freeze) = self.branch_freeze() {
                            self.transition_mvcc_root_to_eager(freeze, &mgr, meta.branch_id, fork_ts)?;
                        }
                    }
                    mgr.update_branch_metadata_entries(
                        meta.branch_id,
                        &[
                            (BRANCH_STORAGE_MODE, Some(BranchStorageMode::Eager.as_str().to_string())),
                            (BRANCH_DETACH_STATE, None),
                        ],
                    )?;
                    return Ok(());
                }
                if meta.mvcc_fork_ts().is_none() {
                    return Err(Error::sql_state(
                        "55000",
                        format!(
                            "cannot switch branch \"{}\" to '{}' mode after it left MVCC fork mode",
                            meta.name,
                            effective.as_str()
                        ),
                    ));
                }
                let mut updates = vec![
                    (BRANCH_STORAGE_MODE, Some(effective.as_str().to_string())),
                    (BRANCH_DETACH_STATE, None),
                ];
                let ttl_str;
                if effective == BranchStorageMode::Ephemeral && meta.expires_at_unix_ms().is_none() {
                    let at = chrono::Utc::now()
                        .timestamp_millis()
                        .saturating_add(self.branch_ephemeral_default_ttl_ms());
                    ttl_str = at.to_string();
                    updates.push((BRANCH_EXPIRES_AT_UNIX_MS, Some(ttl_str)));
                }
                mgr.update_branch_metadata_entries(meta.branch_id, &updates)?;
            }
        }
        Ok(())
    }
}
