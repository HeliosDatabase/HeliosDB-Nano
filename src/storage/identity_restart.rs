//! `TRUNCATE … RESTART IDENTITY`: where the numbering of a table's generated keys starts.
//!
//! A SERIAL, IDENTITY or rowid-alias primary key generates its key from the id of the
//! row it goes into. A row id is never given out twice: versions, branches, index
//! entries and open transactions name a row by it, and a second row under the same id
//! overwrites the first. So a restart leaves the table's row counter where it is and
//! moves the *base* its keys count from: `key = row id - base`. The base is the
//! counter's position at the restart, and the next row's key is 1.
//!
//! # Where a base is kept
//!
//! As two more counters beside the table's own `counter:{table}`: `{table}\0identity_base`
//! and `{table}\0identity_since`, the timestamp of the commit that restarted. A restart on
//! a branch adds `@{branch id}` to both names. The commit, the logical log and recovery
//! treat them like any row counter. A base that is missing or too low is safe: the keys
//! then go on above every key given out.
//!
//! A base belongs to the table that has the name now: a rename takes it along, a drop
//! deletes it. So a physical standby takes these two as they are stored, down or gone too,
//! where a table's own counter only goes up, and the write gate never puts an earlier,
//! higher one back. A base that stayed too high would number the
//! next rows from 1 again, over the keys of the table that took the name.
//!
//! # Branches
//!
//! Every branch draws row ids from the table's one counter, but a restart holds for the
//! branch it ran on and for what is forked from it afterwards. A branch forked before
//! still sees the rows numbered from the old base. That base is not kept, so the branch
//! counts from an older restart it does know, or from 0: its next keys leave a gap.
//!
//! # Invariant
//!
//! A table's counter is never below one of its bases, so a new row id is above them all.

use super::engine::StorageEngine;
use super::table_locks::MAIN_LEVEL;
use super::transaction::Transaction;
use crate::{Error, Result, Tuple, Value};
use dashmap::DashMap;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

const BASE: &str = "identity_base";
const SINCE: &str = "identity_since";

/// The restarts of one engine beside what `row_counters` holds of them.
#[derive(Default)]
pub(super) struct IdentityRestarts {
    /// A table's numbering restarted in this database. Until then a generated key is the
    /// row id, and an insert asks nothing more.
    any: AtomicBool,
    /// The restarts of open transactions, by the counter name of their base.
    open: DashMap<String, OpenRestart>,
}

#[derive(Clone, Copy)]
struct Restart {
    base: u64,
    /// `None`: not known, so younger than every branch.
    since: Option<u64>,
}

#[derive(Clone, Copy)]
struct OpenRestart {
    base: u64,
    /// What every other level goes by until the transaction commits.
    committed: Option<Restart>,
}

fn counter_name(table: &str, level: u64, part: &str) -> String {
    if level == MAIN_LEVEL {
        format!("{table}\0{part}")
    } else {
        format!("{table}\0{part}@{level}")
    }
}

/// Is `name` a counter of a restart, not a table's own?
pub(super) fn is_restart_counter(name: &str) -> bool {
    name.contains('\0')
}

/// Is `name` the counter that takes the commit timestamp of the commit that writes it?
pub(super) fn is_restart_time(name: &str) -> bool {
    name.split_once('\0').is_some_and(|(_, part)| part.starts_with(SINCE))
}

/// The highest key `row` holds in `columns` that may be a generated one, or 0. One past
/// 2^40 was given (`note_explicit_identity_pk`), and does not move the generator.
pub(super) fn highest_generated_key(columns: &[usize], row: &Tuple) -> u64 {
    columns
        .iter()
        .filter_map(|column| match row.values.get(*column) {
            Some(Value::Int2(key)) => u64::try_from(*key).ok(),
            Some(Value::Int4(key)) => u64::try_from(*key).ok(),
            Some(Value::Int8(key)) => u64::try_from(*key).ok(),
            _ => None,
        })
        .filter(|key| *key <= 1 << 40)
        .max()
        .unwrap_or(0)
}

fn put_back(counters: &DashMap<String, AtomicU64>, name: &str, value: Option<u64>) {
    match value {
        Some(value) => {
            counters.insert(name.to_string(), AtomicU64::new(value));
        }
        None => {
            counters.remove(name);
        }
    }
}

impl StorageEngine {
    #[inline]
    pub(super) fn has_identity_restarts(&self) -> bool {
        self.identity_restarts.any.load(Ordering::Acquire)
    }

    /// The key a generated SERIAL / IDENTITY / rowid-alias column takes from row id
    /// `row_id` of `table`, on the branch the statement runs on.
    pub(crate) fn generated_identity(&self, table: &str, row_id: u64) -> Result<u64> {
        if !self.has_identity_restarts() {
            return Ok(row_id);
        }
        let base = self.identity_base_at(table, self.statement_lock_level())?;
        match row_id.checked_sub(base) {
            Some(key) if key > 0 => Ok(key),
            _ => {
                self.raise_row_counter_to(table, base);
                Err(Error::query_execution(format!(
                    "the row counter of table '{table}' was behind its last RESTART IDENTITY and has been advanced: \
                     retry the statement"
                )))
            }
        }
    }

    /// `key` was given for a generated column of `table`: the generated keys go on above
    /// it, on the branch the statement runs on.
    pub(crate) fn note_identity_key(&self, table: &str, key: u64) {
        let base = if self.has_identity_restarts() {
            self.identity_base_at(table, self.statement_lock_level()).unwrap_or(0)
        } else {
            0
        };
        self.raise_row_counter_to(table, base.saturating_add(key));
    }

    /// `setval` on the generator of `table`: the keys go on above `position`, on the
    /// branch the statement runs on. It only moves up.
    pub(crate) fn set_identity_position(&self, table: &str, position: u64) -> Result<()> {
        let base = self.identity_base_at(table, self.statement_lock_level())?;
        self.set_row_counter_at_least(table, base.saturating_add(position))?;
        Ok(())
    }

    /// What `level` subtracts from a row id of `table` to number a generated key.
    pub(super) fn identity_base_at(&self, table: &str, level: u64) -> Result<u64> {
        if !self.has_identity_restarts() {
            return Ok(0);
        }
        let own = counter_name(table, level, BASE);
        if let Some(open) = self.identity_restarts.open.get(&own) {
            return Ok(open.base);
        }
        if level == MAIN_LEVEL {
            return Ok(self.row_counter_high_water(&own).unwrap_or(0));
        }
        let branches = self
            .branch_manager()
            .ok_or_else(|| Error::storage("BranchManager not initialized. Branch operations are unavailable."))?;
        let mut level = level;
        // The youngest commit of `level` that shows on the branch asked for.
        let mut visible = u64::MAX;
        loop {
            let branch = if level == MAIN_LEVEL {
                None
            } else {
                Some(branches.get_branch_by_id(level)?)
            };
            let forked = branch.as_ref().map_or(0, |branch| branch.created_from_snapshot);
            if let Some(restart) = self.committed_restart(table, level) {
                let since = restart.since.unwrap_or(u64::MAX);
                // Not one from before the branch was reset to a later fork point.
                if since <= visible && since > forked {
                    return Ok(restart.base);
                }
            }
            let Some(parent) = branch.and_then(|branch| branch.parent_id) else {
                return Ok(0);
            };
            visible = visible.min(forked);
            level = parent;
        }
    }

    fn committed_restart(&self, table: &str, level: u64) -> Option<Restart> {
        let base_name = counter_name(table, level, BASE);
        let since_name = counter_name(table, level, SINCE);
        loop {
            let since = self.row_counter_high_water(&since_name);
            let base = self.row_counter_high_water(&base_name);
            // The commit of an open restart moves the two counters one after the other.
            if let Some(open) = self.identity_restarts.open.get(&base_name) {
                return open.committed;
            }
            if self.row_counter_high_water(&since_name) == since {
                return base.map(|base| Restart { base, since });
            }
        }
    }

    /// `TRUNCATE … RESTART IDENTITY`: the next key generated for `table` is 1, on the
    /// branch the statement runs on. With `txn` for its own statements at once, for the
    /// others with its commit, and undone by its rollback, also one to a savepoint.
    /// Without one the rows are gone already and this is written at once. The caller
    /// holds the table exclusively, to the end of the transaction.
    pub(crate) fn restart_generated_keys(&self, txn: Option<&Transaction>, table: &str) -> Result<()> {
        let level = self.statement_lock_level();
        let position = self.row_counter_high_water(table).unwrap_or(0);
        if self.identity_base_at(table, level)? == position {
            return Ok(()); // No row id was given out since the numbering began.
        }
        let base_name = counter_name(table, level, BASE);
        let since_name = counter_name(table, level, SINCE);
        self.identity_restarts.any.store(true, Ordering::Release);
        let Some(txn) = txn else {
            return self.write_identity_restart(table, position, &base_name, &since_name);
        };

        // The counter's position goes with the base, for whoever applies only this commit.
        txn.stage_row_counter_on_level(level, table, position)?;
        let before = self.identity_restarts.open.get(&base_name).map(|open| *open.value());
        let committed = match before {
            Some(open) => open.committed,
            None => self.committed_restart(table, level),
        };
        self.identity_restarts.open.insert(
            base_name.clone(),
            OpenRestart {
                base: position,
                committed,
            },
        );
        txn.replace_staged_counter(&base_name, Some(position));
        txn.replace_staged_counter(&since_name, Some(0));

        let settled = Arc::new(AtomicBool::new(false));
        let restarts = Arc::clone(&self.identity_restarts);
        let committed_name = base_name.clone();
        let done = Arc::clone(&settled);
        txn.after_commit(move || {
            restarts.open.remove(&committed_name);
            done.store(true, Ordering::Release);
        });
        let restarts = Arc::clone(&self.identity_restarts);
        let counters = Arc::clone(&self.row_counters);
        let (open_name, open_since) = (base_name.clone(), since_name.clone());
        let done = Arc::clone(&settled);
        txn.on_end(move || {
            if done.load(Ordering::Acquire) {
                return;
            }
            // Neither committed nor rolled back: the write failed and may have landed.
            // The base before it is right or too low, and too low is safe.
            put_back(&counters, &open_name, committed.map(|restart| restart.base));
            put_back(&counters, &open_since, committed.and_then(|restart| restart.since));
            restarts.open.remove(&open_name);
        });
        let restarts = Arc::clone(&self.identity_restarts);
        let counters = Arc::clone(&self.row_counters);
        txn.on_rollback(move |txn| {
            settled.store(true, Ordering::Release);
            // A commit that failed may have moved them already.
            put_back(&counters, &base_name, committed.map(|restart| restart.base));
            put_back(&counters, &since_name, committed.and_then(|restart| restart.since));
            txn.replace_staged_counter(&base_name, before.map(|open| open.base));
            txn.replace_staged_counter(&since_name, before.map(|_| 0));
            match before {
                Some(open) => {
                    restarts.open.insert(base_name, open);
                }
                None => {
                    restarts.open.remove(&base_name);
                }
            }
        });
        Ok(())
    }

    fn write_identity_restart(&self, table: &str, position: u64, base_name: &str, since_name: &str) -> Result<()> {
        self.flush_row_counter(table)?;
        let since = self.next_timestamp();
        let mut batch = rocksdb::WriteBatch::default();
        for (name, value) in [(base_name, position), (since_name, since)] {
            let value =
                bincode::serialize(&value).map_err(|e| Error::storage(format!("Failed to serialize counter: {e}")))?;
            let stored = super::tde::seal(self.key_manager_ref(), &value)?;
            batch.put(format!("counter:{name}").as_bytes(), stored.as_ref());
        }
        self.gate().write(&self.db, batch, None)?;
        // The time first: a branch that reads the two in between must not take the new
        // base for the older restart.
        self.raise_row_counter_to(since_name, since);
        self.raise_row_counter_to(base_name, position);
        Ok(())
    }

    /// The highest base any level has for `table`: a counter that is created for the
    /// name starts there, never below. Not to be called with a counter's entry held.
    pub(super) fn identity_floor(&self, table: &str) -> u64 {
        if !self.has_identity_restarts() {
            return 0;
        }
        let main = counter_name(table, MAIN_LEVEL, BASE);
        let is_base = |name: &str| {
            name.strip_prefix(main.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('@'))
        };
        let committed = self
            .row_counters
            .iter()
            .filter(|entry| is_base(entry.key()))
            .map(|entry| entry.value().load(Ordering::Acquire))
            .max();
        let open = self
            .identity_restarts
            .open
            .iter()
            .filter(|entry| is_base(entry.key()))
            .map(|entry| entry.value().base)
            .max();
        committed.max(open).unwrap_or(0)
    }

    /// Counter `name` was read from the store, or from another server's log. If it is a
    /// restart's, the numbering is used from now on, and the table's counter passes it.
    pub(super) fn note_restart_counter(&self, name: &str, value: u64) {
        let Some((table, part)) = name.split_once('\0') else {
            return;
        };
        self.identity_restarts.any.store(true, Ordering::Release);
        if part.starts_with(BASE) {
            self.raise_row_counter_to(table, value);
        }
    }

    /// [`Self::note_restart_counter`] for every counter the store holds.
    pub(super) fn note_loaded_restart_counters(&self) {
        let found: Vec<(String, u64)> = self
            .row_counters
            .iter()
            .filter(|entry| is_restart_counter(entry.key()))
            .map(|entry| (entry.key().clone(), entry.value().load(Ordering::Acquire)))
            .collect();
        for (name, value) in found {
            self.note_restart_counter(&name, value);
        }
    }

    /// The store of a physical standby now holds `value` under counter `name`, or nothing.
    pub(crate) fn publish_replicated_counter(&self, name: &str, value: Option<u64>) {
        let Some((table, _)) = name.split_once('\0') else {
            // DROP TABLE deletes it; the one in memory only moves forward.
            if let Some(value) = value {
                self.raise_row_counter_to(name, value);
            }
            return;
        };
        if value.is_some() {
            self.identity_restarts.any.store(true, Ordering::Release);
        }
        put_back(&self.row_counters, name, value);
        let floor = self.identity_floor(table);
        if floor > 0 {
            self.raise_row_counter_to(table, floor);
        }
    }

    /// [`Self::publish_replicated_counter`] for every counter the store of a physical
    /// standby holds, and for every restart it no longer holds.
    pub(crate) fn publish_replicated_counters(&self) -> Result<()> {
        const PREFIX: &[u8] = b"counter:";
        let mut read = rocksdb::ReadOptions::default();
        read.set_total_order_seek(true);
        let from = rocksdb::IteratorMode::From(PREFIX, rocksdb::Direction::Forward);
        let mut stored = HashSet::new();
        for item in self.db.iterator_opt(from, read) {
            let (key, value) = item.map_err(|e| Error::storage(format!("Iterator error: {e}")))?;
            let Some(name) = key.strip_prefix(PREFIX) else {
                break;
            };
            let name = std::str::from_utf8(name).map_err(|_| Error::storage("invalid UTF-8 row counter table"))?;
            let value: u64 = bincode::deserialize(&self.decrypt_value(&key, &value)?)
                .map_err(|e| Error::storage(format!("Failed to deserialize counter: {e}")))?;
            self.publish_replicated_counter(name, Some(value));
            if is_restart_counter(name) {
                stored.insert(name.to_string());
            }
        }
        let gone: Vec<String> = self
            .row_counters
            .iter()
            .filter(|entry| is_restart_counter(entry.key()) && !stored.contains(entry.key()))
            .map(|entry| entry.key().clone())
            .collect();
        for name in gone {
            self.publish_replicated_counter(&name, None);
        }
        Ok(())
    }

    /// Main's table `old` becomes `new`: its numbering goes with its row counter, which
    /// the caller has moved.
    pub(super) fn move_identity_restart(&self, old: &str, new: &str) {
        if !self.has_identity_restarts() {
            return;
        }
        for part in [BASE, SINCE] {
            let value = self.row_counters.remove(&counter_name(old, MAIN_LEVEL, part));
            put_back(
                &self.row_counters,
                &counter_name(new, MAIN_LEVEL, part),
                value.map(|(_, counter)| counter.into_inner()),
            );
        }
        let floor = self.identity_floor(new);
        if floor > 0 {
            self.raise_row_counter_to(new, floor);
        }
    }

    /// The stored half of [`Self::move_identity_restart`], in the batch that moves the
    /// table's row counter.
    pub(super) fn stage_identity_restart_move(
        &self,
        old: &str,
        new: &str,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<()> {
        if !self.has_identity_restarts() {
            return Ok(());
        }
        for part in [BASE, SINCE] {
            let from = format!("counter:{}", counter_name(old, MAIN_LEVEL, part)).into_bytes();
            let to = format!("counter:{}", counter_name(new, MAIN_LEVEL, part)).into_bytes();
            match self.get(&from)? {
                Some(value) => batch.put(&to, super::tde::seal(self.key_manager_ref(), &value)?.as_ref()),
                None => batch.delete(&to),
            }
            batch.delete(&from);
        }
        Ok(())
    }

    /// Main's `table` is dropped: its numbering goes with its row counter's record. The
    /// counters in memory stay, as the table's own does.
    pub(super) fn stage_identity_restart_drop(&self, table: &str, batch: &mut rocksdb::WriteBatch) {
        if self.has_identity_restarts() {
            for part in [BASE, SINCE] {
                batch.delete(format!("counter:{}", counter_name(table, MAIN_LEVEL, part)).as_bytes());
            }
        }
    }

    /// Branch `branch_id` is reset or dropped: the restarts that ran on it are void.
    pub(super) fn forget_branch_identity_restarts(&self, branch_id: u64) -> Result<()> {
        if !self.has_identity_restarts() {
            return Ok(());
        }
        let suffix = format!("@{branch_id}");
        let names: Vec<String> = self
            .row_counters
            .iter()
            .filter(|entry| is_restart_counter(entry.key()) && entry.key().ends_with(&suffix))
            .map(|entry| entry.key().clone())
            .collect();
        for name in names {
            self.delete(&format!("counter:{name}").into_bytes())?;
            self.row_counters.remove(&name);
        }
        Ok(())
    }

    /// Rows of `table` move from branch `source` to `target` (`target_chain`: its levels,
    /// empty for main). The positions of the columns whose keys the target's next one has
    /// to pass ([`Self::pass_merged_key`]). None unless the target restarted after the
    /// fork: every key of the source is below the target's next one anyway.
    pub(super) fn merged_key_columns(
        &self,
        table: &str,
        source: u64,
        target: u64,
        target_chain: &[u64],
    ) -> Result<Vec<usize>> {
        if self.identity_base_at(table, target)? <= self.identity_base_at(table, source)? {
            return Ok(Vec::new());
        }
        let Some((definition, _)) = self.chain_table_definition(target_chain, table)? else {
            return Ok(Vec::new());
        };
        Ok(definition
            .schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| {
                (column.primary_key && crate::is_identity_pk_type(&column.data_type))
                    || definition.identity_columns.contains(&column.name)
            })
            .map(|(position, _)| position)
            .collect())
    }

    /// The next key generated for `table` on level `target` is above `key`, which came
    /// with a merged row.
    pub(super) fn pass_merged_key(&self, table: &str, target: u64, key: u64) -> Result<()> {
        if key > 0 {
            let base = self.identity_base_at(table, target)?;
            self.raise_row_counter_to(table, base.saturating_add(key));
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::EmbeddedDatabase;

    /// The records of a restart reach a second server, and an open, as counters: in any
    /// order, and without the table's own one at the height of the base.
    #[test]
    fn a_restart_that_comes_from_a_log_numbers_the_next_rows() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t (id SERIAL PRIMARY KEY, v INT)").unwrap();
        db.execute("INSERT INTO t (v) VALUES (1), (2)").unwrap();
        assert_eq!(db.storage.generated_identity("t", 3).unwrap(), 3);
        db.storage
            .raise_row_counter_to(&counter_name("t", MAIN_LEVEL, SINCE), 9);
        db.storage.raise_row_counter_to(&counter_name("t", MAIN_LEVEL, BASE), 7);
        assert_eq!(db.storage.identity_floor("t"), 7);
        let row_id = db.storage.next_row_id_volatile("t");
        assert_eq!(row_id, 8);
        assert_eq!(db.storage.generated_identity("t", row_id).unwrap(), 1);
        // Another table is not touched, whatever its name begins with.
        assert_eq!(db.storage.identity_floor("t2"), 0);
        assert_eq!(db.storage.generated_identity("t2", 5).unwrap(), 5);
    }

    /// A table was restarted and renamed away, and another one took its name: a physical
    /// standby has to give up the base with the record, one by one or in a full rebuild.
    #[test]
    fn a_replicated_base_that_goes_or_falls_is_followed() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let base = counter_name("t", MAIN_LEVEL, BASE);
        for full_rebuild in [false, true] {
            db.storage.publish_replicated_counter(&base, Some(40));
            assert_eq!(db.storage.generated_identity("t", 41).unwrap(), 1);
            if full_rebuild {
                db.storage.publish_replicated_counters().unwrap();
            } else {
                db.storage.publish_replicated_counter(&base, None);
            }
            assert_eq!(db.storage.row_counter_high_water(&base), None);
            assert_eq!(db.storage.generated_identity("t", 41).unwrap(), 41);
        }
        db.storage.publish_replicated_counter(&base, Some(60));
        db.storage.publish_replicated_counter(&base, Some(50));
        assert_eq!(db.storage.identity_floor("t"), 50);
        // A table's own counter never falls.
        assert_eq!(db.storage.row_counter_high_water("t"), Some(60));
        db.storage.publish_replicated_counter("t", Some(7));
        db.storage.publish_replicated_counter("t", None);
        assert_eq!(db.storage.row_counter_high_water("t"), Some(60));
    }

    #[test]
    fn the_counter_of_a_restarted_table_never_starts_below_its_base() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.storage
            .raise_row_counter_to(&counter_name("t", MAIN_LEVEL, BASE), 40);
        db.storage.row_counters.remove("t");
        assert_eq!(db.storage.next_row_id_volatile("t"), 41);
        db.storage.row_counters.remove("t");
        assert_eq!(db.storage.reserve_contiguous_row_ids("t", 5), 41);
        assert!(is_restart_time(&counter_name("t", 5, SINCE)));
        assert!(!is_restart_time(&counter_name("t", 5, BASE)));
        assert!(!is_restart_time("identity_since"));
    }
}
