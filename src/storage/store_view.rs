//! The store as it was between two of its writes: what a transaction of a physical standby
//! reads.
//!
//! On a primary a snapshot is a timestamp, and every commit after it gets a later one. A
//! standby takes over its primary's write groups while its own readers go on. When a group
//! arrives says nothing about its timestamp: the timestamp may be older than a snapshot
//! taken here before, two commits may arrive in the other order, and one statement may
//! arrive in several groups that all carry its one timestamp. What holds is that a group
//! arrives whole. So a transaction there keeps a snapshot of the store, and each row in it
//! is the one the store had.

use std::sync::Arc;

use rocksdb::{DBRawIterator, ReadOptions, DB};

use crate::{Error, Result};

/// One moment of a store. What it shows is kept from compaction until it is dropped.
pub struct StoreView {
    /// Fields drop in this order: the snapshot is given back to a store that is still open.
    snapshot: rocksdb::Snapshot<'static>,
    _db: Arc<DB>,
}

impl StoreView {
    /// `db` as it is now.
    pub(crate) fn of(db: &Arc<DB>) -> Self {
        let db = Arc::clone(db);
        // SAFETY: the snapshot borrows the `DB` inside the `Arc`, which stays in its place.
        // `_db` keeps it alive for as long as the snapshot exists (see the field order), and
        // no method hands out the snapshot or anything that outlives `&self`.
        let snapshot =
            unsafe { std::mem::transmute::<rocksdb::Snapshot<'_>, rocksdb::Snapshot<'static>>(db.snapshot()) };
        Self { snapshot, _db: db }
    }

    /// The stored bytes of `key`.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.snapshot
            .get(key)
            .map_err(|e| Error::storage(format!("Failed to read a snapshot of the store: {e}")))
    }

    pub(crate) fn raw_iterator(&self, read: ReadOptions) -> DBRawIterator<'_> {
        self.snapshot.raw_iterator_opt(read)
    }
}

impl std::fmt::Debug for StoreView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoreView")
    }
}
