//! Shard-node ownership, canonical slot hashing, 16,384-slot map, enforcement
//! guard, session pins, dictionary views, online range moves (`NSHRD001`), and rebalancing.

pub mod ddl;
pub mod errors;
pub mod guard;
pub mod hash;
pub mod identity;
pub mod map;
pub mod pins;
pub mod plan;
pub mod reference;
pub mod statements;
pub mod views;

#[cfg(test)]
mod hash_tests;

/// Hook returning rows for `hdb_shard_moves` (populated by `moves` module in Milestone 2).
pub(crate) fn moves_view_rows(
    _engine: &crate::storage::StorageEngine,
    _show_sensitive: bool,
) -> crate::Result<Vec<crate::Tuple>> {
    Ok(Vec::new())
}

/// Hook returning rows for `hdb_shard_rebalancer` (populated by `rebalance` module in Milestone 3).
pub(crate) fn rebalancer_view_rows(engine: &crate::storage::StorageEngine) -> Vec<crate::Tuple> {
    views::default_rebalancer_rows(engine)
}
