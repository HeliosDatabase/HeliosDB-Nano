//! Shard-node ownership, canonical slot hashing, 16,384-slot map, enforcement
//! guard, session pins, dictionary views, online range moves (`NSHRD001`), and rebalancing.

pub mod ddl;
pub mod errors;
pub mod guard;
pub mod hash;
pub mod identity;
pub mod map;
pub mod moves;
#[cfg(feature = "ha-tier1")]
pub(crate) use crate::replication::physical_tls;
#[cfg(not(feature = "ha-tier1"))]
#[allow(dead_code)]
#[path = "../replication/physical_tls.rs"]
pub(crate) mod physical_tls;
pub mod pins;
pub mod plan;
pub mod rebalance;
pub mod reference;
pub mod statements;
pub mod views;

#[cfg(test)]
mod hash_tests;

/// Hook returning rows for `hdb_shard_moves`.
pub(crate) fn moves_view_rows(
    engine: &crate::storage::StorageEngine,
    show_sensitive: bool,
) -> crate::Result<Vec<crate::Tuple>> {
    moves::records::moves_view_rows(engine, show_sensitive)
}

/// Hook returning rows for `hdb_shard_rebalancer`.
pub(crate) fn rebalancer_view_rows(engine: &crate::storage::StorageEngine) -> Vec<crate::Tuple> {
    rebalance::rebalancer_view_rows(engine)
}

/// Hook executing `ALTER SHARD REBALANCER ...`.
pub(crate) fn execute_rebalancer_statement(
    db: &crate::EmbeddedDatabase,
    action: statements::RebalancerAction,
) -> crate::Result<Option<(Vec<crate::Tuple>, std::sync::Arc<crate::Schema>)>> {
    rebalance::execute_rebalancer_statement(db, action)
}
