//! Shard-node ownership, canonical slot hashing, 16,384-slot map, enforcement
//! guard, session pins, dictionary views, online range moves (`NSHRD001`), and rebalancing.

pub mod ddl;
pub mod errors;
pub mod guard;
pub mod hash;
pub mod identity;
pub mod map;
pub mod moves;
pub mod pins;
pub mod plan;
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

/// Hook returning rows for `hdb_shard_rebalancer` (populated by `rebalance` module in Milestone 3).
pub(crate) fn rebalancer_view_rows(engine: &crate::storage::StorageEngine) -> Vec<crate::Tuple> {
    views::default_rebalancer_rows(engine)
}

/// Hook executing `ALTER SHARD REBALANCER ...` (wired to `rebalance` module in Milestone 3).
pub(crate) fn execute_rebalancer_statement(
    db: &crate::EmbeddedDatabase,
    action: statements::RebalancerAction,
) -> crate::Result<Option<(Vec<crate::Tuple>, std::sync::Arc<crate::Schema>)>> {
    use std::sync::atomic::Ordering;
    match action {
        statements::RebalancerAction::Enable => {
            db.storage
                .shard_state()
                .rebalancer_enabled
                .store(true, Ordering::Release);
            Ok(None)
        }
        statements::RebalancerAction::Disable => {
            db.storage
                .shard_state()
                .rebalancer_enabled
                .store(false, Ordering::Release);
            Ok(None)
        }
        statements::RebalancerAction::Step | statements::RebalancerAction::Check => {
            Err(crate::Error::sql_state("0A000", "rebalancer planner is not loaded"))
        }
    }
}
