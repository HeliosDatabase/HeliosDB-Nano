//! Online slot-range moves (`NSHRD001` wire protocol, dirty-key hook, target
//! copy/catch-up worker, atomic freeze/handover coordinator, and retained-row cleanup).

pub mod apply;
pub mod dirty_hook;
pub mod driver;
pub mod records;
pub mod wire;

pub use driver::{
    execute_abort_move, execute_drop_shard_range, execute_export_finalize, execute_import_finalize_force,
    execute_import_range, FinalizeSummary, MoveRuntime,
};
pub use records::{MoveRecord, MoveSide, MoveState};
