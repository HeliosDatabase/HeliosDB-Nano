//! Shard-node ownership, canonical slot hashing, 16,384-slot map, enforcement
//! guard, session pins, online range moves (`NSHRD001`), and rebalancing.

pub mod ddl;
pub mod errors;
pub mod hash;
pub mod identity;
pub mod map;
pub mod statements;

#[cfg(test)]
mod hash_tests;
