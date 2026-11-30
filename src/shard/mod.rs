//! Shard-node ownership, canonical slot hashing, 16,384-slot map, enforcement
//! guard, session pins, online range moves (`NSHRD001`), and rebalancing.

pub mod hash;

#[cfg(test)]
mod hash_tests;
