**Add `partition_hash_v1` canonical shard-slot hashing, scalar functions, and published test vectors.**

Previously there was no published slot hash contract or SQL function to compute the 16,384-slot assignment or canonical byte encoding of key values.

`hdb_shard_slot`, `hdb_shard_slot_for`, and `hdb_shard_key_bytes` now hash values deterministically using `partition_hash_v1` (XXH64 seed 0 over tagged big-endian canonical bytes, low 14 bits), with 46 published vectors in `docs/reference/shard-node-vectors.json` verified in `tests/shard_hash_vectors.rs`.
