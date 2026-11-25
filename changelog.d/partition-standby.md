**A physical standby knows the records of partitioned tables.**

Wrong: the records that hold a partitioned table's key and each partition's bound were keys a physical standby did not recognise, so applying them marked the standby's derived state as suspect and forced a full re-derivation.

Now: the standby classifies them with the other partition records, follows partitioned tables live as partitions are created, written and detached, and reads through a partitioned table what its primary reads.

Tests: `tests/partition_standby.rs`, `src/storage/keyspace.rs`.
