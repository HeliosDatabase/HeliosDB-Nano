**An index created on a partitioned table is created on every partition.**

Missing: `CREATE INDEX` on a partitioned table had nothing to index, since the table holds no rows.

Now: `CREATE INDEX` and `CREATE UNIQUE INDEX` on a partitioned table create the index on each partition, at every level; the copy on partition `p` of index `i` is named `p_i`. A partition created or attached later gets the indexes of its table (an attached table whose rows break a unique index is refused and stays an ordinary table). A unique index must include every partition key column (0A000 otherwise), as a primary key must. `DROP INDEX` on the table's index drops the copies.

Tests: `tests/partition_indexes.rs`.
