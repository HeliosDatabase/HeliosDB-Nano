**An index created on a partitioned table is created on every partition.**

Missing: `CREATE INDEX` on a partitioned table had nothing to index, since the table holds no rows.

Now: `CREATE INDEX` and `CREATE UNIQUE INDEX` on a partitioned table create the index on each partition, at every level; the copy on partition `p` of index `i` is named `p_i`, or `p_i1` and so on when another index or a foreign key has that name: an index that only has the name is not taken for the copy. A partition created or attached later gets the indexes of its table (an attached table whose rows break a unique index is refused and stays an ordinary table). A unique index must include every partition key column (0A000 otherwise), as a primary key must. `DROP INDEX` on the table's index drops the copies.

`ALTER INDEX … ATTACH PARTITION` refuses an index that is made another way (other columns, predicate or method), as in PostgreSQL. `CREATE INDEX` with the name of a partition's copy is refused when it asks for another index; before, it answered success and made nothing.

Tests: `tests/partition_indexes.rs`.
