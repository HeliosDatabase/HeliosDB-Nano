**`SELECT … FROM ONLY t` reads the named table without its partitions.**

Wrong: `ONLY` in a query was read as a table named `only`, so `SELECT … FROM ONLY t` failed with "table 'only' does not exist".

Now: `FROM ONLY t` and `JOIN ONLY t` read the rows of the named table alone. For a partitioned table that is no row (all its rows are in partitions); for a partition or an ordinary table it is the table as before. `TRUNCATE ONLY` of a partitioned table is refused (42809) instead of emptying its partitions. `UPDATE ONLY` and `DELETE FROM ONLY` are still not supported and fail with an error.

Tests: `tests/partition_other_features.rs`, `src/sql/partition.rs`.
