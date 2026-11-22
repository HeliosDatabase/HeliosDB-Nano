**`SELECT … FROM ONLY t` reads the named table without its partitions.**

Missing: `ONLY` in a query was a syntax error.

Now: `FROM ONLY t` and `JOIN ONLY t` read the rows of the named table alone. For a partitioned table that is no row (all its rows are in partitions); for a partition or an ordinary table it is the table as before. `TRUNCATE ONLY` of a partitioned table is refused (42809) instead of emptying its partitions. `UPDATE ONLY` and `DELETE FROM ONLY` remain syntax errors.

Tests: `tests/partition_other_features.rs`, `src/sql/partition.rs`.
