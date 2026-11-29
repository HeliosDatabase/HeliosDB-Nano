**Partitioning errors have MySQL error numbers on the MySQL listener.**

Wrong: a refused partitioning statement, a row no partition accepts and a row outside its partition's bound were reported with whatever number the wording happened to match, often 1105 "unknown error".

Now: a partitioning feature that is not supported, including a MySQL-style partition list inside `CREATE TABLE`, is 1235 with SQLSTATE 0A000; a row no partition accepts is 1526; a row outside the bound of the partition it is written to is 3819; a partition statement on a table that is not partitioned is 1505.

Tests: `src/protocol/mysql/partition_error_tests.rs`.
