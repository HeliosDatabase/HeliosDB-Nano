**Views and prepared statements over a partitioned table follow its partitions; correlated subqueries over it answer.**

Wrong: a view, materialized view or prepared statement planned before a partition was added or dropped kept reading the partitions it was planned with. A correlated subquery in the WHERE clause of a query on a partitioned table (`WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id)`), or on any derived table, returned no row at all.

Now: a stored plan reads the partitions the table has when it runs, and a correlated subquery over a partitioned table or a derived table gives the rows PostgreSQL gives.

Tests: `tests/partition_statements.rs`.
