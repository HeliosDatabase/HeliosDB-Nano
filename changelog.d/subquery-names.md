### Fixed

- A column without a table name in a subquery belongs to the subquery's own `FROM` clause first,
  as in PostgreSQL. Before, a subquery over a join, `VALUES`, a derived table, a set operation or a
  partitioned table took it from the row of the outer query when that had a column of the same
  name, and returned wrong rows without an error.
