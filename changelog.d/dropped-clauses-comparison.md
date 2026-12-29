### Fixed

- A comparison with the constant first (`20 < x`, `$1 >= x`) no longer runs with the operator reversed. The first
  execution was usually right, and later ones answered `x < 20`. Results that were stored from such a query
  (`CREATE TABLE ... AS`, `INSERT ... SELECT`, a materialized view) should be computed again; for a materialized view,
  `REFRESH` is enough.
