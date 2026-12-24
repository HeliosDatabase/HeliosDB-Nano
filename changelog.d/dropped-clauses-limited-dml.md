### Fixed

- **`DELETE … ORDER BY … LIMIT n` and `UPDATE … ORDER BY … LIMIT n` change the
  rows of their limit.** The clauses were read and then ignored on `DELETE`, so
  it deleted every row of its `WHERE`, and an `UPDATE` with them failed. They
  now work for MySQL clients, for SQLite clients and in the embedded database,
  with parameters, in a transaction, on a branch and with `RETURNING`. In a
  view, a partitioned table, a table with inheriting tables or a table with
  rules they are refused (`0A000`). PostgreSQL has no such clauses: a
  PostgreSQL client gets a syntax error for them. A `DELETE` with an `ORDER BY`
  and no `LIMIT` is for every row of its `WHERE` and goes on working
  everywhere; for a PostgreSQL client, on a view, a partitioned table, a table
  with inheriting tables or a table with rules the order has no effect. The variables of a
  routine can be used in them, also as the row count.
- The rows are changed in the order of the `ORDER BY`, which is the order in
  which row triggers fire and `RETURNING` answers. One difference to MySQL:
  `UPDATE t SET id = id + 1 ORDER BY id DESC` on a primary key or a `UNIQUE`
  column is still refused as a duplicate key, and changes nothing.
- `NULL`s sort as they do in a `SELECT` of the same session. For MySQL clients
  they come first in ascending order, as in MySQL. For SQLite clients and in
  the embedded database they come last, where SQLite puts them first: with
  `ORDER BY due LIMIT 1` the row without a `due` is the last to be chosen. Write
  `ORDER BY due NULLS FIRST` for SQLite's order.
- REST: `limit` and `offset` on a `PATCH` or `DELETE` of `/rest/v1/<table>`
  are refused with status 400. They were ignored, and the request changed every
  row that its filters name. `order` alone is accepted and has no effect.
