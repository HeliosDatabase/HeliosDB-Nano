### Fixed

- **`DELETE … ORDER BY … LIMIT n` and `UPDATE … ORDER BY … LIMIT n` change the
  rows of their limit.** The clauses were read and then ignored on `DELETE`, so
  it deleted every row of its `WHERE`, and an `UPDATE` with them failed. They
  now work for MySQL clients, for SQLite clients and in the embedded database,
  with parameters, in a transaction, on a branch and with `RETURNING`. In a
  view, a partitioned table, a table with inheriting tables or a table with
  rules they are refused (`0A000`). PostgreSQL has no such clauses: a
  PostgreSQL client gets the syntax error it gets there. `NULL`s sort as they
  do in a `SELECT` of the same session.
- REST: `limit`, `offset` and `order` on a `PATCH` or `DELETE` of
  `/rest/v1/<table>` are refused with status 400. They were ignored, and the
  request changed every row that its filters name.
