### Fixed

- **`FETCH FIRST n ROWS ONLY` limits the rows.** The standard spelling of
  `LIMIT` was read and then ignored: a query with it returned every row, in a
  sub-select and in `CREATE TABLE AS` too. It now works like `LIMIT`, also
  with `OFFSET`, with a parameter as the count and with `FOR UPDATE`.
  `WITH TIES` and `PERCENT` are not supported and are refused (`0A000`), and
  `LIMIT` together with `FETCH FIRST` is a syntax error, as in PostgreSQL.
  A materialized view that an earlier version created with `FETCH FIRST` still
  holds every row, and `REFRESH` does not change that: drop it and create it
  again.
- **`UPDATE … FROM` and `DELETE … USING` are refused instead of changing the
  wrong rows.** The other table was read and then ignored, so its columns were
  looked up in the row being changed. These statements now fail with `0A000`,
  and so do `UPDATE a JOIN b … SET` and `DELETE FROM a JOIN b`. Write them with
  a sub-select (`UPDATE t SET v = (SELECT …) WHERE id IN (SELECT …)`) or as
  `MERGE INTO`. MySQL's multi-table `DELETE` keeps working for MySQL clients.
- **Other clauses that were read and then ignored are refused (`0A000`).**
  `SELECT TOP n`, `GROUP BY ALL`, `QUALIFY`, `FOR JSON` / `FOR XML`, and
  `SELECT … INTO` in a `UNION`.
- Known limitation, unchanged: `UPDATE OR IGNORE`, `OR REPLACE`, `OR FAIL` and
  `OR ROLLBACK` run as a plain `UPDATE`. A row that conflicts is an error, and
  the statement then changes no row.
