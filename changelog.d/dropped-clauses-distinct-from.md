### Fixed

- `a IS [NOT] DISTINCT FROM b AND c` is `(a IS [NOT] DISTINCT FROM b) AND c`, as in PostgreSQL. The `AND` or `OR` was
  read as part of the comparison, so `DELETE ... WHERE active IS DISTINCT FROM true AND user_id = 5` deleted rows of
  other users. `a IS DISTINCT FROM b IS NULL`, which PostgreSQL refuses, keeps its meaning,
  `a IS DISTINCT FROM (b IS NULL)`; write the parentheses.

  What an earlier version stored with `IS [NOT] DISTINCT FROM ... AND` or `... OR`:

  - Views, rules, row-level security policies, functions and procedures are kept as text and have the right meaning at
    once.
  - The `WHEN` condition of a trigger is read again from its text when the database opens. A trigger that comes from a
    version that did not keep the text yet has to be dropped and created again.
  - Partial and expression indexes are filled again from the table's rows, at every open, instead of being loaded. If a
    `UNIQUE` one meets rows that repeat a key, which the old reading let in, the open logs a warning and no query reads
    through this index. Remove the duplicates, then drop the index and create it again.
  - These keep the old meaning, because their text was not kept, and have to be created again:
    - a `CHECK` constraint, also one that a table got from a domain:
      `ALTER TABLE t DROP CONSTRAINT c`, then `ALTER TABLE t ADD CONSTRAINT c CHECK (...)`
    - a generated column: `ALTER TABLE t DROP COLUMN g`, then
      `ALTER TABLE t ADD COLUMN g <type> GENERATED ALWAYS AS (...) STORED`, which computes it for every row
    - a column default: `ALTER TABLE t ALTER COLUMN c SET DEFAULT ...`. Rows that already took the default keep their
      value.
    - a materialized view: `DROP MATERIALIZED VIEW v`, then `CREATE MATERIALIZED VIEW v AS ...`. `REFRESH` is not
      enough, it runs the query as it was understood when the view was created.

  To find constraints, generated columns and defaults to look at, search for `DISTINCT FROM (`: that is how the old
  reading is shown. A hit is also a condition that was written with these parentheses, and that one is right.

  ```sql
  SELECT constraint_name, check_clause FROM information_schema.check_constraints
  WHERE check_clause LIKE '%DISTINCT FROM (%';
  SELECT table_name, column_name, column_default, generation_expression FROM information_schema.columns
  WHERE column_default LIKE '%DISTINCT FROM (%' OR generation_expression LIKE '%DISTINCT FROM (%';
  ```

  A dump writes the old reading with its parentheses, so a dump and restore does not repair them.
