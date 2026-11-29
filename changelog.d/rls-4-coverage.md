**Policies are applied wherever a table is read.**

What changed: the paths that answer a statement without the general planner (primary-key reads and writes, `count(*)`, prepared statements, cached plans and cached results) used to ask only whether a tenant was selected. They now ask whether the session's role is subject to row-level security, so a role with policies never takes a path that skips them, and no cache hands one role's rows to another. A `SELECT * … WHERE pk = $1` prepared before the table got a policy, or before its row-level security was switched on, is checked again when it is executed (it used to return rows the policy hides).

Covered by tests, each through the simple and the parameter statement families: joins (including a table joined to itself), subqueries in `WHERE`, the select list, `FROM`, `HAVING` and `CASE`, derived tables and lateral joins, common table expressions including recursive and data-modifying ones, `UNION` / `INTERSECT` / `EXCEPT`, `INSERT … SELECT`, `CREATE TABLE AS`, subqueries in `UPDATE` and `DELETE`, `UPDATE … FROM`, `DELETE … USING`, `RETURNING`, `ON CONFLICT DO UPDATE`, `PREPARE` / `EXECUTE`, reads inside a transaction, time travel (`AS OF`), branches, `EXPLAIN ANALYZE`, `COPY table TO STDOUT` and `COPY table FROM STDIN`, and the PostgreSQL and MySQL wires. Foreign-key checks are not subject to policies, as in PostgreSQL.

Two statement shapes are not run by the server for any role, with or without policies: `COPY (query) TO STDOUT` and a lateral subquery that refers to the outer row. The tests pin that they never return unfiltered rows should they start to work.

Tests: `tests/rls_coverage.rs`, `tests/rls_caches.rs`, `tests/rls_wire.rs`, `tests/rls_prepared_fast_path.rs`, `tests/review_rls.rs`.
