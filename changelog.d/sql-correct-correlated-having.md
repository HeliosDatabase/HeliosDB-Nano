**Fix correlated subqueries in `HAVING`, grouped `SELECT` lists, aggregates over outer columns, and nested DML predicates.**

Correlated subqueries in `HAVING` were materialized once before per-group evaluation, causing inner self-aliased predicates to read their own columns instead of the outer group's columns. `HAVING` and post-aggregate `SELECT` lists now bind outer `GROUP BY` columns per group, inner `Aggregate` subplans bind outer column references inside aggregate arguments, and DML subquery binding descends through nested `EXISTS` and `IN` subqueries.

Verified in `tests/sqlcorrect5_correlated.rs` and `tests/gh_issue_32.rs`.
