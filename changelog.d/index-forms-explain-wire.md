**`EXPLAIN` returns its plan over the PostgreSQL wire in a simple query.**

What was wrong: `EXPLAIN SELECT …` sent as a simple query (what `psql` sends) completed with a
command tag and no rows, so the plan, and with it the index a query reads through, could not be
seen from a PostgreSQL client. Only the embedded API and the shell showed it.

What happens now: a plain `EXPLAIN` in a simple query returns its plan lines as rows, like a
`SELECT`. `EXPLAIN ANALYZE` is unchanged (it runs its statement and still answers with a command
tag), and so is `EXPLAIN` sent through the extended protocol (Parse/Bind/Execute).

Tests: the wire cases of `tests/index_composite.rs`, `tests/index_partial.rs` and
`tests/index_expression.rs`.
