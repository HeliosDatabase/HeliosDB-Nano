**SQL `PREPARE` / `EXECUTE` answer as PostgreSQL does on the wire, and `pg_prepared_statements` exists.**

What was wrong: on the PostgreSQL simple protocol `EXECUTE name(args)` of a prepared `SELECT` returned no
rows and the tag `OK 1`, and `PREPARE` answered `OK 0`. There was no `pg_prepared_statements`. A
connection pooler that restores a session's prepared statements after a failover could not do it.

What happens now: `PREPARE` answers with the tag `PREPARE`. `EXECUTE` answers as the prepared statement
does: a query returns its row description, its rows and `SELECT n`; a write returns `INSERT 0 n`,
`UPDATE n` or `DELETE n`, with its rows when it has `RETURNING`. An unknown name is `26000`.
`pg_prepared_statements` lists the statements of the session that reads it: those of SQL `PREPARE`
(`from_sql` true) and the named statements of the protocol's Parse message (`from_sql` false), with
`name`, `statement`, `prepare_time` and `parameter_types`. `DEALLOCATE`, closing a protocol statement
and `DISCARD ALL` remove their rows. The embedded API lists its own statements the same way.

Limits to know: `result_types` is NULL and the plan counters are 0. `parameter_types` is text in
PostgreSQL's array spelling (`{bigint,text}`), not a `regtype[]`. `EXECUTE` sent through the extended
protocol is unchanged.

Tests: `tests/sql_prepared_tests.rs`, `tests/proxy_compat5.rs`.
