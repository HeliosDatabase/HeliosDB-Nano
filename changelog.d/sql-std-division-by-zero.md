**A division by zero is reported with SQLSTATE `22012`.**

What was wrong: a statement that divided by zero failed with the generic internal-error code `XX000`
on the PostgreSQL wire, so a client could not tell it from a server fault, and a routine's
`EXCEPTION WHEN division_by_zero` block could not catch it.

What happens now: the error carries `22012` (division_by_zero), as in PostgreSQL.

Tests: `tests/plpgsql_pg_names_tests.rs`.
