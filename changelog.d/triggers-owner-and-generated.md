**Trigger DDL asks for the owner; generated columns follow what a BEFORE trigger stored.**

What was wrong: `ALTER TABLE … ENABLE | DISABLE TRIGGER`, `ALTER TRIGGER … RENAME`, `DROP TRIGGER name` without
`ON table` and `DROP FUNCTION … CASCADE` were let through for a role that does not own the table or function. A
`BEFORE UPDATE` row trigger that changed a column a stored generated column reads left the generated value stale.

What happens now: those statements need the owner of the table (or of the function), as in PostgreSQL (42501
otherwise). A stored generated column is computed from the row the `BEFORE` row triggers leave, on `INSERT`, `UPDATE`
and `INSERT … ON CONFLICT DO UPDATE`.

Tests: `tests/trigger_privileges.rs`, `tests/trigger_generated_columns.rs`.
