**A dump carries the triggers and the functions they run.**

What was missing: a dump listed every trigger as "not carried". After a restore the tables had no
triggers and the functions they ran were gone.

What happens now: the SQL dump and the binary dump both carry each trigger (events, timing, level,
`UPDATE OF` columns, `WHEN` condition as written, arguments, inline body, disabled state) and the
function it runs. They are written after the rows and restored after them, so restored rows do not
fire the triggers; the first write after the restore does. `information_schema.triggers` and
`pg_trigger` show the `WHEN` condition as it was written.

A script that holds `CREATE TRIGGER … BEGIN …; …; END` (or a MySQL `IF … END IF` body) between other
statements is now split into the right statements, on the PostgreSQL and MySQL wires and in
`execute_sql_script`; before, such a body was only taken whole when it was the only statement.
`CREATE TRIGGER "name"` stores the name without its quotes.

Limits: a trigger whose function is declared with parameters or is not PL/pgSQL, and a trigger of an
older build that was not converted, are listed as not carried. A dump written for PostgreSQL lists
inline MySQL and SQLite bodies instead of writing them. A data-only SQL dump (`data_only`) writes no trigger and no
trigger function, like `pg_dump --data-only`. A binary dump of a database that has triggers
is refused by a build before 5.0; a dump of a database without triggers is unchanged.

Tests: `tests/trigger_dump_restore.rs`, `tests/trigger_mysql_wire.rs`.
