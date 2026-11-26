**`ALTER TABLE` forms the server does not implement now answer "feature not supported" and name the form.**

`ALTER TABLE t CLUSTER ON idx`, `SET WITHOUT CLUSTER`, `SET ( … )`, `RESET ( … )`, `REPLICA IDENTITY …`, `SET LOGGED` / `UNLOGGED`, `SET TABLESPACE`, `INHERIT` and a few more are emitted by dump and migration tools. They used to fail with a syntax error (42601) that quoted the parser's list of expected words. They now answer SQLSTATE 0A000 and name the form, as the `ALTER COLUMN` forms do, and a statement that holds one changes nothing.

Test file: `tests/alter_table_unsupported_forms.rs`.
