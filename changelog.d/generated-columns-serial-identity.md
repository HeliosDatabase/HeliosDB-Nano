### Fixed

**Every SERIAL and IDENTITY column is numbered, not only one that is the whole primary key**

`SERIAL`, `BIGSERIAL`, `SMALLSERIAL` and `GENERATED … AS IDENTITY` filled a column only when it was the one integer primary key column of its table. Anywhere else the column got NULL and the INSERT succeeded. In a composite key, each integer part that was left out got a number nobody had asked for, and the partitions of a table repeated each other's numbers. `ADD COLUMN … SERIAL` left the column empty.

- Such a column now has its own sequence, `<table>_<column>_seq`, as in PostgreSQL. Every form of INSERT draws from it: VALUES, DEFAULT VALUES, SELECT, prepared statements, ON CONFLICT, COPY and MERGE, in a transaction, on a branch and in a partitioned table, and `AUTO_INCREMENT` over the MySQL protocol. The sequence is dropped with its column or table.
- The options of an identity column, `(START WITH … INCREMENT BY …)`, are kept. They were read and dropped.
- `GENERATED ALWAYS` refuses a given value (428C9), and an UPDATE to anything but DEFAULT. `OVERRIDING SYSTEM VALUE` and `OVERRIDING USER VALUE` are accepted.
- `ADD COLUMN` numbers the rows the table has.
- A part of a composite primary key that is no serial and is left out is refused (23502).
- `nextval` works on a sequence created in the same transaction. It failed at COMMIT.
- A generated column that reads such a column, or one with a default like `now()` or `random()`, is computed from the value the row gets.
- SQL and binary dumps carry all of this. A dump of selected tables includes the sequences those tables draw from.

**Upgrade notes**

- SERIAL and IDENTITY columns of tables made by an earlier version, on branches as well, get their sequences when the database is first opened for writing. The tables themselves are not changed, so branches made before the upgrade can be used and merged as before, and the open reads no rows. The first number taken from such a sequence reads the table once, on main and on each branch, and goes on above the largest value in the column.
- NULLs stored earlier stay NULL, and such a column goes on accepting NULL. To number the old rows: `UPDATE t SET n = nextval('t_n_seq') WHERE n IS NULL`.
- Opened read-only, a database of an earlier version stays as it is. A physical standby gets the sequences from its primary.
- A sequence that a branch still draws from stays when main drops the table, the column or the identity. After the branch is gone, `DROP SEQUENCE` removes it.
- 5.5.0 accepted an identity column that is no `SMALLINT`, `INTEGER` or `BIGINT`, and did not number it. A new one is refused (22023). An existing one stays an ordinary column, also when it comes from a dump.
- Earlier versions did not record two things, so these columns need a new declaration: whether an identity column was `GENERATED ALWAYS` (it is taken as `BY DEFAULT`), and a `SERIAL` column added with `ALTER TABLE … ADD COLUMN`.
- A data-only restore of a binary dump moves the sequences of the restored tables above their rows.
- An SQL dump of an earlier version restores with `EmbeddedDatabase::execute_sql_script`. Loaded through a client such as `psql`, its rows with NULL in a SERIAL column are refused, because a new SERIAL column is NOT NULL: load the tables, run `ALTER TABLE … ALTER COLUMN … DROP NOT NULL`, then load the rows.
- An SQL dump written by this version can contain `OVERRIDING SYSTEM VALUE`, which 5.5.0 cannot read.
- On a partitioned table, `ADD COLUMN … SERIAL` and adding or dropping an identity are refused (0A000).

Tests: `tests/serial_sequence_setval.rs`, `tests/generated_columns_stored.rs`, `tests/backup_selection.rs`, `tests/partition_routing.rs`, `tests/dump_schema_completeness.rs`, `tests/privilege_objects.rs`, `tests/pgwire5_copy_options.rs`, `tests/mysql_translator_dml_compat.rs`, `tests/mysql_translator_batch_d.rs`.
