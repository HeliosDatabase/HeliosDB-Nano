**`dump` and `restore` choose tables and sections, and a restore no longer runs into tables the target already holds.**

A binary dump always held every table with its rows: `--tables`, `--schema-only`
and `--data-only` were accepted for the SQL format only, the library's
`dump_tables` wrote everything, and `restore` restored every table of the file.
A restore into a database that already held one of the dump's tables failed part
way through, after the tables before it had been written.

Now both commands take `--tables` (also `--table`) and `--exclude-table`;
`--schema-only` writes or restores the definitions without rows; `restore
--data-only` loads rows into tables that already exist (a binary dump always
carries the definitions, so `dump --data-only` stays SQL-only). A name the
database or dump does not hold is refused. Before anything is written, `restore`
refuses when the target already holds a table the dump creates, naming it;
`--clean` drops those tables first and `--if-not-exists` keeps them as they are
and reports each one. A dump or restore of selected tables leaves out the
sequences and views and says so.

Tests: `tests/backup_selection.rs`, `tests/dump_cli_sql.rs`.
