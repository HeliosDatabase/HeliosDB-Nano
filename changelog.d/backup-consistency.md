**A dump reads every table at one snapshot, and `restore_tables` restores only the tables it is given.**

A dump read each table at the moment it reached it, so a write committed while
the dump ran could appear in one table and not in another. `restore_tables`
ignored its list and restored everything.

The dump now opens one read snapshot and reads every table's rows at it (with
version history off, the current rows are read as before). `restore_tables`
restores the named tables with their constraints, indexes, identity columns,
policies and comments, and refuses a name the dump does not hold before writing
anything.

Tests: `tests/backup_verify_restore.rs`.
