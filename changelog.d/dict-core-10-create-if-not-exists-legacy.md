**`CREATE TABLE IF NOT EXISTS` of an existing table with a now-reserved name does nothing.**

After the names starting with `hdb_` became reserved, a schema script that runs at every
start and says `CREATE TABLE IF NOT EXISTS hdb_sessions (...)` failed with "reserved name" when
an earlier release had already made that table, so the application no longer started. The
statement is now a no-op when the table exists, as for any table. A name that does not exist
yet is still refused.

Test file: `tests/review_dict_core.rs`.
