**`sqlite_master` lists indexes and views with the SQL that re-creates them, and catalog names resolve in any spelling.**

`sqlite_master` listed tables only, with a placeholder `sql` column. It is now an alias of the
new canonical view `hdb_schema_objects`, as are `sqlite_schema`, `sqlite_temp_master` and
`sqlite_temp_schema`: one row per table, index, view, materialized view and trigger, `sql` the
statement the SQL dump writes (NULL for a trigger), `rootpage` a stable number. `main.` and
`temp.` qualify them as in SQLite. A dictionary name resolves whatever its case, quoting or
qualifier (`"information_schema"."TABLES"`, `heliosdb.pg_catalog.pg_class`), and a
`pg_catalog`-qualified name that is no dictionary name no longer reads a user table or view of
that name (`pg_catalog.users` is an error, as in PostgreSQL). `hdb_dictionary` gives each alias
its family. A role is shown the objects of the relations it owns or holds a privilege on. Tested in `tests/dict_alias.rs`.
