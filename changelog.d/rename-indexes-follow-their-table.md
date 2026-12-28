**A renamed table keeps its indexes: vector searches no longer use another table's index**

`ALTER TABLE live RENAME TO old; ALTER TABLE fresh RENAME TO live;` gave `live` the vector index of `old`. Searches on
`live` returned the wrong rows without an error, writes went into the wrong index, and `pg_indexes` lost one of the two.
Any rename or `SET SCHEMA` of a table with a vector index was affected, in a transaction or not. ANALYZE statistics
stayed with the old name as well.

A vector index now follows its table through every rename, together with everything else that is kept by table name, in
one step that no query can see half of.

**Renames in a transaction take effect at COMMIT.** Until now part of a rename in a `BEGIN` block was applied at once.
After a `ROLLBACK`, key lookups found nothing, unique keys were not enforced and new rows could overwrite old ones. Three
names passed around in one transaction, a rename there and back, or `DROP TABLE t; ALTER TABLE t_new RENAME TO t;`
lost rows or the primary key index. All of these work now, and other sessions see the old names until the commit.

**Rows of a table renamed earlier in the same transaction** cannot be read or written before the `COMMIT`: such a
statement is refused with SQLSTATE `0A000`. Until now it silently found no rows. Rename last, or in a transaction of its
own. Further renames, `ADD COLUMN`, `RENAME COLUMN` and changes of a default are allowed.

**Upgrade note.** Tables with a vector index that were renamed under an earlier release: open the database once with this
release. An index that was saved for another table is built again from the rows of its own table. Run `DROP INDEX` and
`CREATE INDEX` yourself for an index `WITH (persistent = true)` on a table that was renamed, and for a table that was
renamed, written to and renamed back. `REINDEX` does not repair a vector index.

Tests: `tests/rename_table_batched.rs`, `tests/physical_standby_embedded.rs`.
