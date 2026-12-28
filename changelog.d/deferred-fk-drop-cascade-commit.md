### Fixed
- `COMMIT` of a transaction that inserted a row under a deferred foreign key and then dropped the referenced table with `CASCADE` no longer fails with a violation of the foreign key it dropped. The check at `COMMIT` read the schema from before the transaction. Test: `tests/drop_table_fk_cascade.rs`.
