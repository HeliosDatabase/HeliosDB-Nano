**An `UPDATE` or `DELETE` over several partitions ends once, with all rows in place.**

Wrong: foreign keys acted and `AFTER ROW` triggers fired at the end of each partition, before rows that change their partition were stored. `ON UPDATE CASCADE` could pass over such a row or join it to another parent, keys that hold after the statement were refused, and a trigger's change to such a row was lost. A row that took the key of another row in its own partition fired `DELETE` and `INSERT` triggers. A NULL in the primary key of a row that moved was replaced by a number. A row that another transaction moved between partitions while the statement ran could be missed.

Now: foreign keys and `AFTER` triggers act when all rows are stored, as in PostgreSQL; a row that stays in its partition is only updated; the NULL is refused (23502). `BEFORE DELETE` and `BEFORE INSERT` triggers of rows that move fire before any row is taken out; if one changes another row that moves, the statement is refused (27000) instead of losing the change. `RETURNING` may use parameters for rows that move. When rows moved meanwhile the statement runs again, or fails with 40001 in a transaction block; this now also covers statements with `RETURNING`, with and without parameters.

Tests: `tests/partition_foreign_keys.rs`, `tests/partition_triggers.rs`, `tests/partition_after_review.rs`.
