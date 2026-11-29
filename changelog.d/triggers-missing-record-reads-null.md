**`OLD` and `NEW` read as NULL in a trigger function where the event has no such row.**

What was wrong: one function written for `INSERT OR UPDATE` that tests `OLD.qty` (or a `DELETE` function that tests
`NEW.qty`, or any statement-level function that reads either record) failed the statement with "record is not
assigned yet", where PostgreSQL 11 and later read NULL.

What happens now: a field of a record the event does not have reads as NULL, so such a function works for every event it
is attached to. A field the table does not have is still an error, and assigning to `NEW` in a trigger that has no NEW
row still fails.

Tests: `tests/trigger_record_semantics.rs`, `tests/review_triggers.rs`.
