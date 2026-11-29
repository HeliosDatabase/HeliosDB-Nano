**`RETURN NEW` in a trigger for an event that has no NEW row no longer fails the statement.**

What was wrong: a trigger function that ends with `RETURN NEW` made every `DELETE` (and every `TRUNCATE`, and every
statement-level trigger) fail with "record new is not assigned yet", although the function is correct in PostgreSQL.
The usual audit function shared by `INSERT OR UPDATE OR DELETE` could not be used.

What happens now: where the event has no NEW row the returned value is NULL, as in PostgreSQL. An `AFTER` trigger and
a statement-level trigger ignore it; a `BEFORE DELETE` row trigger that returns it skips the row, the same as
`RETURN NULL`.

Tests: `tests/trigger_record_semantics.rs`, `tests/review_triggers.rs`.
