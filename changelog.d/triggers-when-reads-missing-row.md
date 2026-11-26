**`CREATE TRIGGER` refuses a `WHEN` condition that reads a row the trigger's events do not have.**

What was wrong: `CREATE TRIGGER … BEFORE DELETE … WHEN (NEW.qty > 0)` (or `OLD` in an `INSERT` trigger) was accepted
and could never be true, where PostgreSQL refuses it.

What happens now: the statement fails with SQLSTATE `42P17` and says which record the event does not have. A trigger
for several events is refused when any of them lacks the record.

Tests: `tests/trigger_record_semantics.rs`, `tests/review_triggers.rs`.
