**Date and time fields of `NEW` and `OLD` keep their type inside a trigger function.**

What was wrong: a trigger function that did arithmetic or a comparison on a `TIMESTAMP`, `TIMESTAMPTZ`, `DATE` or
`TIME` field (`NEW.due := NEW.created + INTERVAL '1 day'`) failed the statement with "Cannot add String and
Interval", because the field was handed to the function as plain text.

What happens now: the field is handed over as a value of its own type, so interval arithmetic and comparisons with
dates, times and `now()` work as in PostgreSQL.

Tests: `tests/trigger_record_semantics.rs`, `tests/review_triggers.rs`.
