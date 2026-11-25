**An UPDATE with bound parameters (`execute_params` and the extended protocol) reads every `SET` expression from the row as it was before the statement.**

What was wrong: with two assignments, the second one saw the first one's new value: `UPDATE t SET a = a + 1, b = a`
gave `b` the new `a`. The text statement family already followed PostgreSQL. It also made a generated column
that reads a column the same UPDATE changes go stale on that path.

What happens now: both families give `b` the old `a`, and the generated column follows.

Tests: `tests/generated_columns_stored.rs`.
