**`SELECT ... FROM (SELECT ...) a WHERE a.x IN (SELECT ...)` no longer fails.**

A derived table (or a view or dictionary alias used under an alias) whose outer query tested
`a.x IN (subquery)` or `a.x NOT IN (subquery)` failed with "Column 'a.x' not found in schema",
because the filter was moved below the derived table, where the alias names nothing. Such a
filter now stays above the derived table.

Tests: `tests/review_dict_core.rs`.
