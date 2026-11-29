**See what a branch changed, and MERGE BRANCH detects rows both sides changed (breaking: a conflicting merge is refused by default).**

What was wrong: there was no way to list what a branch changed (`pg_compare_branches` could only fail), and
`MERGE BRANCH` silently overwrote rows that the target had also changed since the fork. The
`conflict_resolution` option was refused as not implemented.

What happens now:

- `SELECT * FROM hdb_branch_diff('dev', 'main' [, 'table'])` lists every row the branch changed: the table,
  the primary key as text and as JSON, the change (`insert`, `update`, `delete`), the row at the fork point,
  the branch's row and main's row as JSON, whether it conflicts, and a note (for example for a table without
  a primary key, whose rows are compared whole). `pg_compare_branches(source, target)` is the same function.
  `hdb_branch_diff_summary('dev', 'main')` gives the counts per table: inserted, updated, deleted,
  conflicting.
- The comparison is against the fork point: a row changed only on main is kept, a row changed on both sides
  to the same value is no conflict, and a row changed on both sides differently (or deleted on one side and
  changed on the other) is a conflict.
- `MERGE BRANCH dev INTO main [WITH (strategy = 'fail' | 'source_wins' | 'target_wins', dry_run = true)]`.
  `fail` is the new default: a merge with conflicts is refused (SQLSTATE 55000) before anything is written;
  the message gives the count and the first keys. `source_wins` is the old behaviour, `target_wins` keeps
  main's row for every conflict and merges the rest. `dry_run = true` returns the diff rows and changes
  nothing. `conflict_resolution` is accepted as another name for `strategy` (`branch_wins` = `source_wins`).

Limits: conflicts are detected when the target is main, the branch was forked from main, and time travel
is on. Into another branch, or with time travel off, the default merge keeps the old behaviour, and `fail`
or `target_wins` is refused (0A000). `strategy = 'manual'` is refused (0A000).

Tests: `tests/branch_merge3_matrix.rs`.
