### Fixed

- **`TRUNCATE … RESTART IDENTITY` could make later inserts overwrite rows.** The statement reset
  the table's internal row counter at once: a `ROLLBACK` did not bring it back, a failed statement
  left it reset, and on a branch it was reset for `main` too, just as a restart on `main` reset it
  for every older branch. The next inserts then replaced rows that were still there, without an
  error, or failed with a duplicate key. This affected every table with an integer primary key or
  an identity column. Rows lost this way are not restored by the upgrade.
- **The restart of `SERIAL`, `IDENTITY` and integer primary keys is now part of its transaction.**
  `ROLLBACK`, `ROLLBACK TO SAVEPOINT` and a failed statement undo it, as in PostgreSQL. Rows
  inserted after the `TRUNCATE` in the same transaction are numbered from 1.
- **The restart of these keys holds for the branch it ran on.** They begin at 1 there, and `main`
  and the other branches go on with theirs. A branch that was made before a restart on `main` may
  leave a gap in its generated keys.
- **Not changed: a named sequence that a column default calls `nextval` on.** It starts over at
  once and for all branches, and a `ROLLBACK` does not undo that, unlike in PostgreSQL. No row is
  overwritten, but the next inserts can fail with a duplicate key until the sequence has passed the
  keys that are there. Use `setval` to move it past them, or a plain `TRUNCATE` to leave it alone.
- **Going back to 5.5.0:** 5.5.0 does not know the new start of a numbering, so the generated keys of
  a table that was restarted under 5.5.1 continue at a higher number there. After the next upgrade
  its inserts can fail with a duplicate key until `setval` has moved its sequence past `MAX(id)`.
  No row is overwritten.
