### Fixed

- **`TRUNCATE … RESTART IDENTITY` could make later inserts overwrite rows.** The statement reset
  the table's internal row counter at once: a `ROLLBACK` did not bring it back, a failed statement
  left it reset, and on a branch it was reset for `main` too, just as a restart on `main` reset it
  for every older branch. The next inserts then replaced rows that were still there, without an
  error, or failed with a duplicate key. This affected every table with an integer primary key or
  an identity column. Rows lost this way are not restored by the upgrade.
- **The restart is now part of its transaction.** `ROLLBACK`, `ROLLBACK TO SAVEPOINT` and a failed
  statement undo it, as in PostgreSQL, also for a sequence that a column default draws from. Rows
  inserted after the `TRUNCATE` in the same transaction are numbered from 1.
- **The restart holds for the branch it ran on.** Its generated keys begin at 1 there, and `main`
  and the other branches go on with theirs. A branch that was made before a restart on `main` may
  leave a gap in its generated keys. On a branch, `TRUNCATE … RESTART IDENTITY` of a table with a
  default that calls `nextval` is refused (`0A000`), because all branches share that sequence.
