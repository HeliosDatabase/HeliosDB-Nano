### Changed

- **`SERIALIZABLE` isolation enforced by default (`storage.serializable_policy = "enforce"`)**:
  `SERIALIZABLE` transactions now track read predicates, exact row IDs, foreign-key parent existence probes, and conflict-target probes, validating in commit order via converge-then-stamp backward validation and aborting read-write dependency cycles with SQLSTATE `40001` (`1213`/`40001` on the MySQL wire, `409 Conflict` with `"retryable": true` over HTTP, and `retryable: yes` in the shell). `READ ONLY` `SERIALIZABLE` transactions serve from a consistent snapshot with zero tracking overhead and refuse writes with SQLSTATE `25006`.
- **Snapshot-validated ART index probes at `REPEATABLE READ` and `SERIALIZABLE`**:
  Point, `IN`-list, and range predicates inside `REPEATABLE READ` and `SERIALIZABLE` transactions now probe ART indexes directly and reconstruct exact snapshot visibility via the committed write log instead of falling back to full table scans.
- **Statement-level snapshot visibility (`StatementView`)**:
  DML queries, self-referencing subqueries, `INSERT ... SELECT`, and `BEFORE ROW` trigger invocations evaluate their query portion against the statement-start snapshot without observing the statement's own in-flight row changes.
- **Dynamic transaction isolation and MySQL `REPEATABLE-READ` default**:
  `BEGIN ISOLATION LEVEL` is non-sticky, `SET TRANSACTION` enforces PostgreSQL's before-first-query rule (`25001`), `SHOW transaction_isolation` / `current_setting('transaction_isolation')` dynamically reflect the active or session-default level, and MySQL wire sessions now default to true `REPEATABLE READ` snapshot isolation.
