### Added
- Explicit row-level locking in queries (`SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`, `FOR KEY SHARE`, and `LOCK IN SHARE MODE`) with `OF <relation>`, `NOWAIT` (`SQLSTATE 55P03`), and `SKIP LOCKED` queue-claiming semantics, `READ COMMITTED` `EvalPlanQual` row re-evaluation, and `SQLSTATE 40001` conflict reporting under `REPEATABLE READ` and `SERIALIZABLE`.
