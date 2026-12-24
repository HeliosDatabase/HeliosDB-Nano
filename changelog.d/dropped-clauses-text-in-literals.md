### Fixed

- Text in a literal, a dollar-quoted text or a function's body is no longer
  changed when it looks like SQL that the server rewrites before it reads a
  statement. `'please select from the menu'` was stored as `'please select 1
  from the menu'` over the PostgreSQL protocol, and `'function is SECURITY
  DEFINER now'` as `'function is now'`.
- Characters outside ASCII in `E'…'` literals are kept: `E'José'` was stored as
  `E'JosÃ©'`. A plain `'…'` literal that itself reads `Ã©` is kept as well.
  Views and row-level security policies that were created with such letters in
  a literal may still hold the changed text; create them again to repair them.
- `CREATE INDEX … (a) USING btree WHERE …` no longer leaves out the `WHERE`,
  and a second statement after such a `CREATE INDEX` in the same text is run.
- `SELECT FROM t`, the query without columns, is read on every interface, not
  only over the PostgreSQL protocol.
