### Added

- **Full-text boolean, phrase, prefix, and weighted ranking (`to_tsquery`, `phraseto_tsquery`, `plainto_tsquery`, `websearch_to_tsquery`, `setweight`, `ts_rank`)**: `@@` and `ts_rank` now evaluate `&`, `|`, `!`, parentheses, `:*` prefix terms, and `<->` / `<N>` phrase proximity operators, plus `{D, C, B, A}` weight arrays and length normalization flags (`1`, `2`, `32`).
- **SQLite `STRFTIME` and `JULIANDAY` scalar functions**: Added SQLite-compatible `STRFTIME(format [, timestring, modifiers...])` and `JULIANDAY([timestring, modifiers...])` supporting ISO-8601 timestamps, `'now'`, `'unixepoch'`, `'start of day/month/year'`, and relative duration modifiers.

### Fixed

- **DML commit watermark and schema-generation preservation**: `DdlJournal::settle_commit` no longer bumps `schema_generation` or clears per-table write watermarks when a transaction commits without staged DDL statements, keeping Read Committed ANN kNN and snapshot-freshness fast paths active.
- **Group-commit WAL drop synchronization and minimal `embedded` library build**: Eliminated a lost-wakeup race in `WriteAheadLog::drop`, resolved `psql` `\d` partition catalog queries through deterministic `pg_class.oid` mappings, and gated `ha-tier1` symbols cleanly under `--no-default-features --features embedded`.
