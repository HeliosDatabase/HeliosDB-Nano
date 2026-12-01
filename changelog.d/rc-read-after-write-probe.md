### Fixed

- **O(1) Read-after-Write index probing under `READ COMMITTED`**: Statement-fresh `READ COMMITTED` transactions with staged writes now probe ART point, `IN`, and range indexes via `probe_rows_statement_fresh` and merge staged write-set/insert-log entries directly instead of falling back to full-table scans (`txn_base_tuples`), under both `time_travel_enabled = true` and `false`.
- **Updated `config.example.toml` isolation documentation**: Replaced stale snapshot-only `SERIALIZABLE` comments and updated the example default `serializable_policy` to `"enforce"`.
- **Single-pass config warning emission at startup**: Updated `configured_runtime_worker_threads` to inspect `performance.worker_threads` via `Config::load_report` so stray-key warnings are logged once rather than twice.
