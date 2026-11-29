**`performance.query_timeout_secs` now sets the default statement timeout, and `server.oracle_port` is removed.**

`performance.query_timeout_secs` loaded without effect, and `server.oracle_port` named a listener that does not exist. Now `query_timeout_secs` (unset by default, meaning unlimited) bounds a statement when neither `SET statement_timeout` nor `storage.statement_timeout_ms` is set. A file that still has `server.oracle_port` gets the unknown-key warning (an error under `--strict-config`).

Test: `tests/runtime_config_keys.rs`.
