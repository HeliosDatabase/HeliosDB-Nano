**Added Hrana / libSQL HTTP SQL pipeline endpoint (`/v2` and `/v2/pipeline`)**

Added `GET /v2` and `POST /v2/pipeline` implementing the Hrana v2/v3 HTTP SQL pipeline protocol (`execute`, `batch` with conditional steps, `sequence`, `describe`, `store_sql`, `close_sql`, `get_autocommit`, and `close`), positional and named arguments, single-use rotated stream batons for interactive transactions, and full role grant, RLS, and audit enforcement.

Tests: `tests/libsql_hrana_pipeline.rs`.
