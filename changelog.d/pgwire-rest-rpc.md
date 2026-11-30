**`POST /rest/v1/rpc/:function` and `GET /rest/v1/rpc/:function` invoke routines as the request role, and `POST /v1/databases/:name/query` returns real column names and types.**

`/rest/v1/rpc/:function` previously answered `501 Not Implemented`, and HTTP SQL query responses labelled result columns `"column_0"`, `"column_1"`, … with empty column metadata on zero-row results.

`POST /rest/v1/rpc/:function` and `GET /rest/v1/rpc/:function` now resolve named JSON body or query-string arguments (`fn_name(arg := val, ...)`), bind a database session for the authenticated request role (`GET` runs in a read-only transaction and refuses `PROCEDURE` calls with `405 Method Not Allowed`), enforce `EXECUTE` grants, caller's-rights table privileges, and row-level security policies, and return JSON scalars or row arrays. `POST /v1/databases/:name/query` (alongside `/v1/branches/:name/query`) now populates `columns`, `column_types`, and row object keys from the query's result `Schema` even when zero rows match, and HTTP query, execute, and RPC handlers record entries to the audit sink when audit logging is enabled.

Tests: `tests/rest5_rpc_and_query.rs`, `tests/feature_truth_rest.rs`.
