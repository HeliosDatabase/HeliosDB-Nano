# HTTP Wire-Compatibility Protocols

HeliosDB-Nano exposes four additive HTTP protocol surfaces over its shared storage engine, MVCC transaction layer, copy-on-write branching, row-level security (RLS), vector/HNSW indexes, and BM25 search — with zero changes to the PostgreSQL or MySQL wire hot paths.

All four surfaces follow three shared rules:

- **Pragmatic 80/20 scope with fail-closed `501`**: Common developer operations are implemented against real Nano tables and transactions; unsupported operations return explicit HTTP `501 Not Implemented` (or `HRANA_UNSUPPORTED` in Hrana streams) rather than silent stubs.
- **Per-request branch isolation**: Pass `X-Helios-Branch: <name>` (or `X-HeliosDB-Branch: <name>`) to target any active branch concurrently without mutating global server state.
- **Single-engine interoperability**: Backing tables live inside Nano's ACID RocksDB store (with AES-256-GCM TDE when configured) and remain directly queryable and JOINable over PostgreSQL wire, MySQL wire, and SQL HTTP APIs.

> **Browser CORS & Daemon Auth**: The HTTP listener allows protocol headers (`Authorization`, `X-HeliosDB-Authorization`, `Content-Type`, `Accept`, `apikey`, `x-api-key`, `api-key`, `X-Amz-Target`, `X-Amz-Date`, `X-Amz-Security-Token`, `X-Helios-Branch`, `X-HeliosDB-Branch`, `X-Pinecone-Index`, `X-Pinecone-Api-Version`). In daemon mode with `--auth` enabled, pass wire credentials via `Authorization: Basic ...` or `X-HeliosDB-Authorization: Basic ...`.

---

## 1. Pinecone HTTP API

Drop-in local persistent endpoint backed by real SQL tables (`pinecone_<sanitized_name>`) with HNSW vector indexes (`persistent = true` on disk-backed databases, in-memory HNSW otherwise) and optional BM25 hybrid ranking.

### Control Plane
- `GET /indexes` — list indexes
- `POST /indexes` — create dense index (`cosine`, `dotproduct`, `euclidean`, dims `1..=16384`, `deletion_protection`, `tags`, `spec`); returns `sql_table` for direct SQL JOINs
- `GET /indexes/:index_name` — describe index
- `PATCH /indexes/:index_name` — update `deletion_protection` and `tags`
- `DELETE /indexes/:index_name` — delete index (refuses `400` when `deletion_protection == "enabled"`)

### Data Plane
Available both under `/indexes/:index_name/...` and at root (`/vectors/...`, `/query`, `/describe_index_stats`) resolving the target index via `X-Pinecone-Index`, `?index=<name>`, or the sole existing index:

- `POST .../vectors/upsert` — batch upsert with dense `values`, optional `sparseValues`, `metadata`, and `namespace`
- `POST .../query` — dense `vector`, query-by-`id`, `sparseVector`, metadata `filter` (`$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$and`, `$or`), `topK`, `includeValues`, `includeMetadata`, and optional Nano hybrid BM25 extension (`hybridText`, `alpha`)
- `GET .../vectors/fetch?ids=a&ids=b&namespace=...` — batch fetch supporting repeated `ids` query parameters
- `POST .../vectors/update` — update `values`, `sparseValues`, and shallow-merge `setMetadata`
- `POST .../vectors/delete` — delete by `ids`, `filter`, or `deleteAll: true`
- `GET .../vectors/list?prefix=...&limit=...&paginationToken=...&namespace=...` — prefix-filtered paginated ID listing
- `POST|GET .../describe_index_stats` — per-namespace `vectorCount`, `dimension`, and `totalVectorCount` (with optional `filter`)

### Fail-Closed (`501 Not Implemented`)
- `/collections`, `/collections/*`
- `/bulk/imports`, `/bulk/imports/*`
- `/assistants`, `/assistants/*`
- Sparse-only index creation (`vector_type: "sparse"`)
- Pod replica scaling via `PATCH /indexes/:index_name` with `spec.pod`

---

## 2. libSQL / Hrana HTTP Pipeline (`/v2` and `/v3`)

- `GET /v2`, `GET /v3` — server version and advertised protocols (`["hrana2", "hrana3"]`)
- `POST /v2/pipeline`, `POST /v3/pipeline` — executes `execute`, `batch` (with `ok`/`error`/`not`/`and`/`or`/`is_autocommit` step conditions), `sequence`, `describe`, `store_sql`, `close_sql`, `get_autocommit`, and `close`
- Stateful rotated single-use `baton` sessions for multi-round-trip transactions (cross-role hijack returns `403`; replay returns `400`)
- Supports positional (`?`, `?1`, `$1`) and named (`:name`, `@name`, `$name`) arguments with repeated named-parameter slot reuse
- Returns `last_insert_rowid` (stringified integer on `INSERT`), `affected_row_count`, `rows_read`, `rows_written`, and `replication_index`
- `describe` parses positional/named placeholders, skips literals/comments, and marks `PRAGMA` statements `is_readonly: true`
- SQLite compatibility helpers available on SQL paths: `INTEGER PRIMARY KEY AUTOINCREMENT`, `INSERT OR REPLACE` / `INSERT OR IGNORE`, `PRAGMA table_info(...)`, `last_insert_rowid()`, `typeof(x)`, `json_extract(doc, '$.path')`, and `DATETIME('now', '+/-N unit')`
- Concurrent HTTP writers run in parallel against Nano's MVCC engine (no SQLite single-writer lock)

### Fail-Closed (`HRANA_UNSUPPORTED`)
- `open_cursor`, `fetch_cursor`, `close_cursor` stream requests return a structured `HRANA_UNSUPPORTED` stream error.

---

## 3. DynamoDB HTTP JSON API

Dispatches on `X-Amz-Target: DynamoDB_20120810.<Action>` over `POST /` (coexisting with `GET /` health check), `POST /dynamodb`, and `POST /dynamodb/v1`. Accepts `Content-Type: application/x-amz-json-1.0` and `application/json`.

### Supported Actions (16)
- Table DDL: `CreateTable`, `DeleteTable`, `DescribeTable`, `ListTables` (`ExclusiveStartTableName`, `Limit`)
- Item CRUD: `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem` (`ReturnValues`: `NONE`, `ALL_OLD`, `ALL_NEW`, `UPDATED_OLD`, `UPDATED_NEW`)
- Batch: `BatchGetItem`, `BatchWriteItem`
- Queries: `Query` (base table + GSI/LSI `IndexName`, `KeyConditionExpression`, `FilterExpression`, `ProjectionExpression`, `ScanIndexForward`, `Limit`, `ExclusiveStartKey`, `Select: COUNT`), `Scan`
- Transactions: `TransactWriteItems` (`Put`, `Update`, `Delete`, `ConditionCheck` inside a real ACID MVCC transaction with atomic rollback and `CancellationReasons`), `TransactGetItems`
- TTL: `UpdateTimeToLive`, `DescribeTimeToLive` (expired items filtered on reads and `_ttl_epoch` backfilled for SQL visibility)

### Expressions & Types
- Condition/filter/key expressions: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `AND`, `OR`, `NOT`, `attribute_exists`, `attribute_not_exists`, `attribute_type`, `begins_with`, `contains`, `size`
- Update expressions: `SET`, `REMOVE`, `ADD`, `DELETE`, `if_not_exists`, `list_append`, `+`, `-`
- Exact decimal arithmetic and comparisons for `{"N": "..."}` via `rust_decimal::Decimal`
- Backing SQL tables keep safe `TableName` values verbatim (e.g., `SELECT * FROM "Orders"`) and expose `_ddb_key`, key columns, `_item` (`JSONB`), and `_ttl_epoch`

### Fail-Closed (`501 Not Implemented`)
- Any unsupported `X-Amz-Target` action returns HTTP `501` with `com.amazonaws.dynamodb.v20120810#UnsupportedOperationException`.

---

## 4. GraphQL (`/graphql/v1`)

Live `Catalog`-reflected schema over user tables (internal `_hdb_*`, `_auth_*`, `hdb_app.*`, `pg_*`, and `information_schema.*` relations are hidden):

- `POST /graphql/v1` — queries and mutations (`query`, `operationName`, `variables`)
- `GET /graphql/v1` — read-only queries (mutations return `405 Method Not Allowed`)
- Introspection: `__typename`, `__schema`, `__type(name: "...")`
- Root query fields per table `t`:
  - `t(where, order_by, limit, offset, after, near, search)`
    - `where`: `_eq`, `_neq`, `_gt`, `_gte`, `_lt`, `_lte`, `_in`, `_nin`, `_like`, `_ilike`, `_is_null`, `_and`, `_or`, `_not`
    - `order_by`: `{ col: asc | desc }` or list form
    - `after`: base64-encoded PK keyset cursor (`pk > $N ORDER BY pk ASC`)
    - `near`: `{ column, vector, metric?: "cosine" | "l2" | "dot" }` vector kNN ordering
    - `search`: `{ column, query }` BM25 full-text ranking
  - `t_by_pk(...)` — primary-key point lookup
  - `t_aggregate(where)` — `{ aggregate { count } }`
- Bidirectional FK relations: outgoing single-column FKs resolve as nested parent objects; incoming FKs resolve as filterable child lists
- Root mutation fields per table `t`: `insert_t`, `insert_t_one`, `update_t`, `update_t_by_pk`, `delete_t`, `delete_t_by_pk`
- Document features: aliases, variable definitions with defaults, named and inline fragments, `@include(if: ...)`, `@skip(if: ...)`
- Security: row-level security policies apply to the user of a JWT, also beside a Basic account; `owner_id`/`user_id` scoping applies on top; `service_role` keys and requests without a token are held to their account. `GRANT`s are checked for a Basic account that is a catalog role, for the role of a JWT without an account, and with `[api] enforce_token_roles` for the role of every JWT ([which rows a request reaches](guides/baas.md#which-rows-a-request-reaches))

### Fail-Closed (`501 Not Implemented`)
- `subscription` operations return HTTP `501` with a GraphQL `errors` array (use `/realtime/v1/websocket` for realtime subscriptions).
