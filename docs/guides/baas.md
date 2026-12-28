# Built-in Backend-as-a-Service (BaaS)

HeliosDB-Nano embeds a self-hosted Supabase/Firebase-style backend inside the same binary: JWT Authentication (`/auth/v1`), PostgREST CRUD & SQL RPC (`/rest/v1`, `/rest/v1/rpc/:fn`), agent/document endpoints (`/v1/documents`, `/v1/agents/memory`, `/v1/chat`, `/v1/schema`), Swagger UI (`/docs`), and post-commit Realtime WebSockets (`/realtime/v1/websocket`) across all write paths.

> **Set `[api] jwt_secret` before relying on sessions.** When unset, Nano generates a fresh random 256-bit key on every startup and logs a warning — tokens signed by an earlier process stop verifying after restart. There is deliberately no shipped default secret.
>
> ```toml
> [api]
> jwt_secret = "…64 hex chars from a password manager…"
> ```

## Endpoints & Quick Examples

Endpoints are served on `--http-port` (default `8080`):

```bash
# 1. Sign up & receive an access JWT
curl -X POST http://localhost:8080/auth/v1/signup \
    -H 'Content-Type: application/json' \
    -d '{"email":"alice@example.com","password":"s3cret"}'

# 2. Google OAuth redirect
open http://localhost:8080/auth/v1/authorize?provider=google

# 3. PostgREST CRUD (a user reaches their own rows)
curl "http://localhost:8080/rest/v1/tasks?done=eq.false&order=priority.asc" \
    -H "Authorization: Bearer $JWT"

# 4. Invoke stored SQL functions / procedures via RPC (enforces caller EXECUTE privileges in v5.0.0)
curl -X POST http://localhost:8080/rest/v1/rpc/open_tasks \
    -H "Authorization: Bearer $JWT" \
    -H 'Content-Type: application/json' -d '{}'

# 5. Realtime WebSocket feed (post-commit changes across SQL, wire & REST)
wscat -c ws://localhost:8080/realtime/v1/websocket

# 6. Interactive Swagger UI
open http://localhost:8080/docs
```

See also [vs-supabase](https://heliosdb.com/vs-supabase.html).

## Which Rows a Request Reaches

**The token.** A request may carry the token of an app user in `Authorization: Bearer`, `apikey` or `x-api-key` (and in the `apikey` parameter of `/rest/v1`, or `apikey` / `token` of the WebSocket URL). Every token has to verify: one that is malformed, signed with another key, expired, or issued to a user who no longer exists is answered `401` (`"code": "PGRST301"`), also when another token of the request is good. The Bearer token names the user; without one, the API key does. `[api] anon_key` and `service_role_key` are accepted as tokens too. A request without a token is a direct client and is held to its database account.

**The owner column.** On `/rest/v1/:table` and in GraphQL a table with a column `owner_id` (else `user_id`) belongs to its owners, row by row:

| Caller | Reads and changes | Inserts |
|---|---|---|
| Token of a user | the rows whose owner is the token's `sub` | the owner is filled in; another owner is refused (`403`, `42501`) |
| Token without a user (`anon` key) | none of these rows | refused (`403`) |
| `service_role` token, or no token | every row | any owner |

A table without such a column is not divided by user, unless it has row-level security. GraphQL requests of a token whose role exists in the database, without a Basic account, are held to the grants and policies of that role instead of the owner column.

**Row-level security.** On a table with `ENABLE ROW LEVEL SECURITY` the policies apply to every request with the token of a user, by default and also when the request carries a Basic account. They come on top of the owner column. See [Policies for App Users](#policies-for-app-users).

**Documents and agent memory** (`/v1/documents`, `/v1/agents/memory`, and the documents and session a chat completion uses) follow the same table. Rows stored by an earlier version under the name of a role (`authenticated`) stay with the administrators; to hand them over to an app user, look up the user's `sub` (`id`) in `_auth_users` and update all four `hdb_app` tables in SQL:

```sql
SELECT id, email FROM _auth_users;

UPDATE hdb_app.documents       SET owner = '<user-sub>' WHERE owner = 'authenticated';
UPDATE hdb_app.document_chunks SET owner = '<user-sub>' WHERE owner = 'authenticated';
UPDATE hdb_app.agent_sessions  SET owner = '<user-sub>' WHERE owner = 'authenticated';
UPDATE hdb_app.agent_messages  SET owner = '<user-sub>' WHERE owner = 'authenticated';
```

**Tables of the server.** `_auth_*`, `_hdb_*`, `hdb_app.*`, `helios_*`, `__mv_*`, `pg_*`, `information_schema.*`, and the system dictionary views (`hdb_*`, `sqlite_*`, `heliosdb_*`, `hdb.*`, `mysql.*`, `performance_schema.*`) are answered as missing tables by `/rest/v1`, `/v1/branches/:branch/tables`, GraphQL, and the DynamoDB API, for administrators too, are left out of branch diffs, and send no realtime events. A view or materialized view that reads one of them is not served either. Use SQL for administration.

Realtime events are not filtered by the owner column: use row-level security on tables whose rows not every subscriber may see.

### Policies for App Users

The role in the token (`role`, or `sub` without one) decides which policies count. Users who sign up get the role `authenticated`, the `anon` key has the role `anon`.

| Request | Rows of a table with row-level security |
|---|---|
| Token whose role exists | what the policies for that role and for `PUBLIC` allow: `USING` for reading, updating and deleting, `WITH CHECK` for writing. The owner of the table is exempt unless `FORCE ROW LEVEL SECURITY` is set |
| Token whose role does not exist, or that names a superuser, a role with `BYPASSRLS` or a reserved name (`postgres`, `helios`, `public`) | what the policies for `PUBLIC` allow; without one, no rows |
| `service_role` token, or no token | as the Basic account of the request |

A row the policies do not let the role write is answered `403` (`42501`), and none of the rows of that request is stored. With a Basic account and a token in one request the token decides about the rows; the account still decides which endpoints and tables the request may use.

A policy sees the user through:

| Expression | Value |
|---|---|
| `current_user` | the role in the token; NULL for a superuser, a role with `BYPASSRLS` or a reserved name |
| `current_setting('request.jwt.claim.sub', true)` | the user's id, the `sub` of the token |
| `current_setting('request.jwt.claim.role', true)` | the role in the token |
| `current_setting('request.jwt.claims', true)` | all verified claims as JSON text |

```sql
CREATE ROLE authenticated;
ALTER TABLE tasks ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_tasks ON tasks TO authenticated
    USING (assignee = current_setting('request.jwt.claim.sub', true));
```

The settings come from the token; `SET` does not change them while a request has one. There are no built-in functions `auth.uid()`, `auth.role()` and `auth.jwt()`: use the settings. Outside the policy expression itself `current_user` stays the account of the request: in a column default, in a statement you send, and inside a function that a policy calls. Pass `current_user` to such a function as an argument, or let it read the settings. A policy for a role does not apply to the members of that role.

The policies apply to `/rest/v1/:table`, `/rest/v1/rpc`, GraphQL, `/v1/branches/:branch/tables/:table/data`, the `query` and `execute` endpoints, `/v2` and `/v3` pipelines, the Pinecone and DynamoDB APIs, and realtime events. Without a Basic account, non-`/rest/v1/:table` routes (`/graphql/v1`, `/v1/branches/*/query`, `/v2|/v3/pipeline`, `/rest/v1/rpc/*`, `/realtime/v1/websocket`) also check `GRANT`s of an existing catalog role. Views follow `security_invoker`; a `SECURITY DEFINER` function runs with the rows of its owner. Branch comparisons (`diff`, `patch`, `conflicts`) leave out tables whose rows a policy decides about.

They do not apply to operations that run no statement on the rows: merging and resetting a branch, and the vector stores of `/v1/vectors`. An endpoint that takes SQL runs it with the grants of the account: with a superuser account a user who may send SQL can also change the policies. Give such an application an account with few rights, or use the setting below.

### Grants for App Users

By default the grants (`GRANT`) of the role a token names do not count beside a Basic account, nor on `/rest/v1/:table`. With

```toml
[api]
enforce_token_roles = true
```

a request with a user's token runs as the role in the token (`role`, or `sub` without one) on every HTTP endpoint, instead of the listener's Basic account. The role's grants apply as well as the policies, on top of the owner column. It may use the endpoints a database role without superuser rights may use; the others answer `403`. A role that does not exist, that is a superuser, or that has a reserved name (`postgres`, `helios`, `public`) is refused with `403`. `service_role` tokens and requests without a token are not affected.

Create the roles before switching it on; users who sign up get the role `authenticated`:

```sql
CREATE ROLE anon;
CREATE ROLE authenticated;
GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO authenticated;
```

## Filters of `/rest/v1`

- Every filter counts, also two on the same column: `?id=gte.10&id=lt.20`.
- A value is read as the type of its column (`active=eq.t`, `price=in.(5.5,6)`); text that is no value of that type is answered `400` (`22P02`), a column the table does not have `400` (`42703`).
- `select`, `order`, `limit`, `offset` and the other reserved names are not columns: `order=eq.5` is answered `400`. `or=` and `and=` groups are not supported and are answered `400`.
- `PATCH` and `DELETE` need at least one filter (`400`, `21000`) and take no `limit` or `order`.

## Rows Through the Branch Data API

`POST /v1/branches/:branch/tables/:table/data` writes its `rows` as one `INSERT` statement: columns a row leaves out get their default, constraints and foreign keys apply, a column the table does not have is refused, and a refused row leaves none of the others behind.

## HTTP API Authentication & Network Exposure

The HTTP listener serves both the BaaS surface and `POST /v1/branches/main/query` (SQL execution), sharing the PostgreSQL wire `AuthManager` so user credentials can never diverge between wire and HTTP:

- **Loopback default bind:** `--http-listen` defaults to `127.0.0.1` and does **not** inherit `--listen`; binding `--listen 0.0.0.0` for Postgres never silently exposes HTTP. Pass `--http-listen 0.0.0.0` only when intentional.
- **Outer Basic auth when wire auth is enabled:** With `--auth password|md5|scram-sha-256` (or `--auth trust --password …`, which guards HTTP while leaving wire open), every route except `/health` and CORS preflight requires `Authorization: Basic <base64(user:password)>`. Unknown usernames fail closed. `/health` returns `{"status":"ok"}` only and never leaks version or branch names.
- **Dual auth header for BaaS apps:** Requests carrying both outer DB Basic auth and an application JWT send `X-HeliosDB-Authorization: Basic <base64(user:password)>` alongside `Authorization: Bearer <app-jwt>`. When present, `X-HeliosDB-Authorization` is authoritative and never falls back on invalid credentials. MCP bearer tokens stay scoped to `/mcp`.
- **Non-loopback plaintext refusal:** Authenticated HTTP over a non-loopback plaintext bind is refused at startup (`--allow-insecure-http` applies only to `trust` mode). Note that `--tls-cert` secures the wire listener, not the Axum HTTP port — terminate TLS in front (e.g., reverse proxy) when exposing HTTP remotely.
- **Brute-force rate limiting (failed attempts only):** Per peer, `--auth` failures are capped by `[api] http_auth_max_failures` (default `10`) within `http_auth_failure_window_secs` (default `60`); exceeding the threshold returns HTTP `429` with `Retry-After`. Concurrent verifications (`http_auth_max_in_flight`, default `64`) and tracked peer map size (`http_auth_max_tracked_peers`, default `4096`) prevent DoS; all four settings reject `0` at startup.
