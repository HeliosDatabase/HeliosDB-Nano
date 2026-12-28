# Security, TLS, Authentication, and RLS Scope

This guide documents the exact security guarantees, startup fail-closed guards,
and protocol-level caveats in HeliosDB-Nano (`v5.3.1`).

## 1. TLS Posture & `--require-tls` (`--tls-require`, Issue #53)

| Listener | Transport TLS | Enforcement with `--require-tls` / `--tls-require` |
|---|---|---|
| PostgreSQL TCP (`--listen`, `--port`) | `rustls` (`--tls-cert`, `--tls-key`, optional PQ `X25519MLKEM768`) | Sets `SslMode::Require`; startup fails unless both `--tls-cert` and `--tls-key` are supplied, and plaintext clients are rejected. |
| PostgreSQL Unix socket | Local OS peer socket (`chmod 0600` admin socket) | Remains plaintext local IPC (protected by filesystem/peer UID permissions). |
| MySQL TCP (`--mysql`) | `rustls` (`--mysql-tls-cert`, `--mysql-tls-key`) | Configured independently via MySQL TLS flags (`MysqlSslConfig::with_require_tls`). |
| HTTP / BaaS / MCP (`--http-listen`, `--http-port`) | **No native HTTPS termination** | `http_require_tls_check` **fails closed at startup** if `--require-tls` is set and HTTP is bound to a non-loopback address (`0.0.0.0`, etc.) — even with `--allow-insecure-http`. Keep HTTP on loopback (`127.0.0.1` / `::1`) behind a local TLS-terminating reverse proxy (Nginx, Caddy, Envoy) or disable HTTP with `--http-port 0`. |

Additionally, `http_bind_safety_check` always refuses authenticated HTTP Basic over
non-loopback plaintext even without `--require-tls`.

## 2. Authentication: SCRAM-SHA-256 & MySQL `caching_sha2_password`

### PostgreSQL Wire & HTTP Basic (`AuthManager`)
- **Default (`--auth trust`)**: Loopback-only (`127.0.0.1`, `::1`, or Unix socket). Non-loopback connections fail closed unless `--allow-insecure-trust` is explicitly enabled for isolated dev.
- **Production (`--auth scram-sha-256`)**: Authenticates both the bootstrap superusers (`postgres`, `helios`) **and** non-bootstrap catalog roles (`CREATE ROLE app WITH LOGIN PASSWORD '...'`).
  - Non-bootstrap role passwords are stored as SCRAM-SHA-256 verifiers in the catalog (`role_login_credentials`) and evaluated uniformly through `SharedPasswordStore::credentials_for_scram_with`.
  - Unknown users receive a deterministic synthetic SCRAM challenge (`mock_authentication_secret`) and undergo full PBKDF2 work before failing closed, preventing account-existence timing/salt oracles.
  - HTTP Basic routes (`/v1/*`, `/rest/v1/*`, etc.) delegate directly to `AuthManager::verify_basic`, enforcing the same non-empty username requirement and per-peer rate limiting.

### MySQL Wire (`caching_sha2_password` vs `trust`)
- Under `--auth trust`, the MySQL listener accepts local logins without a password challenge (loopback-guarded unless `--allow-insecure-trust`).
- Under any non-`trust` auth (`scram-sha-256`, `password`), MySQL advertises `caching_sha2_password` and verifies both bootstrap accounts and non-bootstrap `LOGIN` roles (`role_login_credentials`) against their stored SCRAM verifiers via full authentication (cleartext over MySQL TLS / Unix socket, or RSA-OAEP encrypted over plain TCP).

## 3. Row-Level Security (RLS) Enforcement Scope

`PolicyStore::decide` (`src/rls/decide.rs`) enforces PostgreSQL-compatible RLS
(`ENABLE ROW LEVEL SECURITY`, `FORCE ROW LEVEL SECURITY`, `CREATE POLICY`, permissive OR / restrictive AND, default deny when enabled with no matching policy):

| Surface | RLS & Privilege Behavior | Caveats |
|---|---|---|
| **PG Wire & MySQL Wire** | **Enforced** for non-superuser, non-`BYPASSRLS` login roles (and table owners unless `FORCE`d). | `SUPERUSER`, `BYPASSRLS`, and bootstrap accounts (`postgres`, `helios`) are exempt per PostgreSQL semantics unless tenant RLS (`tenant_rls`) is bound. |
| **HTTP SQL & PostgREST (`/v1/branches/*/query`, `/rest/v1/*`, `/rest/v1/rpc/*`)** | **Enforced** under the authenticated Basic role; and, for a request with the JWT of an app user, under the role the token names, also beside a Basic account. A role that does not exist, is a superuser, has `BYPASSRLS` or a reserved name gets the policies for `PUBLIC` only. Grants of the token's role beside a Basic account or on `/rest/v1/:table` need `[api] enforce_token_roles` (`docs/guides/baas.md`); without a Basic account, non-`/rest/v1/:table` routes (`/graphql/v1`, `/v1/branches/*/query`, `/v2\|/v3/pipeline`, `/rest/v1/rpc/*`, `/realtime/v1/websocket`) also check `GRANT`s of an existing catalog role. | Requests on a `--auth trust` server with no Basic username run as the server bootstrap superuser account (`exempt`). |
| **GraphQL, Hrana, Pinecone, DynamoDB (`/graphql/v1`, `/v2`, `/v3`, `/indexes`, `/dynamodb`)** | **Enforced** by the same rule. | A `service_role` token and a request without a token run as the Basic account; on a `--auth trust` server with no Basic username, that account is the bootstrap superuser (`exempt`). |
| **WebSocket Realtime (`/realtime/v1/websocket`)** | **Enforced** per subscriber in `filter_event_for_subscriber` (`src/api/handlers/ws_handler.rs`) for the role of a JWT in Bearer/`apikey`/`token`, else for a Basic account that is a non-superuser catalog role. | Unauthenticated connections (when permitted), `service_role`, and Basic accounts that are superusers or no catalog role receive every event. A policy with a subquery hides the event from a filtered subscriber; physical standby `DELETE` events without pre-images are hidden when an RLS `SELECT` predicate is active. |
| **Embedded Rust/Python API & CLI REPL** | Runs with `RlsIdentity { role: None, exempt: true }` (bootstrap superuser). | Table-level RLS is bypassed unless a `TenantContext` with `tenant_rls = true` is bound or a restricted role is explicitly pinned. |
