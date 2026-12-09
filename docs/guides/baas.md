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

# 3. PostgREST CRUD (JWT RLS enforced automatically via claims)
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

Row-Level Security (`CREATE POLICY`) policies apply automatically on REST and RPC endpoints using claims from the verified JWT. See also [vs-supabase](https://heliosdb.com/vs-supabase.html).

## HTTP API Authentication & Network Exposure

The HTTP listener serves both the BaaS surface and `POST /v1/branches/main/query` (SQL execution), sharing the PostgreSQL wire `AuthManager` so user credentials can never diverge between wire and HTTP:

- **Loopback default bind:** `--http-listen` defaults to `127.0.0.1` and does **not** inherit `--listen`; binding `--listen 0.0.0.0` for Postgres never silently exposes HTTP. Pass `--http-listen 0.0.0.0` only when intentional.
- **Outer Basic auth when wire auth is enabled:** With `--auth password|md5|scram-sha-256` (or `--auth trust --password …`, which guards HTTP while leaving wire open), every route except `/health` and CORS preflight requires `Authorization: Basic <base64(user:password)>`. Unknown usernames fail closed. `/health` returns `{"status":"ok"}` only and never leaks version or branch names.
- **Dual auth header for BaaS apps:** Requests carrying both outer DB Basic auth and an application JWT send `X-HeliosDB-Authorization: Basic <base64(user:password)>` alongside `Authorization: Bearer <app-jwt>`. When present, `X-HeliosDB-Authorization` is authoritative and never falls back on invalid credentials. MCP bearer tokens stay scoped to `/mcp`.
- **Non-loopback plaintext refusal:** Authenticated HTTP over a non-loopback plaintext bind is refused at startup (`--allow-insecure-http` applies only to `trust` mode). Note that `--tls-cert` secures the wire listener, not the Axum HTTP port — terminate TLS in front (e.g., reverse proxy) when exposing HTTP remotely.
- **Brute-force rate limiting (failed attempts only):** Per peer, `--auth` failures are capped by `[api] http_auth_max_failures` (default `10`) within `http_auth_failure_window_secs` (default `60`); exceeding the threshold returns HTTP `429` with `Retry-After`. Concurrent verifications (`http_auth_max_in_flight`, default `64`) and tracked peer map size (`http_auth_max_tracked_peers`, default `4096`) prevent DoS; all four settings reject `0` at startup.
