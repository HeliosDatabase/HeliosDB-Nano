# Single-Binary BaaS Starter (Auth + PostgREST + RPC + Realtime)

Run **JWT Auth (`/auth/v1`)**, **PostgREST CRUD (`/rest/v1`)**, **SQL RPC (`/rest/v1/rpc/:fn`)**, **Row-Level Security**, and **Realtime WebSockets (`/realtime/v1/websocket`)** inside **one HeliosDB-Nano process** (`port 8080`).

## 1. Set a Persistent JWT Secret (`heliosdb.toml`)

Do **not** commit production secrets. Generate your own 64-char hex key before deploying:

```bash
openssl rand -hex 32
```

Put it in [`heliosdb.toml`](heliosdb.toml) under `[api]`:

```toml
profile = "oltp"

[api]
jwt_secret = "replace-with-your-own-64-hex-char-secret"
```

## 2. Start HeliosDB-Nano (Loopback BaaS + PG Wire)

> **HTTP Security Model:** HeliosDB-Nano binds `--http-listen` to `127.0.0.1:8080` by default and refuses authenticated HTTP over unencrypted non-loopback binds. For local development, run the native binary on localhost (below) or Linux `docker compose up -d` (`network_mode: host`), and terminate TLS with Caddy/Nginx when exposing remotely ([BaaS Guide](../../../docs/guides/baas.md)).

```bash
heliosdb-nano start --data-dir ./helios-baas-data --config ./heliosdb.toml
```

Create a table and an RPC function via `heliosdb-nano sql` (or `psql`):

```sql
CREATE TABLE IF NOT EXISTS notes (
  id SERIAL PRIMARY KEY,
  title TEXT NOT NULL,
  done BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE OR REPLACE FUNCTION open_note_count()
RETURNS BIGINT AS $$
  SELECT COUNT(*) FROM notes WHERE done = FALSE
$$ LANGUAGE sql;
```

## 3. Run the Zero-Dependency Node 20+ Demo

```bash
node app.mjs
```

[`app.mjs`](app.mjs) signs up a user on `POST /auth/v1/signup`, inserts and queries rows on `/rest/v1/notes`, calls `POST /rest/v1/rpc/open_note_count`, and connects to Swagger UI at `http://127.0.0.1:8080/docs`.
