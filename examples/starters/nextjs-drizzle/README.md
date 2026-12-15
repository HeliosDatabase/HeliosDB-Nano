# Next.js / TypeScript + Drizzle ORM Starter

Connect Drizzle ORM (or Prisma) directly to HeliosDB-Nano over standard PostgreSQL v3 wire (`port 5432`) in one Docker command.

## 1. Start HeliosDB-Nano

```bash
docker compose up -d
```

Or run the native binary locally with zero Docker:

```bash
curl -fsSL https://raw.githubusercontent.com/HeliosDatabase/HeliosDB-Nano/main/scripts/install.sh | sh
heliosdb-nano start --data-dir ./helios-data --profile oltp
```

## 2. Install Dependencies & Set `DATABASE_URL`

```bash
npm install drizzle-orm pg
npm install -D @types/pg tsx
export DATABASE_URL="postgresql://postgres:change-me@127.0.0.1:5432/heliosdb"
```

*(Note: when connecting to the default Docker setup with TLS enabled, add `?sslmode=no-verify` or keep `HELIOSDB_TLS: "off"` in `docker-compose.yml` for local-only development.)*

## 3. Files Included

- [`docker-compose.yml`](docker-compose.yml) — single-node `ghcr.io/heliosdatabase/heliosdb-nano:latest` with `--profile oltp` and persistent volume.
- [`schema.ts`](schema.ts) — Drizzle table definition with `uuid` primary keys and timestamps.
- [`db.ts`](db.ts) — Drizzle client initialization + CRUD smoke check.
