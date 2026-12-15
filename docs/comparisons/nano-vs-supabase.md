# HeliosDB-Nano vs. Supabase (Self-Hosted & Cloud)

> **TL;DR:** Pick **HeliosDB-Nano** when you want a **single `~71 MB` self-hosted binary** (or container) bundling Postgres wire + JWT Auth (`/auth/v1`) + PostgREST CRUD/RPC (`/rest/v1`) + Realtime WebSockets + native `0 B`-RAM PQ vectors + `0.45 ms` database branching with zero microservice sprawl. Pick **Supabase** when you want a hosted cloud control plane, Edge Functions, S3 object storage UI, or a Studio dashboard.

---

## Side-by-Side Comparison

| Capability | HeliosDB-Nano (`v5.2.1`) | Self-Hosted Supabase | Managed Supabase Cloud |
|---|---|---|---|
| **Runtime Footprint** | **1 binary (`~71 MB`) / 1 container** | ~10–14 Docker containers (Postgres, Kong, GoTrue, PostgREST, Realtime, Storage, Meta, Studio…) | Managed SaaS |
| **PostgreSQL Wire + Drivers** | Yes (`:5432`, `psql`, Prisma, Drizzle, `psycopg`) | Yes (`Postgres` + Supavisor) | Yes |
| **MySQL Wire Protocol** | **Built-in** (`--mysql`, `:3306`, shared ACID data) | No | No |
| **JWT Auth (`/auth/v1`)** | **Built-in** (`/auth/v1/signup`, Google OAuth redirect, RLS claim injection) | GoTrue container | Managed GoTrue |
| **PostgREST & RPC (`/rest/v1`)** | **Built-in** (`/rest/v1`, `/rest/v1/rpc/:fn`, Swagger `/docs`) | PostgREST container | Managed PostgREST |
| **Realtime WebSockets** | **Built-in** (`/realtime/v1/websocket`) | Separate Elixir Realtime container | Managed Realtime |
| **Row-Level Security (`CREATE POLICY`)** | **Built-in** (enforced across REST, RPC & wire roles) | Postgres RLS | Postgres RLS |
| **Vector Search (`HNSW` + PQ)** | **Native PQ-HNSW** (`0 B` pinned index RAM, `32×`–`192×` code savings) | `pgvector` extension (RAM HNSW) | `pgvector` extension |
| **Full-Text Search** | **Native BM25** (`tsvector`, `ts_rank_cd`) | Postgres GIN `tsvector` | Postgres GIN `tsvector` |
| **Database Branching** | **`~0.45 ms` `O(1)`** inside the same server (**`0%` main tax**, 5 modes, 3-way SQL `MERGE`) | Manual DB/compose clones | Cloud Git-integrated branches (paid add-on, VM spin-up) |
| **OLTP Durability & Speed** | `durable_commit = on` default; **`8.25×` tuned PG 18.4** at `c=128` TPC-B ([`RELEASE_5_2_1.md`](../benchmarks/RELEASE_5_2_1.md)) | Standard PostgreSQL + WAL sync | Standard PostgreSQL |
| **MCP / AI Agent Ready** | **Built-in** 18-tool role-governed MCP server + `profile = "agent"` | External MCP server | Hosted MCP + Assistant |
| **Studio UI / S3 Storage / Edge Functions** | CLI/REPL + Swagger `/docs` only *(no built-in Studio UI, S3 bucket server, or Deno Edge Runtime)* | **Included** | **Included** |
| **License** | Apache-2.0 | Apache-2.0 / MIT / PostgreSQL | Proprietary SaaS |

---

## When to Choose HeliosDB-Nano Over Supabase

1. **You want self-hosted or air-gapped deployments without 12 Docker services:** On VPS, Kubernetes sidecars, customer on-prem appliances, or desktop/edge hardware, running one ~71 MB binary replaces Postgres + GoTrue + PostgREST + Kong + Realtime.
2. **You are building multi-agent / AI workflows that need fast isolated branches:** Fork `CREATE EPHEMERAL BRANCH` per user/agent session in `0.45 ms` on the exact same instance, run BaaS/SQL mutations, and discard without paying cloud branch VM costs.
3. **You hit `pgvector` memory limits:** Persistent RocksDB PQ-HNSW serves vector k-NN with `0 B` pinned index RAM alongside BM25 hybrid scoring ([Persistent Vector Guide](../guides/vector_persistent_indexes.md)).

## When to Choose Supabase Instead

- You want **zero infrastructure ops**, a hosted web SQL/table **Studio dashboard**, **S3-backed file storage**, or **Deno Edge Functions** running close to your users.
- You rely heavily on specialized Postgres extensions like `PostGIS`, `pg_cron`, or `TimescaleDB`.

## Zero-Friction Migration & Quick Test

Standard Postgres ORMs (`Drizzle`, `Prisma`) connect directly to `:5432`, and BaaS HTTP routes run on `:8080` ([BaaS Guide](../guides/baas.md) · [`baas-rest-auth` starter](../../examples/starters/baas-rest-auth/README.md)). See also [Nano vs. PostgreSQL + pgvector](nano-vs-postgresql-pgvector.md) and [Branching Comparison](../guides/branching-comparison.md).
