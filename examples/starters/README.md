# HeliosDB-Nano Zero-Friction Starters

Copy-paste starter templates for AI app builders (**Next.js / Drizzle**, **Supabase-style REST/Auth BaaS**, **Autonomous Agent Branch Sandboxes**, and **FastAPI Hybrid Vector + BM25 RAG**).

| Starter | Stack | Highlights | Path |
|---|---|---|---|
| **Next.js / TypeScript + Drizzle ORM** | TypeScript, Drizzle ORM, `pg` | 1-command GHCR Docker + standard `DATABASE_URL` PostgreSQL wire | [`nextjs-drizzle/`](nextjs-drizzle/README.md) |
| **Single-Binary BaaS (Auth + REST + RPC + Realtime)** | Node 20+ native `fetch`, JWT Auth, PostgREST, RLS | Replaces GoTrue + PostgREST + Realtime with 1 process on `:8080` | [`baas-rest-auth/`](baas-rest-auth/README.md) |
| **AI Agent Fork-Test-Discard Sandbox** | Python `psycopg` + SQL Branches / MCP | `0.45 ms` `EPHEMERAL` branches, zero `main` OLTP slowdown, `hdb_branch_diff`, 3-way `MERGE` | [`ai-agent-branch-sandbox/`](ai-agent-branch-sandbox/README.md) |
| **FastAPI Hybrid Vector + BM25 RAG** | Python, FastAPI, `psycopg` | Persistent PQ-HNSW (`0 B` RAM) + BM25 (`tsvector` / `ts_rank_cd`) in 1 SQL query | [`fastapi-hybrid-rag/`](fastapi-hybrid-rag/README.md) |
