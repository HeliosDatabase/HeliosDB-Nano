# Agentic SQL Positioning

HeliosDB-Nano is an Apache-2.0, wire-compatible agentic SQL database: existing
PostgreSQL/MySQL tools keep working, while agent workflows can use vectors,
full-text search, code-graph, graph-RAG, branches, and time-travel without
adopting a new query language.

Model-backed SQL functions and preview-only optimizer helpers operate over
configured `[ai]` providers (none built in by default):

```sql
SELECT embed('query text');
SELECT generate('summarize this row', '{"provider":"default"}'::jsonb);
SELECT * FROM hdb_hybrid_search('docs', 'body', 'embedding', 'query text', 10);
SELECT heliosdb_self_drive_plan(
  'SELECT * FROM events WHERE tenant_id = 42'
);
```

When no `[ai]` provider is configured, `embed()`, `generate()`, and semantic /
hybrid text search fail explicitly (`SQLSTATE 0A000`) naming `[ai] default_embedding`
or `[ai] default_chat` rather than returning synthetic or arithmetic responses.

`heliosdb_self_drive_plan` is preview-only: it returns index recommendations and
the safe loop Nano is designed for: create a branch, apply candidate changes
there, benchmark against main, and promote only after measured improvement.
It does not mutate production data automatically.

Multi-model behavior is exposed as access patterns over SQL tables rather than
a lock-in data model: JSONB for documents, edge tables and graph-RAG tables for
relationships, HNSW/BM25 for retrieval, and MCP/REST surfaces for agents.
