---
name: heliosdb-nano-mcp
description: Run HeliosDB-Nano as an MCP (Model Context Protocol) server so AI agents (Claude Code, Codex CLI, MCP-aware tools) can query, write, branch, time-travel, and search via JSON-RPC 2.0. Covers stdio, HTTP, and WebSocket transports; the 18-tool catalog (12 DB-backed + 6 in-process RAG); and wiring into Claude Code via `claude mcp add`. Use this when the user wants an LLM agent to operate the database directly through tool calls instead of writing SQL.
allowed-tools: Bash(heliosdb-nano *), Bash(claude *), Read
---

# MCP Server (Model Context Protocol)

## When to use
- Expose Nano to an AI agent (Claude Code, Codex CLI) as a callable toolset.
- Replace ad-hoc shell-out-and-parse glue with structured JSON-RPC.
- Add Nano-backed retrieval to an MCP-orchestrated workflow.

## Prerequisites
- Cargo feature: **`mcp-endpoint`** required.
  ```bash
  cargo install heliosdb-nano --features mcp-endpoint
  ```
- For embedding tools: add `code-embed`. For graph traversal: add `graph-rag` (implies `code-graph`).

Verify:
```bash
heliosdb-nano mcp --help \
  && echo "mcp-endpoint: ENABLED" \
  || echo "rebuild with --features mcp-endpoint"
```
*(If `mcp` isn't a recognised subcommand on your build, the feature is off — see `Cargo.toml:189-299`.)*

## Tool catalog (18 tools)

### DB-backed (require an `EmbeddedDatabase` mounted in the server)
| Tool | Purpose |
|------|---------|
| `heliosdb_query` | Run arbitrary SQL; return rows as JSON |
| `heliosdb_schema` | Introspect table schema |
| `heliosdb_list_tables` | List user tables |
| `heliosdb_create_table` | DDL via JSON shape |
| `heliosdb_insert` | INSERT rows from JSON |
| `heliosdb_branch_create` | `CREATE DATABASE BRANCH` |
| `heliosdb_branch_list` | List branches |
| `heliosdb_branch_merge` | `MERGE BRANCH`: rows both sides changed are refused by default; `strategy` (`fail`, `source_wins`, `target_wins`) and `dry_run`; see the branches skill |
| `heliosdb_branch_diff` | What a branch changed against a target: counts per table and each changed row with its fork-point, branch and target images (read-only) |
| `heliosdb_branch_drop` | `DROP BRANCH` (refuses `main`); a session bound to the dropped branch fails closed (3D000) |
| `heliosdb_search` | Full-text search |
| `heliosdb_time_travel` | `SELECT … AS OF …` shorthand |

### In-process (process-static state — RAG/index utilities)
| Tool | Purpose | Extra feature |
|------|---------|---------------|
| `heliosdb_bm25_index` | Build BM25 index over a text column | — |
| `heliosdb_hybrid_search` | BM25 + vector reranked search | `vector-search` |
| `heliosdb_graph_add_edge` | Add a typed edge between graph nodes | `graph-rag` |
| `heliosdb_graph_traverse` | Walk the graph from a seed node | `graph-rag` |
| `heliosdb_graph_path` | Shortest-path between two nodes | `graph-rag` |
| `heliosdb_embed_and_store` | Add text to the in-process, in-memory BM25 index (no embedding, no vector store, not persisted) | `code-embed` |

## Recipes

### Recipe 1: Stand up an MCP server as an agent role (stdio transport)
An MCP server works as one database role: every tool's SQL is checked against that role's
grants and row-level security, and `current_user` is the role. There is no default role.
```sql
-- once, as an administrator (psql or the REPL):
CREATE ROLE agent LOGIN;               -- LOGIN required; not SUPERUSER
GRANT SELECT, INSERT ON notes TO agent;
```
```bash
heliosdb-nano mcp serve --data-dir ./mydata --role agent [--config heliosdb.toml]
```
The server refuses to start for a role that does not exist, has no LOGIN, or is a superuser
(unless `[mcp] allow_superuser = true`). Its log goes to stderr; stdout carries JSON-RPC only.

What a role-bound session cannot do: the branch tools, the in-process tools (BM25, hybrid
search, graph, `embed_and_store`) and `resources/*` answer `tool_unavailable` / an error,
because they work past the privilege checks. `heliosdb_list_tables` lists only tables the role
holds a privilege on; `heliosdb_schema` answers only for a table the role may read.

Policy and caps (`[mcp]` in the configuration file):
```toml
[mcp]
allow_batches = false     # one statement per heliosdb_query call
max_rows = 10000          # rows past this are cut; the answer says truncated: true
max_bytes = 8388608
max_calls = 1000          # per session
max_concurrent = 4        # per session

[mcp.role.agent]
allow = ["select", "insert"]   # statement classes: select insert update delete ddl branch

[[mcp.tokens]]            # HTTP mount: each bearer token maps to exactly one role
token_file = "/run/secrets/agent.token"
role = "agent"
```
Tool errors are an envelope: `{"error", "code", "sqlstate_class", "correlation_id"}`. A
permission failure and a missing object read the same; the full error is in the server log
under the correlation id.

### Recipe 2: Wire into Claude Code
```bash
# from the directory where you want Claude Code to find the server:
claude mcp add heliosdb -- heliosdb-nano mcp serve --data-dir ./mydata --role agent

# verify
claude mcp list
# Expect: heliosdb (running)
```
Inside any Claude Code session in this project, the 18 tools become available to the model directly.

### Recipe 3: HTTP transport (for non-stdio agents)
```bash
heliosdb-nano mcp serve \
    --data-dir ./mydata \
    --transport http \
    --listen 127.0.0.1:9000
```
Client (any HTTP-capable agent):
```bash
curl -s http://127.0.0.1:9000 -d '{
  "jsonrpc":"2.0","id":1,"method":"tools/list"
}' | jq '.result.tools[].name'
```

### Recipe 4: WebSocket transport
```bash
heliosdb-nano mcp serve \
    --data-dir ./mydata \
    --transport ws \
    --listen 127.0.0.1:9001
```
Useful for browser-side agents.

### Recipe 5: Tool call — run an arbitrary SQL query
```jsonrpc
{
  "jsonrpc":"2.0","method":"tools/call","id":42,
  "params":{
    "name":"heliosdb_query",
    "arguments":{
      "sql":"SELECT id, email FROM users WHERE created > $1 LIMIT 5",
      "params":["2026-04-01"]
    }
  }
}
```
Result: JSON shape with `columns: [...]` + `rows: [[...]]` (or `error: {…}`).

### Recipe 6: Tool call — hybrid search
```jsonrpc
{
  "jsonrpc":"2.0","method":"tools/call","id":7,
  "params":{
    "name":"heliosdb_hybrid_search",
    "arguments":{
      "table":"docs","text_col":"body","vec_col":"embedding",
      "query":"how do branches handle conflicts",
      "alpha":0.5,"top_k":10
    }
  }
}
```

### Recipe 7: Tool call — branch sandbox (fork-test-discard)
```jsonrpc
{ "name":"heliosdb_branch_create",
  "arguments":{"name":"agent_run_42","parent":"main"} }

// … agent does work on the branch, validates results …

// Discard the sandbox when done (no dedicated drop tool — use SQL):
{ "name":"heliosdb_query",
  "arguments":{"sql":"DROP DATABASE BRANCH agent_run_42"} }
```
`heliosdb_branch_merge` exists (`{"source":"agent_run_42","target":"main"}`)
but its conflict detection is currently unreliable — see Pitfalls below.

### Recipe 8: Resources (cached query results, session state)
The MCP server also exposes Resources via `resources/list` and `resources/read`. Common patterns:
- Last query result cached as `helios://cache/last`.
- Session state under `helios://session/<id>`.
- Code-graph symbol shards under `helios://code-graph/symbols/<shard>` (when `code-graph` is built in).

## Pitfalls
- **Feature gating**: every tool above requires the right cargo feature(s). `tools/list` returns only what's compiled in.
- **stdio is `heliosdb-nano mcp serve --role <name>`; HTTP is the `/mcp` mount of `heliosdb-nano start`** (`[[mcp.tokens]]` maps tokens to roles; without it the single `--mcp-token` runs as the server's own account).
- **`heliosdb_query` returns errors as JSON, not exceptions.** Agents must check `isError` and the envelope's `code`.
- **Branches created via MCP persist** — agents that don't clean up `agent_run_*` branches leak state. Treat branches as fork-test-discard sandboxes: wrap agent runs with `branch_create` and always drop the branch in a `finally` block.
- **`heliosdb_branch_merge` is last-writer-wins.** It moves the source's own changes with no conflict detection (see the MERGE section of `heliosdb-nano-branches`). An agent cannot verify that outcome: prefer discarding the branch and re-applying validated SQL via `heliosdb_query`.
- **`heliosdb_embed_and_store` does not embed.** Despite its name it only adds the text to the in-process BM25 index (lost on restart); it computes no vector and writes no table.
- **Read-tool answers are cached, and a write drops them.** `tools/call` results of the read-only tools (`helios_lsp_*`, `helios_graphrag_search`, `heliosdb_schema`, ...) are kept in a per-process LRU for up to 5 minutes, stamped with the database's write epoch: any write to that database (SQL, the embedded API, `code_index`, auto-reparse, a `heliosdb_query` DML) makes the next identical call recompute. `HELIOS_MCP_CACHE_CAPACITY=0` turns the cache off; `helios/info` reports `cache.hits`, `misses`, `stale_drops` and per-tool counts.

## See also
- `heliosdb-nano-code-graph` / `heliosdb-nano-graph-rag` — the engines behind the graph tools.
- `heliosdb-nano-vector` — vector tools and HNSW operators.
- `heliosdb-nano-branches` — branch-tool semantics from the SQL side.
- `src/mcp/tools.rs:82-93` — authoritative tool catalog list.
