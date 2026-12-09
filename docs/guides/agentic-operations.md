# Agentic Operations (Claude Code, Codex CLI, OpenCode & MCP)

HeliosDB-Nano is engineered for AI coding agents and autonomous data workflows with a built-in role-governed MCP server, single-file LLM context, AST code-graph / Graph-RAG support, fork-test-discard branches, and 19 bundled `SKILL.md` skills.

## Governed MCP Server (`mcp serve` / HTTP `/mcp`)

`mcp-endpoint` (plus `code-graph` and `graph-rag`) is **enabled by default** in v5.0.0 release binaries. Create a non-superuser login role and grant only the privileges the agent needs:

```sql
CREATE ROLE agent LOGIN PASSWORD '…';
GRANT SELECT, INSERT ON notes TO agent;
```

```bash
# Stdio MCP registration for Claude Code
claude mcp add heliosdb -- heliosdb-nano mcp serve --data-dir ./mydata --role agent
```

- **HTTP transport (`/mcp`):** Configure bearer-token-to-role bindings under `[[mcp.tokens]]` in `heliosdb.toml`.
- **Fail-closed role governance:** Every tool executes SQL as the bound role (`GRANT`/`REVOKE`, Row-Level Security policies, and `current_user` apply). Roles without `LOGIN` and superusers are refused.
- **Safety bounds:** Tool inputs (identifiers, types, timestamps) are validated/quoted; queries run as single statements; results are capped (`truncated: true`); errors emit a correlation ID without leaking schema names invisible to the role; and role-bound sessions omit branch/in-process search & graph tools that bypass SQL ACL checks.

## LLM Context & Agent Config Profile

- **One-file LLM index:** [`docs/llms.txt`](../llms.txt) summarizes installation, connection strings, SQL dialect differences, vector operators, branch sandboxes, time travel, and the skill catalogue in a single prompt-ready file.
- **Agent config profile:** Set `profile = "agent"` in `heliosdb.toml` (see [`config.example.toml`](../../config.example.toml)) to combine group-commit writes with `time_travel_enabled = true`, making fork-test-discard branches, `AS OF` queries, and vector search active out of the box.
- **Agentic SQL (`[ai]` providers):** See [Agentic SQL Positioning](agentic_sql_positioning.md) for `embed()`, `generate()`, `hdb_hybrid_search()`, and preview-only `heliosdb_self_drive_plan()`.

## Agent Skills Bundle (19 `SKILL.md` Files)

HeliosDB-Nano ships 19 [Agent Skills (`SKILL.md`)](https://agentskills.io) files covering every operational verb from schema design to sharding and failover.

### Option A — From a Git Clone

Claude Code discovers `.claude/skills/` automatically inside the repository checkout. Install globally (`~/.claude/skills/`) for every project:

```bash
bash scripts/install-agent-skills.sh            # copy (default, frozen snapshot)
bash scripts/install-agent-skills.sh --symlink  # symlink (live repo updates)
```

Existing `~/.claude/skills/heliosdb-nano-*` directories are automatically backed up to `*.bak.<unix-ts>`.

### Option B — Installed via `cargo install` (No Git Checkout)

The `.claude/skills/` bundle ships *inside* the published crates.io archive. Deploy directly from Cargo's registry cache into global Claude Code / OpenCode / OpenAI Codex directories:

```bash
SRC=$(ls -d ~/.cargo/registry/src/*/heliosdb-nano-*/.claude/skills 2>/dev/null | sort -V | tail -1)
echo "Deploying skills from: $SRC"

# Claude Code + OpenCode read ~/.claude/skills/ ; Codex + OpenCode read ~/.agents/skills/
for DEST in ~/.claude/skills ~/.agents/skills; do
  mkdir -p "$DEST"
  cp -r "$SRC"/heliosdb-nano-* "$DEST"/
  cp -r "$SRC"/_index "$DEST"/heliosdb-nano-_index
done
```

*(If Cargo GC'd the extracted crate, run `cargo fetch heliosdb-nano`. `_index/` contains no `SKILL.md`, so OpenCode/Codex treat it strictly as lookup documentation.)*

| Agent | Global Skill Directory | Discovery Notes |
|---|---|---|
| **Claude Code** | `~/.claude/skills/` | Auto-discovered at next session start. |
| **OpenCode** | `~/.claude/skills/`, `~/.agents/skills/`, `~/.config/opencode/skills/` | Loaded via native `skill` tool. |
| **OpenAI Codex** | `~/.agents/skills/` (user), `.agents/skills/` (repo), `~/.codex/skills/` | Auto-selected by description or invoked via `/skills` / `$heliosdb-nano-…`. |

## Complete 19-Skill Catalogue

| Skill | Scope |
|---|---|
| `heliosdb-nano-overview` | Top-level navigation and routing across domain skills |
| `heliosdb-nano-install` | Prebuilt binaries, crates.io, Docker, and Cargo feature flags |
| `heliosdb-nano-connect` | Embedded Rust API, REPL, PG/MySQL wire, SQLite drop-in, TLS |
| `heliosdb-nano-schema` | DDL, B-tree/SMFI/HNSW indexes, views, triggers, UDFs & procedures |
| `heliosdb-nano-query` | DML, parameters (`?`, `$1`, `:name`, `@name`), `ON CONFLICT`, `RETURNING` |
| `heliosdb-nano-transactions` | `BEGIN`/`COMMIT`/`ROLLBACK`, savepoints, bulk loading |
| `heliosdb-nano-branches` | Fork-test-discard sandboxes, `USE BRANCH`, `MERGE BRANCH`, `AS OF` forks |
| `heliosdb-nano-time-travel` | `SELECT … AS OF TIMESTAMP` / `TRANSACTION`, `\snapshots` |
| `heliosdb-nano-backup` | Compressed `dump`/`restore`, append/partial restore, `--dump-schedule` |
| `heliosdb-nano-vector` | Native HNSW & persistent PQ indexes, `<->`/`<#>`/`<=>`, hybrid search |
| `heliosdb-nano-code-graph` | Tree-sitter AST index, LSP queries, git hooks (`code-graph`) |
| `heliosdb-nano-graph-rag` | Knowledge graph + RAG ingest pipeline (`graph-rag`) |
| `heliosdb-nano-mcp` | MCP server, 17-tool catalogue, stdio/HTTP/WS transports (`mcp-endpoint`) |
| `heliosdb-nano-server` | Daemon ops, TLS, SCRAM/MySQL auth, physical standby HA, user management |
| `heliosdb-nano-tenant` | 3-level multi-tenancy (`SharedSchema+RLS`, `Schema`, `Database`), plans & quotas |
| `heliosdb-nano-deploy` | Docker, Fly.io, Railway, Render, systemd service templates |
| `heliosdb-nano-observability` | Tracing, slow-query logs, `/health`, `\stats`, `\optimize`, `\indexes` |
| `heliosdb-nano-migrate` | SQLite / Postgres / MySQL / `a2h` migration checklists |
| `heliosdb-nano-merge-validation` | 8-phase repository pre-merge validation workflow |

Reference lookup tables: [`.claude/skills/_index/verb-map.md`](../../.claude/skills/_index/verb-map.md) (CLI flags, REPL meta-commands, Rust API, MCP tools) · [`.claude/skills/_index/feature-matrix.md`](../../.claude/skills/_index/feature-matrix.md).
