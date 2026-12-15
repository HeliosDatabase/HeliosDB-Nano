# AI Agent Fork-Test-Discard Branch Sandbox

Give any LLM coding agent, tool loop, or test runner an isolated database branch in **`~0.45 ms`** with **`0%` write slowdown on `main`** (`EPHEMERAL` auto-TTL or explicit `SOFT` fork + `hdb_branch_diff` + 3-way `MERGE BRANCH`).

## 1. Start HeliosDB-Nano with `--profile agent`

`--profile agent` enables group-commit WAL + `time_travel_enabled = true` so `AS OF` anchors, branches, and vector search work out of the box:

```bash
heliosdb-nano start --data-dir ./helios-agent-data --profile agent
```

## 2. Optional: Wire Claude Code via Built-in MCP Server (18 Tools)

Create a non-superuser `LOGIN` role first (there is no default MCP role):

```sql
CREATE ROLE agent LOGIN;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO agent;
```

Then register Nano as an MCP server:

```bash
claude mcp add heliosdb -- heliosdb-nano mcp serve --data-dir ./helios-agent-data --role agent
```

## 3. Run the Python `psycopg` Branch Sandbox Demo

```bash
pip install "psycopg[binary]"
python sandbox.py
```

[`sandbox.py`](sandbox.py) creates a `orders` table on `main`, forks an `EPHEMERAL` sandbox branch in sub-millisecond time, runs destructive mutations inside the isolated branch while proving `main` is untouched, inspects row-level diffs via `hdb_branch_diff`, and cleans up cleanly.
