# Ecosystem & SDK Reference

HeliosDB-Nano v5.0 works standalone or as part of the open-source HeliosDB stack. Because Nano implements PostgreSQL v3, MySQL v10, and HTTP/PostgREST wire protocols, standard Postgres/MySQL drivers work immediately alongside dedicated SDKs, migration tools, and the `HeliosProxy` data-plane.

## Ecosystem Short Table Reference

| Project | Purpose | Stack / Protocol | License |
|---|---|---|---|
| **[HeliosDB-Nano](https://github.com/HeliosDatabase/HeliosDB-Nano)** | Single-binary transactional SQL, HNSW/PQ vector, BM25 FTS, BaaS, branching & physical HA/shard engine | Embedded Rust crate, PG v3, MySQL v10, HTTP REST/libSQL, MCP | Apache-2.0 |
| **[HeliosDB-SDKs](https://github.com/HeliosDatabase/HeliosDB-SDKs)** | Official client SDKs (Python, TypeScript, Rust, Go), cross-platform CLI & integrations (VS Code, n8n, Zapier, Make, Retool, AutoGen) | HTTP/BaaS & Wire SQL | Apache-2.0 |
| **[Any2HeliosDB](https://github.com/HeliosDatabase/Any2HeliosDB)** | `a2h` migration toolkit moving Oracle, MySQL, PostgreSQL, and SQL Server into HeliosDB-Nano or stock PostgreSQL (wizard, resumable loads, validation, CDC, MCP) | CLI, CDC & MCP | Apache-2.0 |
| **[HeliosDB-Proxy](https://github.com/HeliosDatabase/HeliosDB-Proxy)** | Programmable Postgres data-plane for read/write splitting, 16,384-slot shard routing, WASM plugins & connection pooling | PostgreSQL Wire & WASM | Apache-2.0 |
| **[HeliosDB-Proxy-Plugins](https://github.com/HeliosDatabase/HeliosDB-Proxy-Plugins)** | Plugin interfaces and reference examples for extending `HeliosProxy` | WASM / Rust | Apache-2.0 |
| **[HeliosDB-CodeKB-MCP](https://github.com/HeliosDatabase/HeliosDB-CodeKB-MCP)** | MCP server turning codebases and documentation into queryable technical knowledge for Claude Code, Codex CLI, and MCP clients | MCP (`helios`) | Apache-2.0 |

## JavaScript / TypeScript Client (`@heliosdb/client`)

For Supabase-compatible fluent application queries over Nano's built-in HTTP BaaS API (`/rest/v1`, `/auth/v1`):

```bash
npm install @heliosdb/client
```

```javascript
import { createClient } from '@heliosdb/client'

const db = createClient('http://localhost:8080', 'anon-key')
const { data } = await db.from('products').select('*').lt('price', 50)
```

## Further Resources

- **SDK Catalogue:** [heliosdb.com/sdks.html](https://www.heliosdb.com/sdks.html)
- **Build with AI Agents:** [heliosdb.com/build-with-agents.html](https://www.heliosdb.com/build-with-agents.html)
- **LLM-Discoverable Single-File Index:** [`docs/llms.txt`](../llms.txt) · hosted [heliosdb.com/llms.txt](https://heliosdb.com/llms.txt)
- **Driver & ORM Matrix:** [ORM & Driver Compatibility](../compatibility/orm-and-drivers.md)
- **Routing & Sharding Architecture:** [Connection Routing & Load Balancing](connection-routing.md) · [Shard Node Guide](shard-node.md)
