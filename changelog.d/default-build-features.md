**Default release build now includes MCP, persistent vector indexes, code graph, and graph RAG**

`vector-persist`, `mcp-endpoint`, `code-graph`, and `graph-rag` are now compiled into the default `heliosdb-nano` binary (`heliosdb-nano mcp serve`, `heliosdb-nano code-graph`, `CREATE EXTENSION hdb_code`, and `WITH (persistent = true)` HNSW indexes work out of the box). Added the `embedded` Cargo feature profile (`encryption`, `vector-search`, `vector-persist`, `ring-crypto`) for lean in-process library consumers.

Tests: `tests/libsql_hrana_pipeline.rs`.
