//! Compiled feature inventory surfaced by `hdb_features` (alias `heliosdb_features`)
//! and the REPL's `\version` command.

/// One capability row.
#[derive(Debug, Clone, Copy)]
pub struct Feature {
    /// The Cargo feature name.
    pub name: &'static str,
    /// Compiled into this binary.
    pub compiled: bool,
    /// What it provides.
    pub source: &'static str,
}

/// Every Cargo feature, in name order.
pub fn features() -> Vec<Feature> {
    let f = |name, compiled, source| Feature { name, compiled, source };
    vec![
        f(
            "code-embed",
            cfg!(feature = "code-embed"),
            "in-process local text embedding (fastembed)",
        ),
        f(
            "code-graph",
            cfg!(feature = "code-graph"),
            "AST symbol graph and lsp_* functions",
        ),
        f(
            "compression",
            cfg!(feature = "compression"),
            "MySQL wire-protocol packet compression",
        ),
        f("embedded", cfg!(feature = "embedded"), "lean embedded library profile"),
        f(
            "encryption",
            cfg!(feature = "encryption"),
            "encryption at rest (AES-256-GCM)",
        ),
        f("fips", cfg!(feature = "fips"), "FIPS crypto provider (aws-lc-rs)"),
        f(
            "graph-rag",
            cfg!(feature = "graph-rag"),
            "knowledge-graph RAG on the code graph",
        ),
        f(
            "ha-tier1",
            cfg!(feature = "ha-tier1"),
            "physical standby replication (primary / standby)",
        ),
        f(
            "lock-census",
            cfg!(feature = "lock-census"),
            "read-path lock-contention census",
        ),
        f("mcp-endpoint", cfg!(feature = "mcp-endpoint"), "MCP JSON-RPC endpoint"),
        f(
            "vector-persist",
            cfg!(feature = "vector-persist"),
            "persistent vector index backend",
        ),
        f("vector-search", cfg!(feature = "vector-search"), "HNSW vector search"),
    ]
}
