# Native Vector Search, Persistent HNSW & Product Quantization (PQ)

HeliosDB-Nano ships native HNSW vector indexes inside the core engine — no extensions, no sidecar vector database, and full transactional consistency alongside relational SQL and BM25 full-text search. Both `vector-search` and `vector-persist` are **enabled by default** in v5.0.0 (`default` and `embedded` Cargo profiles).

## Two Indexing Backends (In-RAM Float32 vs Persistent PQ-HNSW)

| Mode | DDL / Option | Pinned Index RAM | Storage Footprint | Benefits |
|---|---|---:|---|---|
| **In-RAM HNSW (`f32`)** | `CREATE INDEX ON docs USING hnsw (embedding vector_cosine_ops);` | Full `float32` vectors (`dim * 4 B * N` + graph links) | Persisted snapshot on clean close | Lowest sub-millisecond k-NN latency; best when hot embeddings fit comfortably in RAM |
| **Persistent PQ-HNSW (`ProductPersistent`)** | `WITH (persistent = true, quantization = 'product', ...)` | **`0 B`** (`memory_bytes = 0`) | Compact RocksDB PQ codes (`pq_subquantizers B` per vector — **up to `32×`–`192×` code compression**) + optional `i8`/`f16`/`f32` reranking | Survives restarts without rebuilding HNSW graphs; scales large embedding tables on tight RAM budgets |

Inspect memory vs compressed code storage live via REPL `\compression` or SQL:

```sql
SELECT index_name, quantization, memory_bytes AS ram_bytes,
       num_vectors * dimensions * 4 AS raw_f32_b
FROM pg_vector_index_stats;
```

## SQL Vector Operations & Persistent PQ Example

Supported SQL distance operators: `<->` (L2 / Euclidean), `<=>` (cosine distance), and `<#>` (negative inner product).

```sql
-- Standard in-memory HNSW (any client: psql, mysql, REPL)
CREATE TABLE docs (
    id SERIAL PRIMARY KEY,
    title TEXT,
    body TEXT,
    embedding VECTOR(1536)
);
CREATE INDEX ON docs USING hnsw (embedding vector_cosine_ops);

-- Persistent RocksDB-backed HNSW + Product Quantization (0 B pinned RAM)
CREATE TABLE chunks (
    id INTEGER PRIMARY KEY,
    topic TEXT,
    body TEXT,
    embedding VECTOR(768)
);
CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding)
WITH (
    persistent = true,
    quantization = 'product',
    pq_subquantizers = 16,
    pq_centroids = 256,
    rerank_precision = 'i8'
);

INSERT INTO docs (title, embedding) VALUES ('Intro', '[0.1, 0.2, 0.3, ...]');

-- Pure k-NN search
SELECT title, embedding <-> '[0.15, 0.25, ...]' AS distance
FROM docs
ORDER BY distance
LIMIT 10;

-- Hybrid filter + PQ vector distance + BM25 full-text score in a single SQL query
SELECT id, topic,
       0.7 * (1.0 - (embedding <=> $1::vector))
     + 0.3 * ts_rank_cd(to_tsvector(body), plainto_tsquery($2)) AS score
FROM chunks
WHERE topic = 'oltp'
ORDER BY score DESC
LIMIT 10;
```

### Persistent PQ Notes & Vector Type Aliases

- Supported `rerank_precision` values: `'f32'`, `'f16'`, `'i8'`.
- Product quantization currently requires a non-empty training set at index build time and uses the L2 metric on the persistent path.
- Minimal builds compiled with `--no-default-features` (without `vector-persist`) reject `persistent = true` indexes explicitly with a feature-gate error rather than silently creating an in-memory index.
- Schema portability aliases: `VECTOR_F16(n)`, `VECTOR_I8(n)`, `VECTOR_I16(n)`, and `HALFVEC(n)` are accepted as SQL types (validated as `f32` at the SQL boundary; compact physical storage lives in the index options).
- **Security caveat:** If using AES-256-GCM encryption at rest (`[encryption] enabled = true`), note that `vector-persist` `__vidx:` graph records remain unsealed today while primary `row_image:` payloads are sealed; see [Encryption at Rest](encryption-at-rest.md).

## REST Vector Search & Embedded Namespace API

Vector store IDs are namespace-scoped (`prod`, `dev`, etc.), with metadata and namespace filters applied **before** top-k selection in both the embedded Rust API and HTTP REST endpoint (`/v1/vectors/stores/:name/search`).

```bash
curl -X POST http://localhost:8080/v1/vectors/stores/docs/search \
    -H 'Content-Type: application/json' \
    -d '{"vector":[0.15,0.25],"top_k":5}'
```

```rust
let db = heliosdb_nano::EmbeddedDatabase::new_in_memory()?;
db.create_vector_store_with_options("docs", 384, "cosine", "hnsw")?;
db.insert_vectors_with_options(
    "docs",
    Some(vec!["doc-1".into()]),
    vec![embedding],
    Some(vec![metadata]),
    Some("prod".into()),
)?;
```

- Same external ID can exist independently in `prod` and `dev`; fetch and delete target one namespace without affecting sibling namespaces.
- Configured `[ai]` providers also expose `embed()`, `generate()`, and `hdb_hybrid_search()` directly in SQL (see [Agentic SQL Positioning](agentic_sql_positioning.md)).
