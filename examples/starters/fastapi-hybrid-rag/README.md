# FastAPI Hybrid Persistent Vector (`PQ-HNSW`) + BM25 RAG Starter

Combine **persistent RocksDB PQ-HNSW vector search (`0 B` pinned index RAM)** and **BM25 full-text search (`tsvector` + `ts_rank_cd`)** in a single SQL query — zero external vector DB or extension install required.

## 1. Start HeliosDB-Nano (`--profile vector`)

```bash
heliosdb-nano start --data-dir ./helios-rag-data --profile vector
```

*(Note: `--profile vector` configures high-recall HNSW + persistent PQ defaults; `vector-search` and `vector-persist` are enabled by default in release builds.)*

## 2. Run the FastAPI App

```bash
pip install -r requirements.txt
uvicorn main:app --reload
```

Test ingest + hybrid search:

```bash
curl -X POST http://127.0.0.1:8000/documents \
  -H 'Content-Type: application/json' \
  -d '{"title":"Zero-tax branching","body":"Fork 100+ branches in 0.45 ms with zero OLTP slowdown.","embedding":[0.1,0.9,0.2]}'

curl "http://127.0.0.1:8000/search?q=branching+OLTP"
```
