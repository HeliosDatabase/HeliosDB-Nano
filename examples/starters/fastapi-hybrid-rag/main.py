"""FastAPI hybrid vector (PQ-HNSW) + BM25 full-text search on HeliosDB-Nano."""

import os
from contextlib import asynccontextmanager
from typing import List

from fastapi import FastAPI
from pydantic import BaseModel
import psycopg

DSN = os.environ.get(
    "DATABASE_URL",
    "postgresql://postgres@127.0.0.1:5432/heliosdb",
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS kb_chunks (
                id UUID DEFAULT uuidv7() PRIMARY KEY,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                embedding VECTOR(3) NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_kb_chunks_emb
            ON kb_chunks USING hnsw (embedding vector_cosine_ops)
            WITH (persistent = true, quantization = 'product', rerank_precision = 'i8')
            """
        )
    yield


app = FastAPI(title="HeliosDB-Nano Hybrid RAG Starter", lifespan=lifespan)


class DocumentIn(BaseModel):
    title: str
    body: str
    embedding: List[float]


@app.post("/documents")
def add_document(doc: DocumentIn):
    vec_literal = "[" + ",".join(str(x) for x in doc.embedding) + "]"
    with psycopg.connect(DSN, autocommit=True) as conn:
        row = conn.execute(
            """
            INSERT INTO kb_chunks (title, body, embedding)
            VALUES (%s, %s, %s::vector)
            RETURNING id::text
            """,
            (doc.title, doc.body, vec_literal),
        ).fetchone()
    return {"id": row[0]}


@app.get("/search")
def hybrid_search(q: str, embedding: str = "[0.1,0.9,0.2]", limit: int = 5):
    with psycopg.connect(DSN, autocommit=True) as conn:
        rows = conn.execute(
            """
            SELECT
                id::text,
                title,
                0.7 * (1.0 - (embedding <=> %s::vector))
                  + 0.3 * ts_rank_cd(to_tsvector(body), plainto_tsquery(%s)) AS score
            FROM kb_chunks
            ORDER BY score DESC
            LIMIT %s
            """,
            (embedding, q, limit),
        ).fetchall()
    return [{"id": r[0], "title": r[1], "score": float(r[2])} for r in rows]
