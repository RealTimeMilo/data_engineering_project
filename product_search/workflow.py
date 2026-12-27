"""Unified workflow for the Instacart hybrid product search setup.

Steps:
  1. Apply ``schema.sql`` (pgvector + tsvector tables and indexes).
  2. Generate missing product embeddings with ``embed_products.py``.
  3. Optionally run a hybrid lexical + semantic search with ``hybrid_search.py``.

Usage:
  python product_search/workflow.py \
      --dsn "postgresql://instacart:instacart@localhost:5432/instacart" \
      --query "organic milk"
"""

from __future__ import annotations

import argparse
from pathlib import Path

import psycopg2
from pgvector.psycopg2 import register_vector
from sentence_transformers import SentenceTransformer

import embed_products
import hybrid_search

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def apply_schema(conn) -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()
    print(f"Applied {SCHEMA_PATH.name}")


def ensure_embedding_index(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_products_embedding
            ON products USING hnsw (embedding vector_cosine_ops)
            """
        )
    conn.commit()
    print("Embedding HNSW index ready")


def run_workflow(dsn: str, query: str | None, limit: int, skip_schema: bool = False,
                 skip_embeddings: bool = False) -> None:
    conn = psycopg2.connect(dsn)
    register_vector(conn)

    try:
        if not skip_schema:
            apply_schema(conn)

        model = SentenceTransformer(embed_products.MODEL_NAME)

        if not skip_embeddings:
            rows = embed_products.fetch_products(conn)
            print(f"{len(rows)} products missing embeddings")
            if rows:
                embed_products.update_embeddings(conn, model, rows)
            ensure_embedding_index(conn)

        if query:
            results = hybrid_search.search(conn, model, query, limit)
            print(f"\nResults for: {query!r}\n")
            print(f"{'product_id':<12}{'lexical':<10}{'semantic':<10}{'combined':<10}product_name")
            print("-" * 90)
            for product_id, name, lex, sem, combined in results:
                print(f"{product_id:<12}{lex:<10.4f}{sem:<10.4f}{combined:<10.4f}{name}")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run schema, embeddings, and optional hybrid search")
    parser.add_argument("--dsn", required=True, help="PostgreSQL connection string")
    parser.add_argument("--query", help="Optional search text")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--skip-schema", action="store_true", help="Do not apply schema.sql")
    parser.add_argument("--skip-embeddings", action="store_true", help="Do not generate embeddings")
    args = parser.parse_args()
    run_workflow(
        dsn=args.dsn,
        query=args.query,
        limit=args.limit,
        skip_schema=args.skip_schema,
        skip_embeddings=args.skip_embeddings,
    )


if __name__ == "__main__":
    main()
