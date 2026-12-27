# Product search workflow

Hybrid lexical + semantic product search using PostgreSQL, pgvector, and
`sentence-transformers`.

## Files

- `schema.sql` — creates the search schema, pgvector embedding column, generated `search_vector`, and supporting indexes.
- `embed_products.py` — generates embeddings for products missing them and builds the HNSW index.
- `hybrid_search.py` — combines lexical `ts_rank` and semantic cosine similarity.
- `workflow.py` — unified workflow: apply schema → generate embeddings → optionally search.

## Usage

```bash
python product_search/workflow.py \
  --dsn "postgresql://instacart:instacart@localhost:5432/instacart" \
  --query "organic milk"
```

Skip steps when needed:

```bash
# Skip schema creation
python product_search/workflow.py --dsn "$DSN" --skip-schema --query "banana"

# Only embed products, no search
python product_search/workflow.py --dsn "$DSN" --skip-schema
```
