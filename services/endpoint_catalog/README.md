# ML inference endpoint catalog

A small internal page and JSON API that answers "what ML endpoints exist, who
owns them, which models are behind them, and where is the contract?" It is a
checked-in snapshot, not a live control plane.

| Surface | URL |
| --- | --- |
| Page | <http://127.0.0.1:8003/> |
| JSON list | <http://127.0.0.1:8003/api/endpoints> |
| Single record | <http://127.0.0.1:8003/api/endpoints/instacart-reorder-rest> |
| OpenAPI | <http://127.0.0.1:8003/docs> |
| Health (validates the file) | <http://127.0.0.1:8003/health> |

## What it tracks

Each record in `catalog.json` carries:

| Field | Meaning |
| --- | --- |
| `id`, `name`, `type` | Stable key and human label (`REST`, `gRPC`, `Worker`, `Batch`, `Dashboard`) |
| `visibility` | `edge` (reachable through an ALB) or `internal` (task-local / VPC) |
| `status` | `production`, `canary`, `experimental`, `deprecated`, `retired` |
| `url`, `protocol` | Where it lives and how to talk to it |
| `owner`, `oncall` | Who is responsible and who gets paged |
| `model`, `framework`, `versions` | What is deployed behind the URL |
| `artifact_prefix`, `feature_view` | S3 location and Feast view the model depends on |
| `consumers`, `depends_on` | Who calls it and what it calls (dependency IDs must resolve) |
| `auth`, `data_classification` | Access model and data sensitivity |
| `slo` | Availability and p95 latency targets |
| `links`, `docs` | Health/metadata/routes URLs and source files |

The current inventory:

| ID | Type | Visibility | Status |
| --- | --- | --- | --- |
| `instacart-reorder-rest` | REST | edge | production |
| `instacart-reorder-grpc` | gRPC | internal | production |
| `instacart-reorder-ray-serve` | Worker | internal | production |
| `instacart-reorder-worker-latest` | Worker | internal | production |
| `instacart-reorder-worker-candidate` | Worker | internal | canary |
| `instacart-batch-scoring` | Batch | internal | production |
| `feast-feature-catalog` | Dashboard | internal | production |

## Run it

Local (no PostgreSQL needed):

```bash
make catalog-run
# http://127.0.0.1:8003
```

Or directly:

```bash
cd services
PYTHONPATH=. ../app/.venv/bin/python -m uvicorn endpoint_catalog.main:app --reload --port 8003
```

Docker (same image as the read-model services, separate container):

```bash
make catalog-docker
# equivalent to: cd services && docker compose up -d --build endpoint-catalog
```

## API

`GET /api/endpoints` accepts:

| Param | Matches |
| --- | --- |
| `q` | Case-insensitive text across all fields, versions, consumers, docs |
| `type` | `REST`, `gRPC`, `Worker`, `Batch`, `Dashboard` |
| `status` | `production`, `canary`, ... |
| `visibility` | `edge` or `internal` |
| `owner` | Exact owner team |
| `model` | Exact model name |

```bash
curl 'http://127.0.0.1:8003/api/endpoints?type=REST'
curl 'http://127.0.0.1:8003/api/endpoints?q=canary'
curl 'http://127.0.0.1:8003/api/endpoints/instacart-reorder-rest'
```

`GET /health` returns `200` only when the file parses and every endpoint has
the required fields and unique `id`; otherwise it returns `503` with a
`problems` list.

## Updating the catalog

Edit `catalog.json` in the same pull request that changes the endpoint and bump
`generated_at` / `catalog_version`. The page shows the snapshot date and flags
snapshots older than 30 days.

Keep these rules:

- IDs are stable; add new records instead of recycling old ones.
- `depends_on` must reference IDs that exist in the file.
- Record the model version list, not just the model name.
- Internal workers stay `internal` even when they serve production traffic.
- Health links are deep links for a human; the page does not call them from the
  browser (they are task-local or VPC-only, and CORS is not configured).

## Tests

```bash
make catalog-test
# or, together with the read-model suite:
make services-test
```

The catalog tests do not require PostgreSQL.
