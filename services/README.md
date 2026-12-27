# Instacart read-model services

Four small FastAPI read-model services over the historical Instacart dataset in
PostgreSQL:

| Service | Port | Purpose |
| --- | --- | --- |
| `order-history-service` | `8001` | Historical Instacart orders, baskets, per-product purchase history |
| `product-catalog-service` | `8004` | Instacart products, departments, aisles and product demand |
| `rfm-service` | `8005` | Customer RFM scores and segments |
| `tenure-service` | `8006` | Customer tenure derived from order sequences |

Both services are stateless, connect directly to the Instacart PostgreSQL
database, and open their pool with `default_transaction_read_only=on`.

## Data sources

Only the historical Instacart tables produced by the ML pipeline are used:

| Table | Used for |
| --- | --- |
| `orders`, `order_products__prior`, `order_products__train` | Order history, baskets, reorder features |
| `products`, `aisles`, `departments` | Product catalog and dimension rollups |
| `product_analytics` | Product popularity, reorder rate, and demand signals |

## Endpoints

### `order-history-service`

- `GET /users/{user_id}/orders` — historical Instacart orders, newest first
  (`limit`, `offset`)
- `GET /users/{user_id}/products/{product_id}/history` — per-product purchase
  history and reorder features
- `GET /baskets/{order_id}` — historical Instacart basket

### `tenure-service`

- `GET /users/{user_id}/tenure` — tenure in days/months, bucket and order counts
- `GET /customers/tenure` — list customers, optionally filtered by `bucket`

Tenure is measured from the historical Instacart order sequence using cumulative
`days_since_prior_order` (`NEW`, `GROWING`, `ESTABLISHED`, `VETERAN`).

### `rfm-service`

- `GET /users/{user_id}/rfm` — RFM scores, total score and customer segment
- `GET /customers/rfm` — list customers, optionally filtered by `segment`

Monetary value uses purchased units because the historical Instacart dataset
has no order-value column.

### `product-catalog-service`

- `GET /products` — list/search products (`q`, `department_id`, `aisle_id`,
  `limit`, `offset`)
- `GET /products/{product_id}` — one product
- `GET /departments` — departments with product counts
- `GET /aisles` — aisles, optionally filtered by `department_id`

## Configuration

| Variable | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL` | – | Full DSN; wins over the `POSTGRES_*` vars |
| `POSTGRES_HOST` / `_PORT` / `_DB` / `_USER` / `_PASSWORD` | `localhost` / `5432` / `instacart` / `instacart` / `instacart` | Instacart PostgreSQL database |
| `SERVICE_DB_POOL_MIN_SIZE` / `_MAX_SIZE` | `1` / `10` | asyncpg pool bounds |
| `SERVICE_DB_COMMAND_TIMEOUT_SECONDS` | `30` | Statement timeout |
| `SERVICE_DB_READ_ONLY` | `true` | Sets `default_transaction_read_only` |
| `LOG_LEVEL` | `INFO` | JSON access logs with `X-Request-ID` |
| `SERVICE_MODULE`, `PORT` | – | Used by the container image |

## Running

```bash
cd services
PYTHONPATH=. python -m uvicorn order_history_service.main:app --port 8001
PYTHONPATH=. python -m uvicorn product_catalog_service.main:app --port 8004
PYTHONPATH=. python -m uvicorn rfm_service.main:app --port 8005
PYTHONPATH=. python -m uvicorn tenure_service.main:app --port 8006
```

Docker:

```bash
make services-up
```

## Tests

```bash
cd services && PYTHONPATH=. python -m pytest -q
```
