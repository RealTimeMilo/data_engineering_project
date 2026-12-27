# Instacart read-model services

Three small FastAPI services: two read models over the transaction and customer
facts the reorder model is trained on, plus a static ML inference endpoint
catalog:

| Service | Port | Purpose |
| --- | --- | --- |
| `order-history-service` | `8001` | Orders, basket contents, per-product purchase history |
| `user-profile-service` | `8002` | Derived profile (tenure, frequency) and lifecycle segments |
| `endpoint-catalog` | `8003` | Internal page and JSON API listing ML inference endpoints, owners, models and versions |

The read models live outside `app/` on purpose: the storefront API keeps owning
writes and GraphQL, while these services serve *reads* for internal consumers
(analytics, CRM, marketing tooling, the recommendation path).

Both read models are stateless, connect to the same PostgreSQL database as the
storefront, and open their pool with `default_transaction_read_only=on`. The
endpoint catalog has no database dependency.

## Data sources

Everything is derived from tables that already exist in `app/db/init.sql`:

| Table | Used for |
| --- | --- |
| `orders`, `order_products__prior`, `order_products__train` | Historical Instacart orders and baskets |
| `storefront_orders`, `storefront_order_items` | Live storefront orders (UUID ids, prices, quantities) |
| `interaction_events` | Detecting prospects who have not ordered yet |
| `product_analytics` (materialized view) | Product names, aisle/department, catalog reorder rate |
| `products`, `aisles`, `departments` | Favorite department/aisle rollups |

Historical orders have no timestamps (the Instacart dataset only has
`order_dow`, `order_hour_of_day` and `days_since_prior_order`), so recency is
computed two ways and always labelled:

- `storefront` – real wall-clock days since the live order (`ordered_at`).
- `order_sequence` – days between the product's last purchase and the user's
  latest order, reconstructed by summing `days_since_prior_order`.
- `none` – no purchases at all.

## Feature alignment with the model

The endpoints expose the same quantities used by
`containers/ml/config.py::FEATURE_COLUMNS`, so a consumer never has to
recompute them differently from training:

| Model feature | Endpoint field |
| --- | --- |
| `times_bought` | `GET /users/{id}/products/{pid}/history` → `times_bought` |
| `days_since_last_purchase` | same → `days_since_last_purchase` (+ `_basis`) |
| `reorder_rate` | same → `reorder_rate` |
| `avg_add_to_cart` | same → `average_add_to_cart_order` |
| `user_total_orders` | `GET /users/{id}/profile` → `order_frequency.total_orders` |
| `user_avg_days_between_orders` | same → `order_frequency.avg_days_between_orders` |
| `user_reorder_rate` | same → `engagement.reorder_rate` |
| `product_reorder_rate`, `product_order_count` | `.../history` → `product.reorder_rate`, `product.total_orders` |
| `department_id`, `aisle_id` | `.../history` → `product.department_id`, `product.aisle_id` |

`times_bought` counts **distinct orders** containing the product (historical
lines plus live storefront lines), matching the training aggregation.

## Endpoints

### `GET /users/{user_id}/orders`

Merged order history, newest first. Query params: `source`
(`all`\|`instacart`\|`storefront`), `limit` (1–100, default 20), `offset`.

```json
{
  "user_id": "1",
  "orders": [
    {
      "order_id": "2019",
      "user_id": "1",
      "source": "instacart",
      "order_number": 25,
      "ordered_at": null,
      "day_of_week": 1,
      "hour_of_day": 10,
      "days_since_prior_order": 29.0,
      "item_count": 11,
      "unit_count": 11,
      "reordered_item_count": 5,
      "subtotal": null,
      "delivery_fee": null,
      "total": null
    }
  ],
  "pagination": { "limit": 20, "offset": 0, "total": 14, "has_more": false }
}
```

### `GET /users/{user_id}/products/{product_id}/history`

Per-user, per-product purchase history with the model's reorder features.

```json
{
  "user_id": "1",
  "product": {
    "product_id": 2,
    "product_name": "Fresh Spinach Bag",
    "aisle_id": 1,
    "aisle": "fresh vegetables",
    "department_id": 1,
    "department": "produce",
    "total_orders": 782,
    "reorder_rate": 0.5997
  },
  "times_bought": 6,
  "historical_times_bought": 6,
  "storefront_times_bought": 0,
  "total_quantity": 6,
  "historical_reorder_count": 4,
  "storefront_repeat_purchases": 0,
  "reorder_count": 4,
  "reorder_rate": 0.6667,
  "historical_reorder_rate": 0.6667,
  "average_add_to_cart_order": 3.5,
  "first_purchase_order_number": 2,
  "last_purchase_order_number": 24,
  "last_purchase_order_id": "2426",
  "last_purchased_at": null,
  "days_since_last_purchase": 29.0,
  "days_since_last_purchase_basis": "order_sequence",
  "purchases": [
    {
      "order_id": "2426",
      "source": "instacart",
      "ordered_at": null,
      "order_number": 24,
      "quantity": 1,
      "add_to_cart_order": 3,
      "reordered": true,
      "days_since_first_order": 192.0
    }
  ]
}
```

### `GET /baskets/{order_id}`

Accepts either a historical integer order id (`103`) or a storefront UUID.
Returns the basket with product names, aisle/department, quantity and price.

### `GET /users/{user_id}/profile`

```json
{
  "user_id": "1",
  "source": "instacart",
  "generated_at": "2026-12-18T23:04:09.148428Z",
  "first_order_at": null,
  "last_order_at": null,
  "tenure_days": 221.0,
  "tenure_basis": "observed_history",
  "days_since_last_order": null,
  "recency_basis": "dataset_snapshot",
  "order_frequency": {
    "total_orders": 14,
    "historical_orders": 14,
    "storefront_orders": 0,
    "orders_per_month": 1.93,
    "avg_days_between_orders": 15.79,
    "avg_basket_size": 9.07
  },
  "engagement": {
    "total_items": 127,
    "total_units": 127,
    "distinct_products": 36,
    "reorder_rate": 0.4646,
    "historical_reorder_rate": 0.4646,
    "favorite_department": "produce",
    "favorite_aisle": "fresh fruits"
  },
  "value": { "storefront_spend": 0.0, "avg_order_value": null },
  "lifecycle": {
    "segment": "LOYAL",
    "label": "Loyal customer",
    "description": "High order frequency and/or long tenure.",
    "recency_days": 0.0,
    "tenure_days": 221.0,
    "score": 0.7
  }
}
```

`tenure_basis` is one of `live`, `observed_history`, `observed_history+live`,
`none`. `source` is `instacart`, `storefront`, `hybrid` or `events` (a prospect
known only from interaction events).

### `GET /users/{user_id}/segments`

Five explainable memberships, each with a `code`, `label`, `description` and a
0–1 `score`:

| Dimension | Codes | Rule |
| --- | --- | --- |
| `lifecycle` | `PROSPECT`, `NEW`, `ACTIVE`, `LOYAL`, `AT_RISK`, `CHURNED` | Recency > 90d → churned, > 30d → at risk; ≤ 2 orders in first 30 days → new; ≥ 10 orders or ≥ 5 orders over 90d → loyal |
| `frequency` | `NO_PURCHASE`, `OCCASIONAL`, `REGULAR`, `FREQUENT` | < 4 / 4–9 / ≥ 10 orders |
| `tenure` | `UNKNOWN`, `NEW`, `ESTABLISHED`, `VETERAN` | < 30d / 30–179d / ≥ 180d |
| `value` | `HISTORICAL_ONLY`, `LOW_VALUE`, `CORE`, `HIGH_VALUE` | Live storefront spend and average order value |
| `shopping_mission` | `UNKNOWN`, `WEEKEND_SHOPPER`, `WEEKDAY_SHOPPER`, `LATE_NIGHT_SHOPPER` | Share of weekend / 21:00–04:00 orders |

## Configuration

| Variable | Default | Notes |
| --- | --- | --- |
| `DATABASE_URL` | – | Full DSN; wins over the `POSTGRES_*` vars |
| `POSTGRES_HOST` / `_PORT` / `_DB` / `_USER` / `_PASSWORD` | `localhost` / `5432` / `instacart` / `instacart` / `instacart` | Same as the storefront API |
| `SERVICE_DB_POOL_MIN_SIZE` / `_MAX_SIZE` | `1` / `10` | asyncpg pool bounds |
| `SERVICE_DB_COMMAND_TIMEOUT_SECONDS` | `30` | Also applied as `statement_timeout` |
| `SERVICE_DB_READ_ONLY` | `true` | Sets `default_transaction_read_only` |
| `LOG_LEVEL` | `INFO` | JSON access logs with `X-Request-ID` |
| `SERVICE_MODULE`, `PORT` | – | Only used by the container image |

## Running

Locally (storefront Postgres must be up):

```bash
cd services
PYTHONPATH=. ../app/.venv/bin/python -m uvicorn order_history_service.main:app --port 8001
PYTHONPATH=. ../app/.venv/bin/python -m uvicorn user_profile_service.main:app --port 8002
```

Docker (joins the storefront compose network `app_default`):

```bash
cd app && docker compose up -d
cd services && docker compose up -d --build
# or: make services-up
```

OpenAPI docs: <http://localhost:8001/docs> and <http://localhost:8002/docs>.

## ML inference endpoint catalog

`endpoint_catalog/` serves a small internal page at
<http://127.0.0.1:8003/> over the checked-in `catalog.json`. It lists each ML
inference surface (REST proxy, gRPC gateway, Ray Serve, workers, batch scoring,
Feast catalog) with its owner, on-call, model and versions, artifact prefix,
feature view, consumers, SLO and health links.

```bash
make catalog-run            # python -m uvicorn on :8003, no Postgres needed
make catalog-test
curl http://127.0.0.1:8003/api/endpoints
curl 'http://127.0.0.1:8003/api/endpoints?type=REST'
```

`GET /health` validates the catalog (required fields, unique IDs) and returns
`503` with a `problems` list when an edit is malformed. Update `catalog.json` in
the same pull request as the endpoint change. Full field reference:
[`endpoint_catalog/README.md`](endpoint_catalog/README.md).

Docker runs it as a separate `endpoint-catalog` container; unlike the read
models it does not need the storefront network:

```bash
make catalog-docker
```

## Tests

```bash
cd services && PYTHONPATH=. ../app/.venv/bin/python -m pytest -q
# or: make services-test
```

The read-model suite creates a dedicated `instacart_services_test` database,
applies `app/db/init.sql`, and seeds a deterministic fixture covering
historical-only, live-only, hybrid and events-only users. Override the target
with `TEST_SERVICES_DB`. The catalog tests do not need PostgreSQL.

## Errors

- `404` – unknown user, unknown product, missing basket, or no purchase history
  for that product.
- `422` – malformed user id (allowed: letters, digits, `.`, `_`, `:`, `-`) or
  order id (UUID or positive integer).
