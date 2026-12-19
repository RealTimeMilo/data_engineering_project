# ML serving proxy + worker

This directory now has two serving roles instead of one monolithic FastAPI app:

```text
client -> proxy :8000 -> worker :8001 -> S3 model + Feast + inference
```

There is intentionally **no model registry or control plane yet**. A model
version is just an S3 prefix under `ML_MODELS_PREFIX` (for example
`models/instacart/latest` or `models/instacart/<run_id>`).

## Components

| Module | Role |
| --- | --- |
| `proxy.py` | Public API behind the ALB. Chooses a model version for each request and forwards to the worker. Owns experiment assignment. |
| `worker.py` | Internal API. Loads model bundles from S3 on demand, fetches Feast online features, preprocesses, and runs inference through `mltrain`. |
| `app.py` | Backward-compatible alias for `worker:app` so `uvicorn app:app` still works. |
| `schemas.py` | Shared request/response models. |

Both containers use the same image and run different commands:

```bash
uvicorn proxy:app  --host 0.0.0.0 --port 8000
uvicorn worker:app --host 0.0.0.0 --port 8001
```

## Public API

The proxy keeps the existing inference contract:

- `GET /health` — proxy + worker readiness
- `GET /metadata` — selected model metadata
- `GET /routes` — read-only experiment configuration
- `POST /predict` — raw feature instances
- `POST /predict_online` — `(user_id, product_id)` pairs with Feast lookup

## Experiments

Configure experiments with `ML_EXPERIMENTS` (JSON):

```json
{
  "checkout": {
    "salt": "checkout-v1",
    "variants": [
      {"name": "control", "model_version": "latest", "weight": 90},
      {"name": "candidate", "model_version": "run-abc123", "weight": 10}
    ]
  }
}
```

Optional routing headers:

| Header | Purpose |
| --- | --- |
| `X-Experiment: checkout` | Use a named experiment. |
| `X-Experiment-Variant: candidate` | Force a variant (debugging). |
| `X-Model-Version: run-abc123` | Pin a model version and bypass experiments. |
| `X-User-Id` / `X-Session-Id` | Sticky assignment key for raw `/predict`. |

`/predict_online` assigns on the first entity's `user_id` or `session_id`, so a
user stays in the same variant. `X-Model-Version` takes precedence over
experiments.

Set a default experiment for all traffic with `ML_DEFAULT_EXPERIMENT`; leave it
empty to serve `ML_DEFAULT_MODEL_VERSION` (`latest` by default).

## Run locally

From `containers/ml/serve` (with S3/Feast environment configured):

```bash
# terminal 1
PYTHONPATH=.. uvicorn worker:app --port 8001

# terminal 2
PYTHONPATH=.. ML_WORKER_URL=http://127.0.0.1:8001 \
  uvicorn proxy:app --port 8000
```

## Environment

| Variable | Used by | Default |
| --- | --- | --- |
| `ML_S3_BUCKET` | worker | required |
| `ML_MODELS_PREFIX` | worker | `models/instacart` |
| `ML_MODEL_VERSION` | worker | `latest` |
| `ML_FEATURE_COLUMNS` | worker | required for legacy `model.txt` |
| `ML_MODEL_CACHE_SIZE` | worker | `4` |
| `ML_WORKER_URL` | proxy | `http://127.0.0.1:8001` |
| `ML_DEFAULT_MODEL_VERSION` | proxy | `latest` |
| `ML_DEFAULT_EXPERIMENT` | proxy | empty |
| `ML_EXPERIMENTS` | proxy | `{}` |
| `ML_PROXY_TIMEOUT_SECONDS` | proxy | `10` |
| `FEAST_REPO` | worker | `/app/feature_repo` |

Terraform runs both containers in the existing inference ECS task. The ALB
still targets the `ml-inference` container on port 8000, which now runs the
proxy; the `ml-worker` container stays internal on port 8001.
