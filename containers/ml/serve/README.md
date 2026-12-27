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
| `otel_metrics.py` | Shared OpenTelemetry metrics instruments and OTLP/HTTP export setup. |

Both containers use the same image and run different commands:

```bash
uvicorn proxy:app  --host 0.0.0.0 --port 8000
uvicorn worker:app --host 0.0.0.0 --port 8001
```

## Public API

All inference and metadata routes are versioned under `/v1`; only operational
routes remain unversioned:

- `GET /health` — proxy + worker readiness
- `GET /routes` — read-only experiment configuration
- `GET /v1/metadata` — selected model metadata
- `POST /v1/predict` — raw feature instances
- `POST /v1/predict_online` — `(user_id, product_id)` pairs with Feast lookup

Inference responses include timing headers without changing the JSON body:

- `X-Process-Time-Ms` — total proxy/worker request time
- `X-Preprocess-Time-Ms` — input validation, feature lookup, DataFrame setup
- `X-Inference-Time-Ms` — model `predict_proba` time
- `X-Postprocess-Time-Ms` — response formatting time

The worker also logs one `inference_summary` line per inference request with the
route, status code, total time, and all three stage durations.

## OpenTelemetry metrics

Both serving processes emit OpenTelemetry metrics through `otel_metrics.py`.
The metrics are low-cardinality and never include entity/user IDs or raw
features:

- Proxy: `ml_proxy_requests_total`, `ml_proxy_request_duration`,
  `ml_proxy_worker_requests_total`, `ml_proxy_worker_request_duration`,
  `ml_proxy_worker_errors_total`
- Worker HTTP: `ml_worker_requests_total`, `ml_worker_request_duration`
- Inference: `ml_inference_requests_total`, `ml_inference_request_duration`,
  `ml_inference_stage_duration`, `ml_inference_batch_size`,
  `ml_inference_probability_mean`, `ml_inference_feast_lookup_duration`
- Model loading: `ml_model_load_duration`, `ml_model_loads_total`,
  `ml_model_cache_lookups_total`

Duration histograms are exported in seconds. Prometheus adds the `_seconds`
unit suffix, for example `ml_proxy_request_duration_seconds_bucket`.
Duration histograms use explicit bucket boundaries in seconds (`0.001` s to
`60` s) rather than the SDK's millisecond-oriented defaults, so sub-second
latency quantiles are accurate.

Attributes include `http.route`, `http.request.method`,
`http.response.status_code`, `ml.model_version`, `ml.experiment`,
`ml.variant`, `ml.framework`, `ml.stage`, `ml.outcome`, and `error.type`.

Export is opt-in with standard OTel environment variables:

```bash
OTEL_SERVICE_NAME=ml-inference-proxy \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
OTEL_METRICS_EXPORTER=otlp \
uvicorn proxy:app --port 8000
```

`ML_METRICS_EXPORTER` overrides `OTEL_METRICS_EXPORTER` if both are set.
Supported values are `otlp` (HTTP/protobuf), `console`, and `none`. If no
exporter or endpoint is configured, metrics are disabled and the recording
helpers are no-ops. `OTEL_METRIC_EXPORT_INTERVAL` defaults to 60000 ms.
`OTEL_SDK_DISABLED=true` or `ML_METRICS_ENABLED=false` disables metrics.

In Terraform, set `ml_metrics_otlp_endpoint` to the OTLP/HTTP collector base
URL (for example `http://collector:4318`) or to the Grafana Cloud OTLP gateway
base URL (`https://otlp-gateway-<region>.grafana.net/otlp`). For Grafana Cloud,
also set `grafana_cloud_metrics_instance_id` and
`grafana_cloud_metrics_token`; Terraform stores the Basic auth header as an
SSM SecureString and injects it as `OTEL_EXPORTER_OTLP_HEADERS`. The same
Grafana Cloud variables provision the hosted dashboard into
`ML Inference`; see `observability/README.md` for the full setup and token
rotation steps. Leave `ml_metrics_otlp_endpoint` empty to keep metrics
disabled.

### Local Grafana dashboard

`observability/docker-compose.yml` starts Prometheus with its OTLP/HTTP receiver
enabled and Grafana with the `ML Inference Serving` dashboard provisioned:

```bash
docker compose -f observability/docker-compose.yml up -d
```

- Grafana: <http://localhost:3001> (`admin` / `admin`, override with
  `GRAFANA_ADMIN_PASSWORD`)
- Dashboard: <http://localhost:3001/d/ml-inference/ml-inference-serving>
- Prometheus: <http://localhost:9090>

Prometheus accepts OTLP metrics at
`http://127.0.0.1:9090/api/v1/otlp/v1/metrics`. Because the OTel exporter
appends `/v1/metrics` to the base endpoint, run the proxy locally with:

```bash
OTEL_SERVICE_NAME=ml-inference-proxy \
OTEL_METRICS_EXPORTER=otlp \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9090/api/v1/otlp \
OTEL_METRIC_EXPORT_INTERVAL=5000 \
PYTHONPATH=.. uvicorn proxy:app --port 8000
```

Use the same exporter settings on the worker with
`OTEL_SERVICE_NAME=ml-inference-worker`. For a deployed ECS task, point
`ml_metrics_otlp_endpoint` at an OTLP/HTTP endpoint that is reachable from the
task's VPC subnets (a collector or a Prometheus instance with the OTLP receiver
enabled).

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
| `X-User-Id` / `X-Session-Id` | Sticky assignment key for raw `/v1/predict`. |

`/v1/predict_online` assigns on the first entity's `user_id` or `session_id`, so a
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
| `ML_WORKER_URLS` | proxy | `{}` (JSON map of model version to worker URL) |
| `ML_DEFAULT_MODEL_VERSION` | proxy | `latest` |
| `ML_DEFAULT_EXPERIMENT` | proxy | empty |
| `ML_EXPERIMENTS` | proxy | `{}` |
| `ML_PROXY_TIMEOUT_SECONDS` | proxy | `10` |
| `FEAST_REPO` | worker | `/app/feature_repo` |
| `OTEL_SERVICE_NAME` | proxy/worker | `ml-inference-proxy` / `ml-inference-worker` |
| `ML_METRICS_EXPORTER` / `OTEL_METRICS_EXPORTER` | proxy/worker | inferred from endpoint, else disabled |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | proxy/worker | none (export disabled) |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | proxy/worker | `http/protobuf` |
| `OTEL_METRIC_EXPORT_INTERVAL` | proxy/worker | `60000` (ms) |

Terraform runs both containers in the existing inference ECS task. The ALB
still targets the `ml-inference` container on port 8000, which now runs the
proxy; the `ml-worker` container stays internal on port 8001.

### Second worker (different model version)

Set `ml_candidate_model_version` to an S3 version prefix (for example a run ID)
to add a third container, `ml-worker-candidate`, on port 8002. The proxy gets
`ML_WORKER_URLS` mapping each version to its worker:

```json
{"latest": "http://127.0.0.1:8001",
 "manual__2026-12-20T02-57-31-081579-00-00": "http://127.0.0.1:8002"}
```

Requests for a version in the map go to that worker; any other version falls
back to `ML_WORKER_URL`. To send traffic there, reference the version in an
experiment variant or pin it per request:

```bash
curl -X POST "$URL/v1/predict_online" \
  -H 'X-Model-Version: <candidate-version>' \
  -H 'Content-Type: application/json' \
  -d '{"entities": [{"user_id": 1, "product_id": 196}]}'
```

Set `ml_candidate_model_version = ""` to disable the extra container.

Run locally with two workers:

```bash
PYTHONPATH=.. uvicorn worker:app --port 8001   # latest
PYTHONPATH=.. ML_MODEL_VERSION=<version> uvicorn worker:app --port 8002
PYTHONPATH=.. ML_WORKER_URL=http://127.0.0.1:8001 \
  ML_WORKER_URLS='{"<version>": "http://127.0.0.1:8002"}' \
  uvicorn proxy:app --port 8000
```
