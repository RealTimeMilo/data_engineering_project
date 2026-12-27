# ML inference observability (Prometheus + Grafana)

Local Grafana stack for the OpenTelemetry metrics emitted by the ML inference
proxy and worker.

```text
proxy.py / worker.py --OTLP/HTTP--> Prometheus (native OTLP receiver :9090)
                                         |
                                         v
                                      Grafana (:3001)
```

## Start

```bash
docker compose -f observability/docker-compose.yml up -d
```

- Grafana: <http://localhost:3001> — default login `admin` / `admin`
  (`GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` override the credentials).
- Provisioned dashboard: <http://localhost:3001/d/ml-inference/ml-inference-serving>
- Prometheus: <http://localhost:9090>

Stop the stack with:

```bash
docker compose -f observability/docker-compose.yml down
```

Data is stored in the `observability_prometheus-data` and
`observability_grafana-data` Docker volumes.

## Send serving metrics

Prometheus exposes its OTLP/HTTP receiver at
`http://127.0.0.1:9090/api/v1/otlp/v1/metrics`. The OTel exporter appends
`/v1/metrics` to `OTEL_EXPORTER_OTLP_ENDPOINT`, so use
`http://127.0.0.1:9090/api/v1/otlp` as the base endpoint:

```bash
OTEL_SERVICE_NAME=ml-inference-proxy \
OTEL_METRICS_EXPORTER=otlp \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9090/api/v1/otlp \
OTEL_METRIC_EXPORT_INTERVAL=5000 \
PYTHONPATH=.. uvicorn proxy:app --port 8000
```

Run the worker with the same variables and
`OTEL_SERVICE_NAME=ml-inference-worker`:

```bash
OTEL_SERVICE_NAME=ml-inference-worker \
OTEL_METRICS_EXPORTER=otlp \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9090/api/v1/otlp \
OTEL_METRIC_EXPORT_INTERVAL=5000 \
PYTHONPATH=.. uvicorn worker:app --port 8001
```

Without an exporter or endpoint, the serving process runs with metrics disabled
and the recording helpers are no-ops. See `containers/ml/serve/README.md` for
all metric and environment variable details.

## Dashboard

`grafana/dashboards/ml-inference.json` is provisioned into the `ML Inference`
folder. It contains:

- Proxy and inference request rates, 5xx error ratio, model cache hit ratio
- Requests by route, status, model version
- Proxy latency, proxy-to-worker forwarding latency (p50/p95/p99)
- Inference latency by route and stage (`preprocess`, `inference`, `postprocess`)
- Feast online lookup latency by outcome
- Model load latency and cache hit/miss lookups
- Inference batch size, mean predicted probability
- Experiment variant traffic split and model version routing
- Proxy-to-worker error rate

The dashboard uses the Prometheus datasource provisioned from
`grafana/provisioning/datasources/prometheus.yml` and stores UTC-agnostic browser
time; Prometheus is scraped through its OTLP receiver (no scrape targets are
needed).

## Deploying outside local dev

### Grafana Cloud (OTLP metrics + hosted dashboard)

Terraform supports a Grafana Cloud stack directly. In Grafana Cloud:

1. Open your stack and copy the **OTLP/HTTP metrics endpoint** from
   *Connections → Metrics → OpenTelemetry (OTLP)*, for example
   `https://otlp-gateway-prod-us-east-0.grafana.net/otlp`. Use the exact
   regional gateway host shown on that card.
2. Copy the **OTLP Instance ID** from the same OpenTelemetry card (the numeric
   stack ID, used as the Basic-auth username) and create an access-policy token
   with the **`metrics:write`** scope. This Instance ID is not necessarily the
   Prometheus/Mimir remote-write instance ID, and the OTLP gateway host may be
   in a different region than the Grafana stack URL.
3. Create a Grafana **service account token** (Editor or Admin role) for API
   provisioning of the `ML Inference` folder and dashboard.
4. Set the values in `terraform/terraform.tfvars` (or environment variables):

```hcl
ml_metrics_otlp_endpoint           = "https://otlp-gateway-<region>.grafana.net/otlp"
grafana_cloud_metrics_instance_id  = "<metrics-instance-id>"
grafana_cloud_metrics_token        = "<access-policy-token-metrics-write>"
grafana_cloud_url                  = "https://<stack>.grafana.net"
grafana_cloud_token                = "<grafana-service-account-token>"
```

Then apply:

```bash
terraform -chdir=terraform apply
```

This wiring (see `terraform/grafana_cloud.tf`):

- stores `Authorization=Basic%20<base64(instance_id:token)>` in the
  SSM SecureString parameter
  `/<project>/<environment>/grafana-cloud/otlp-headers` and injects it into
  the proxy/worker containers as `OTEL_EXPORTER_OTLP_HEADERS`;
- sets `OTEL_METRICS_EXPORTER=otlp` and
  `OTEL_EXPORTER_OTLP_ENDPOINT=<ml_metrics_otlp_endpoint>` on the inference
  task containers;
- grants the ECS execution role permission to read that SecureString;
- provisions the `ML Inference` folder and dashboard JSON into the Grafana
  Cloud stack via the Grafana provider.

The dashboard is then available at:

```text
https://<stack>.grafana.net/d/ml-inference/ml-inference-serving
```

Terraform ignores later changes to the SSM parameter value
(`ignore_changes = [value]`) so the token can be rotated out-of-band without
being overwritten by stale tfvars:

```bash
aws ssm put-parameter --region us-east-2 --overwrite \
  --name /sde-airflow/dev/grafana-cloud/otlp-headers \
  --type SecureString \
  --value 'Authorization=Basic%20<base64(instance_id:new-token)>'
```

The container environment is read when an ECS task starts, so force a new
deployment after rotating the token:

```bash
aws ecs update-service --region us-east-2 \
  --cluster sde-airflow-dev-ml \
  --service sde-airflow-dev-ml-inference \
  --force-new-deployment
```

Dashboard JSON uses a Prometheus datasource template variable, so it binds to
the default Prometheus datasource in Grafana Cloud as well as the local stack.
For other collectors, set `ml_metrics_otlp_endpoint` and adjust the SSM
header value (or leave Grafana Cloud variables unset when no auth is needed).

### Notes

- The local Prometheus/Grafana stack remains for local development.
- `ml_metrics_otlp_endpoint` empty keeps metrics disabled in AWS.
- Grafana Cloud ingestion requires ECS task egress to the OTLP gateway; the
  ML task security group already allows outbound traffic.
