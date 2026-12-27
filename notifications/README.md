# Platform notifications — Go Lambda + SES

Turns the signals this platform already produces into emails instead of
leaving them for someone to poll:

- **CloudWatch alarms** — the four alarms in `terraform/observability.tf`
  (ALB unhealthy / 5xx, EC2 CPU, WAF blocked) currently have no
  `alarm_actions` and notify nobody.
- **Airflow callbacks** — DAG/task failure and success events.
- **Daily digest** — the newest reports already written to S3 by the ML
  pipeline:
  - `features/instacart/quality/<run_id>.json` (`data_quality.py`)
  - `models/instacart/monitoring/<run_id>.json` (`model_monitor.py`)
  - `models/instacart/batch_scoring/<run_id>.json` (`batch_score.py`)
  - `models/instacart/latest/manifest.json` (deployed model)

## Flow

```
CloudWatch alarm ─┐
Airflow callback ─┼─▶ SNS topic (platform-notify) ─▶ Lambda (Go, arm64)
EventBridge cron ──────────────────────────────────────▶  │
                                                           ├─ read latest S3 reports
                                                           ├─ render HTML + text
                                                           ├─ SES v2 SendEmail
                                                           └─ log `notify.sent`
```

## Files

| Path | Purpose |
| --- | --- |
| `main.go` | Lambda entrypoint + wiring |
| `handler.go` | event parsing, digest assembly, templates, logging |
| `aws.go` | SES v2 sender and S3 "latest report" reader |
| `templates/` | `text/template` + `html/template` email bodies |
| `handler_test.go` | unit tests with fake sender/store |
| `Dockerfile` | arm64 Lambda container (`provided.al2023`) |
| `../terraform/notifications.tf` | SNS, SES, Lambda, EventBridge (wired into the root stack) |

## Configuration

| Env var | Default | Notes |
| --- | --- | --- |
| `NOTIFY_SENDER` | *required* | Verified SES sender address |
| `NOTIFY_RECIPIENTS` | *required* | Comma-separated addresses |
| `NOTIFY_SUBJECT_PREFIX` | `[data-platform]` | Prepended to subjects |
| `NOTIFY_SEND_SUCCESS` | `true` | Send email on Airflow `success` too |
| `NOTIFY_REGION` | `us-east-2` | AWS region for SES/S3 |
| `ML_S3_BUCKET` | – | Bucket holding reports |
| `ML_FEATURES_PREFIX` | `features/instacart` | Data-quality report root |
| `ML_MODELS_PREFIX` | `models/instacart` | Monitoring / batch / manifest root |

## Event payloads

**CloudWatch alarm** (via SNS, default CloudWatch alarm JSON):

```json
{
  "AlarmName": "sde-airflow-dev-alb-unhealthy",
  "NewStateValue": "ALARM",
  "NewStateReason": "Threshold Crossed: ...",
  "Region": "us-east-2",
  "StateChangeTime": "2026-12-21T11:55:00.000+0000"
}
```

**Airflow callback** (published to the same SNS topic):

```json
{
  "source": "airflow",
  "dag_id": "instacart_ml_pipeline",
  "task_id": "train_model",
  "run_id": "manual__2026-12-21T12:00:00",
  "state": "failed",
  "log_url": "http://.../log?...",
  "logical_date": "2026-12-21T12:00:00"
}
```

To wire a DAG, add a callback that publishes this JSON to the topic. The
EC2 Airflow instance role (`ec2_ecs_runner` in `terraform/ec2_runner.tf`)
also needs `sns:Publish` on the topic ARN.

```python
import json, os
import boto3

def notify_sns(**context):
    ti = context["task_instance"]
    boto3.client("sns", region_name="us-east-2").publish(
        TopicArn=os.environ["NOTIFY_TOPIC_ARN"],
        Subject=f"Airflow {ti.state}: {context['dag'].dag_id}",
        Message=json.dumps({
            "source": "airflow",
            "dag_id": context["dag"].dag_id,
            "task_id": ti.task_id,
            "run_id": context["run_id"],
            "state": ti.state,
            "log_url": ti.log_url,
            "logical_date": str(context.get("logical_date")),
        }),
    )
```

**Daily digest** — EventBridge scheduled event (or `{"source":"digest"}`
published to SNS). Reads the newest report under each prefix and renders
the digest; status is `ATTENTION` when any report has breaches or is
missing, otherwise `OK`.

## Local checks

```bash
cd notifications
go test ./...
go vet ./...
make build          # bin/bootstrap for linux/arm64
make docker-build   # sde-airflow-dev-notifications:local
```

## Live test emails

SES is in the sandbox, so both the sender and each recipient must be verified
before SES will deliver anything. `miloxrr@gmail.com` is verified for sending
and is used as both sender and recipient.

Send a test alarm email through the real handler + SES sender:

```bash
cd notifications
NOTIFY_SENDER=miloxrr@gmail.com NOTIFY_RECIPIENTS=miloxrr@gmail.com \
  go test -tags live -run TestLiveSend -v .
```

The handler also logs `notify.sent` with a SES message ID and an
`[ALARM] notifications-live-test` email arrives.

To render and send the daily digest instead:

```bash
NOTIFY_SENDER=miloxrr@gmail.com NOTIFY_RECIPIENTS=miloxrr@gmail.com \
NOTIFY_TEST_EVENT='{"source":"aws.events","detail-type":"Scheduled Event"}' \
  go test -tags live -run TestLiveSend -v .
```

Set `ML_S3_BUCKET=sde-airflow-dev-ml-559540498216` to include real reports.

The live test is behind the `live` build tag so `go test ./...` never sends
email.

## Deploy and update

The stack is integrated in the root module at
`terraform/notifications.tf`: ECR repo, SNS topic, SES identity, Lambda,
EventBridge digest rule, alarm actions, and Airflow SNS publish permission.
Terraform does **not** build or push the Lambda image, and Lambda rejects
`CreateFunction` if `:latest` is missing. On a first apply (or after a
destroy/recreate of the ECR repo), create the repo first, push the image, then
apply the rest:

```bash
make notifications-push   # creates ECR repo if needed, builds arm64 image, pushes :latest
cd terraform && terraform apply
```

Or manually:

```bash
# 1. Ensure the ECR repository exists (creates only the repo, not the Lambda)
terraform -chdir=terraform apply -target=aws_ecr_repository.notifications

# 2. Build and push an arm64 image (single manifest, no attestation)
REPO=$(terraform -chdir=terraform output -raw notifications_ecr_repository_url 2>/dev/null || \
  aws ecr describe-repositories --region us-east-2 \
    --repository-names sde-airflow-dev-notifications \
    --query 'repositories[0].repositoryUri' --output text)
aws ecr get-login-password --region us-east-2 \
  | docker login --username AWS --password-stdin 559540498216.dkr.ecr.us-east-2.amazonaws.com
docker buildx build --platform linux/arm64 --provenance=false --sbom=false \
  -t "${REPO}:latest" --push notifications

# 3. Apply the Lambda + remaining notifications resources
cd terraform && terraform apply
```

For later image updates the repo already exists, so repeat step 2 (or run
`make notifications-push`) and apply. `--provenance=false --sbom=false` avoids
buildx's multi-platform attestation index, which Lambda rejects.

Invoke the deployed Lambda to test the digest path:

```bash
aws lambda invoke --region us-east-2 \
  --function-name sde-airflow-dev-notifications \
  --payload '{"source":"aws.events","detail-type":"Scheduled Event"}' \
  --cli-binary-format raw-in-base64-out /tmp/notify-resp.json
```

Publish a test Airflow event through SNS:

```bash
aws sns publish --region us-east-2 \
  --topic-arn "$(terraform -chdir=../terraform output -raw notifications_topic_arn)" \
  --subject "Airflow failed: test" \
  --message '{"source":"airflow","dag_id":"instacart_ml_pipeline","state":"failed","run_id":"manual-test"}'
```

The Airflow EC2 role has `sns:Publish` on the topic. Set the Airflow Variable
`NOTIFY_TOPIC_ARN` to the topic ARN (`scripts/set_airflow_vars.sh` does this)
and deploy the updated DAGs to EC2 (`make ec2-airflow-deploy`) so the
`on_failure_callback` / `on_success_callback` wiring is active.

## Measuring notification volume

Every sent email logs one structured line `notify.sent` with `kind`
(`alarm`, `airflow_failed`, `airflow_success`, `digest`) plus metadata.
CloudWatch Logs Insights:

```
fields @timestamp, kind, subject, status
| filter msg = "notify.sent"
| stats count(*) as sent by kind
```

That count — e.g. daily digest (~91/quarter) + scheduled DAG emails + alarm
transitions — is the honest number for "N notifications per quarter"; there
is no invented metric here.
