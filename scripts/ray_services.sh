#!/usr/bin/env bash
#
# Scale the shared Ray head/worker ECS services on demand.
#
# Terraform keeps ray-head and ray-worker at desired_count 0 so Fargate isn't
# billed 24/7. Bring them up before `preprocess`/`train`, and take them back
# down afterwards. The instacart_ml_pipeline DAG does this automatically; use
# this script for manual runs, scripts/run_ml_pipeline.sh, or the Ray dashboard.
#
# Usage:
#   scripts/ray_services.sh up       # head + worker desired=1, wait until stable
#   scripts/ray_services.sh down     # worker + head desired=0, wait until stopped
#   scripts/ray_services.sh status   # show head/worker service state
#
# Environment overrides:
#   AWS_REGION, ML_CLUSTER, RAY_HEAD_SERVICE, RAY_WORKER_SERVICE,
#   RAY_WORKER_COUNT (default 1)
set -uo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
TF=(terraform "-chdir=$ROOT_DIR/terraform")
REGION=${AWS_REGION:-us-east-2}
WORKER_COUNT=${RAY_WORKER_COUNT:-1}

cluster_name() {
  if [[ -n "${ML_CLUSTER:-}" ]]; then
    printf '%s\n' "$ML_CLUSTER"
    return 0
  fi
  "${TF[@]}" output -raw ml_ecs_cluster_name 2>/dev/null
}

service_name() {
  local override=$1 output=$2
  if [[ -n "$override" ]]; then
    printf '%s\n' "$override"
    return 0
  fi
  "${TF[@]}" output -raw "$output" 2>/dev/null
}

CLUSTER=$(cluster_name)
if [[ -z "$CLUSTER" ]]; then
  echo "cannot determine the ECS cluster; set ML_CLUSTER or run terraform apply" >&2
  exit 1
fi
HEAD=$(service_name "${RAY_HEAD_SERVICE:-}" ray_head_service_name)
WORKER=$(service_name "${RAY_WORKER_SERVICE:-}" ray_worker_service_name)
if [[ -z "$HEAD" || -z "$WORKER" ]]; then
  echo "cannot determine Ray service names; check terraform outputs" >&2
  exit 1
fi

set_desired() {
  local service=$1 count=$2
  aws ecs update-service \
    --region "$REGION" \
    --cluster "$CLUSTER" \
    --service "$service" \
    --desired-count "$count" \
    --query 'service.[serviceName,desiredCount]' \
    --output text >/dev/null
}

wait_stable() {
  local delay=5 attempts=60 i=0
  while (( i < attempts )); do
    local state
    state=$(aws ecs describe-services \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --services "$HEAD" "$WORKER" \
      --query 'services[].[desiredCount,runningCount,pendingCount,deployments[0].rolloutState]' \
      --output text 2>/dev/null) || state=""
    if [[ -n "$state" ]] && awk -v head="$HEAD" -v worker="$WORKER" '
      BEGIN { ok = 1 }
      {
        desired = $1; running = $2; pending = $3; rollout = $4
        if (rollout != "COMPLETED" || running != desired || pending != 0) ok = 0
      }
      END { exit(ok ? 0 : 1) }
    ' <<<"$state"; then
      return 0
    fi
    i=$((i + 1))
    sleep "$delay"
  done
  echo "timed out waiting for Ray head/worker services to stabilize" >&2
  return 1
}

case "${1:-status}" in
  up)
    echo "Scaling Ray up: $HEAD=1, $WORKER=$WORKER_COUNT"
    set_desired "$HEAD" 1 || exit 1
    set_desired "$WORKER" "$WORKER_COUNT" || exit 1
    wait_stable || exit 1
    echo "Ray head/worker are running."
    ;;
  down)
    echo "Scaling Ray down: $WORKER=0, $HEAD=0"
    set_desired "$WORKER" 0 || exit 1
    set_desired "$HEAD" 0 || exit 1
    wait_stable || exit 1
    echo "Ray head/worker are stopped."
    ;;
  status)
    aws ecs describe-services \
      --region "$REGION" \
      --cluster "$CLUSTER" \
      --services "$HEAD" "$WORKER" \
      --query 'services[].{name:serviceName,desired:desiredCount,running:runningCount,pending:pendingCount,rollout:deployments[0].rolloutState}' \
      --output table
    ;;
  -h | --help)
    sed -n '2,22p' "$0"
    ;;
  *)
    echo "unknown action: ${1:-}" >&2
    echo "usage: $0 up|down|status" >&2
    exit 2
    ;;
esac
