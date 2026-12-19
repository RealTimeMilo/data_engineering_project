#!/usr/bin/env bash
#
# Port-forward the shared Ray dashboard (:8265) through the EC2 bastion.
# The Ray head runs as the `<cluster>-ray-head` ECS service and hosts the
# dashboard for every pipeline job that joins the cluster; the head security
# group only allows :8265 from the bastion, so this tunnel is the supported
# way to open it.
#
#   scripts/ray_dashboard.sh                 # Ray head task
#   scripts/ray_dashboard.sh --task <task-id>
#   scripts/ray_dashboard.sh --open
#   scripts/ray_dashboard.sh status
#   scripts/ray_dashboard.sh stop
#
# Environment overrides:
#   RAY_ECS_CLUSTER            ECS cluster (default: terraform output)
#   RAY_DASHBOARD_LOCAL_PORT   local port (default: 8265)
#   RAY_DASHBOARD_REMOTE_PORT  task port (default: 8265)
#   RAY_DASHBOARD_OPEN=1       open the browser after starting the tunnel
#
set -uo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
TF=(terraform "-chdir=$ROOT_DIR/terraform")
REGION=${AWS_REGION:-us-east-2}
LOCAL_PORT=${RAY_DASHBOARD_LOCAL_PORT:-8265}
REMOTE_PORT=${RAY_DASHBOARD_REMOTE_PORT:-8265}
PIDFILE=/tmp/ray_dashboard_tunnel.pid
KEYFILE=/tmp/ray_dashboard_key.pem
LOGFILE=/tmp/ray_dashboard_tunnel.log

usage() {
  cat <<'EOF'
Port-forward the shared Ray dashboard (:8265) through the EC2 bastion.
The Ray head runs as the `<cluster>-ray-head` ECS service and hosts the
dashboard for every pipeline job that joins the cluster.

  scripts/ray_dashboard.sh                 # Ray head task
  scripts/ray_dashboard.sh --task <task-id>
  scripts/ray_dashboard.sh --open
  scripts/ray_dashboard.sh status
  scripts/ray_dashboard.sh stop

Environment overrides:
  RAY_ECS_CLUSTER            ECS cluster (default: terraform output)
  RAY_DASHBOARD_LOCAL_PORT   local port (default: 8265)
  RAY_DASHBOARD_REMOTE_PORT  task port (default: 8265)
  RAY_DASHBOARD_OPEN=1       open the browser after starting the tunnel
EOF
}

port_open() {
  nc -z -G 2 -w 2 127.0.0.1 "$LOCAL_PORT" >/dev/null 2>&1
}

cluster_name() {
  if [[ -n "${RAY_ECS_CLUSTER:-}" ]]; then
    printf '%s\n' "$RAY_ECS_CLUSTER"
    return 0
  fi
  "${TF[@]}" output -raw ml_ecs_cluster_name 2>/dev/null
}

# Print: task_id <TAB> family <TAB> private_ip <TAB> started_at
task_info() {
  local family_filter=$1
  local task_filter=$2
  local cluster arns

  cluster=$(cluster_name)
  if [[ -z "$cluster" ]]; then
    echo "cannot determine the ECS cluster; set RAY_ECS_CLUSTER or run terraform apply" >&2
    return 1
  fi

  arns=$(aws ecs list-tasks \
    --region "$REGION" \
    --cluster "$cluster" \
    --desired-status RUNNING \
    --query 'taskArns[]' \
    --output text 2>/dev/null) || {
    echo "aws ecs list-tasks failed for cluster $cluster" >&2
    return 1
  }
  arns=$(printf '%s' "$arns" | tr '\n' ' ')
  if [[ -z "${arns// /}" || "$arns" == "None" ]]; then
    echo "no running tasks in $cluster" >&2
    return 1
  fi

  # shellcheck disable=SC2086 # task ARNs contain no spaces
  aws ecs describe-tasks \
    --region "$REGION" \
    --cluster "$cluster" \
    --tasks $arns \
    --output json |
    python3 -c '
import json
import sys

family_filter, task_filter = sys.argv[1], sys.argv[2]
default_families = ("ray-head",)

rows = []
for task in json.load(sys.stdin).get("tasks", []):
    arn = task.get("taskArn", "")
    task_id = arn.rsplit("/", 1)[-1]
    family = task.get("taskDefinitionArn", "").rsplit("/", 1)[-1].split(":")[0]

    if task_filter:
        if not (arn == task_filter or task_id == task_filter
                or task_id.startswith(task_filter)):
            continue
    elif family_filter:
        if not (family == family_filter or family.endswith("-" + family_filter)):
            continue
    elif not any(family == f or family.endswith("-" + f)
                 for f in default_families):
        continue

    private_ip = ""
    for attachment in task.get("attachments") or []:
        for detail in attachment.get("details") or []:
            if detail.get("name") == "privateIPv4Address":
                private_ip = detail.get("value", "")
                break
        if private_ip:
            break
    if not private_ip:
        continue

    rows.append((task.get("startedAt", ""), task_id, family, private_ip))

if not rows:
    family_label = family_filter or "any"
    task_label = task_filter or "any"
    print(
        "no running task matched "
        f"(family={family_label}, task={task_label}); "
        "check `make ray-cluster-status` and wait for the Ray head to start",
        file=sys.stderr,
    )
    sys.exit(3)

rows.sort(reverse=True)
_, task_id, family, private_ip = rows[0]
print(f"{task_id}\t{family}\t{private_ip}\t{rows[0][0]}")
' "$family_filter" "$task_filter"
}

stop_tunnel() {
  if [[ ! -f "$PIDFILE" ]]; then
    echo "no tunnel pid file; nothing to stop"
    return 0
  fi
  local pid
  pid=$(cat "$PIDFILE")
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    echo "stopped tunnel pid=$pid"
  else
    echo "removing stale pid file (pid=$pid)"
  fi
  rm -f "$PIDFILE"
}

status_tunnel() {
  if port_open; then
    echo "tunnel is up: http://localhost:${LOCAL_PORT}"
  else
    echo "tunnel is down"
  fi
  if [[ -f "$PIDFILE" ]]; then
    local pid
    pid=$(cat "$PIDFILE")
    if kill -0 "$pid" 2>/dev/null; then
      echo "pid=$pid"
    else
      echo "pid file is stale (pid=$pid)"
    fi
  fi
  local info
  if info=$(task_info "${FAMILY:-}" "${TASK:-}" 2>/dev/null); then
    IFS=$'\t' read -r task_id family ip _ <<<"$info"
    echo "target task: ${family} ${task_id} (${ip})"
  fi
}

start_tunnel() {
  if port_open; then
    echo "tunnel already up on localhost:${LOCAL_PORT} (run '$0 stop' first to switch tasks)"
    return 0
  fi

  local info task_id family ip started cluster dns
  info=$(task_info "$FAMILY" "$TASK") || return $?
  IFS=$'\t' read -r task_id family ip started <<<"$info"

  cluster=$(cluster_name)
  dns=$("${TF[@]}" output -raw ec2_public_dns 2>/dev/null) || {
    echo "cannot read ec2_public_dns; is the EC2 bastion deployed?" >&2
    return 1
  }
  if [[ -z "$dns" ]]; then
    echo "ec2_public_dns is empty; run terraform apply first" >&2
    return 1
  fi

  "${TF[@]}" output -raw private_key >"$KEYFILE" 2>/dev/null || {
    echo "cannot read the EC2 private key from terraform output" >&2
    return 1
  }
  chmod 600 "$KEYFILE"

  echo "Forwarding localhost:${LOCAL_PORT} -> ${ip}:${REMOTE_PORT} via ubuntu@${dns}"
  echo "Task: ${family} ${task_id} (cluster ${cluster})"
  nohup ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes \
    -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 \
    -i "$KEYFILE" -N \
    -L "${LOCAL_PORT}:${ip}:${REMOTE_PORT}" "ubuntu@${dns}" \
    >"$LOGFILE" 2>&1 &
  local pid=$!
  disown "$pid" 2>/dev/null || true
  echo "$pid" >"$PIDFILE"

  sleep 1
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "tunnel failed; see ${LOGFILE}" >&2
    cat "$LOGFILE" >&2
    rm -f "$PIDFILE"
    return 1
  fi

  echo "Ray dashboard: http://localhost:${LOCAL_PORT}"
  echo "The tunnel is tied to this head task; re-run the script after it is replaced."
  if [[ "${RAY_DASHBOARD_OPEN:-0}" == "1" ]]; then
    if command -v open >/dev/null 2>&1; then
      open "http://localhost:${LOCAL_PORT}"
    elif command -v xdg-open >/dev/null 2>&1; then
      xdg-open "http://localhost:${LOCAL_PORT}"
    fi
  fi
}

ACTION=start
FAMILY=""
TASK=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    start | stop | status)
      ACTION=$1
      shift
      ;;
    --family)
      if [[ $# -lt 2 ]]; then
        echo "--family requires a value" >&2
        exit 2
      fi
      FAMILY=$2
      shift 2
      ;;
    --task)
      if [[ $# -lt 2 ]]; then
        echo "--task requires a value" >&2
        exit 2
      fi
      TASK=$2
      shift 2
      ;;
    --port)
      if [[ $# -lt 2 ]]; then
        echo "--port requires a value" >&2
        exit 2
      fi
      LOCAL_PORT=$2
      shift 2
      ;;
    --open)
      RAY_DASHBOARD_OPEN=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$ACTION" in
  start) start_tunnel ;;
  stop) stop_tunnel ;;
  status) status_tunnel ;;
esac
