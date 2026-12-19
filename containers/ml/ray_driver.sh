#!/bin/sh
#
# Join the shared Ray cluster as a driver-only node, then run the task command.
#
#   sh ray_driver.sh python preprocess.py
#
# The driver node advertises zero CPUs, so Ray Data/Train work is scheduled on
# the long-lived head/worker services instead of inside this short-lived ECS
# task. The job still shows up in the shared dashboard at :8265.
set -u

if [ -z "${RAY_HEAD_ADDRESS:-}" ]; then
  echo "RAY_HEAD_ADDRESS is not set; cannot join the shared Ray cluster" >&2
  exit 2
fi

attempts=${RAY_JOIN_ATTEMPTS:-30}
delay=${RAY_JOIN_RETRY_SECONDS:-5}
object_store=${RAY_OBJECT_STORE_BYTES:-300000000}
node_ip=$(python ray_node.py print-ip 2>/dev/null || true)

start_node() {
  if [ -n "$node_ip" ]; then
    ray start \
      --address="${RAY_HEAD_ADDRESS}" \
      --node-ip-address="${node_ip}" \
      --num-cpus=0 \
      --object-store-memory="${object_store}" \
      --disable-usage-stats
  else
    ray start \
      --address="${RAY_HEAD_ADDRESS}" \
      --num-cpus=0 \
      --object-store-memory="${object_store}" \
      --disable-usage-stats
  fi
}

i=1
while [ "$i" -le "$attempts" ]; do
  if start_node; then
    exec "$@"
  fi
  echo "waiting for the Ray head at ${RAY_HEAD_ADDRESS} (attempt ${i}/${attempts})" >&2
  ray stop --force >/dev/null 2>&1 || true
  sleep "$delay"
  i=$((i + 1))
done

echo "could not join the Ray head at ${RAY_HEAD_ADDRESS}" >&2
exit 1
