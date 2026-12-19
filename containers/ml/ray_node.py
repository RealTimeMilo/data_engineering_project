#!/usr/bin/env python3
"""
Start this ECS task as a node in the shared Ray cluster.

The head node (`RAY_NODE_ROLE=head`) hosts the GCS and the dashboard on
:8265. Worker nodes (`RAY_NODE_ROLE=worker`) join it over the Cloud Map DNS
name in `RAY_HEAD_ADDRESS`. The ECS task metadata endpoint is used to discover
the task ENI address so Ray advertises a reachable IP instead of 127.0.0.1.

Run it from the ECS task definition; the container image is the ML training
image, which already has `ray[data,train,default]` installed.
"""

import json
import os
import socket
import subprocess
import sys
import time
import urllib.request

HEAD_PORT = os.getenv("RAY_HEAD_PORT", "6379")
DASHBOARD_PORT = os.getenv("RAY_DASHBOARD_PORT", "8265")
OBJECT_STORE_BYTES = os.getenv("RAY_OBJECT_STORE_BYTES", "300000000")
HEAD_ADDRESS = os.getenv("RAY_HEAD_ADDRESS", "")


def metadata_ip() -> str:
    """Return the task's private ENI address, or "" if it cannot be found."""
    uri = os.getenv("ECS_CONTAINER_METADATA_URI_V4", "")
    if uri:
        try:
            with urllib.request.urlopen(uri, timeout=2) as response:
                metadata = json.load(response)
            for network in metadata.get("Networks", []):
                for address in network.get("IPv4Addresses", []):
                    if address and not address.startswith("127."):
                        return address
        except Exception as exc:  # noqa: BLE001
            print(f"WARNING: ECS metadata lookup failed: {exc}", file=sys.stderr)

    try:
        address = socket.gethostbyname(socket.gethostname())
        if not address.startswith("127."):
            return address
    except OSError:
        pass
    return ""


def base_command() -> list[str]:
    command = [
        "ray",
        "start",
        "--disable-usage-stats",
        f"--object-store-memory={OBJECT_STORE_BYTES}",
    ]
    address = metadata_ip()
    if address:
        command.append(f"--node-ip-address={address}")
    return command


def run_head() -> int:
    command = base_command() + [
        "--head",
        f"--port={HEAD_PORT}",
        "--dashboard-host=0.0.0.0",
        f"--dashboard-port={DASHBOARD_PORT}",
        "--ray-client-server-port=10001",
        "--block",
    ]
    print(f"Starting Ray head: {' '.join(command)}", flush=True)
    return subprocess.call(command)


def run_worker() -> int:
    if not HEAD_ADDRESS:
        print("RAY_HEAD_ADDRESS is required for a worker node", file=sys.stderr)
        return 2

    command = base_command() + [f"--address={HEAD_ADDRESS}", "--block"]
    print(f"Starting Ray worker: {' '.join(command)}", flush=True)

    # The head may still be starting when this task is placed. Retry instead of
    # letting the ECS deployment circuit breaker roll the service back.
    attempts = int(os.getenv("RAY_JOIN_ATTEMPTS", "60"))
    delay = int(os.getenv("RAY_JOIN_RETRY_SECONDS", "5"))
    for attempt in range(1, attempts + 1):
        returncode = subprocess.call(command)
        print(
            f"ray start exited with {returncode}; retrying ({attempt}/{attempts})",
            flush=True,
        )
        subprocess.call(
            ["ray", "stop", "--force"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(delay)
    return 1


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "print-ip":
        print(metadata_ip())
        return 0

    role = os.getenv("RAY_NODE_ROLE", "worker")
    if role == "head":
        return run_head()
    return run_worker()


if __name__ == "__main__":
    sys.exit(main())
