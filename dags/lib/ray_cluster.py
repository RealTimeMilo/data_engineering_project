"""Helpers to scale the shared Ray head/worker ECS services.

Used by the training DAG (automatic up/down around preprocess/train) and by the
manual/scheduled control DAGs in ``dags/ray_cluster_control.py``.
"""

from __future__ import annotations

import boto3


def _waiter_wait(
    client,
    cluster: str,
    services: list[str],
    delay: int,
    max_attempts: int,
) -> None:
    client.get_waiter("services_stable").wait(
        cluster=cluster,
        services=services,
        WaiterConfig={"Delay": delay, "MaxAttempts": max_attempts},
    )


def scale_ray_up(
    cluster: str,
    head_service: str,
    worker_service: str,
    region_name: str,
    head_count: int = 1,
    worker_count: int = 1,
    delay: int = 10,
    max_attempts: int = 60,
) -> None:
    """Scale the Ray services up and wait until ECS reports them stable."""
    client = boto3.client("ecs", region_name=region_name)
    client.update_service(
        cluster=cluster, service=head_service, desiredCount=head_count
    )
    client.update_service(
        cluster=cluster, service=worker_service, desiredCount=worker_count
    )
    _waiter_wait(
        client,
        cluster,
        [head_service, worker_service],
        delay,
        max_attempts,
    )


def scale_ray_down(
    cluster: str,
    head_service: str,
    worker_service: str,
    region_name: str,
    delay: int = 10,
    max_attempts: int = 30,
) -> None:
    """Scale the Ray services down to 0 so Fargate stops billing."""
    client = boto3.client("ecs", region_name=region_name)
    for service in (worker_service, head_service):
        client.update_service(cluster=cluster, service=service, desiredCount=0)
    try:
        _waiter_wait(
            client,
            cluster,
            [head_service, worker_service],
            delay,
            max_attempts,
        )
    except Exception as exc:  # noqa: BLE001
        # Scaling to 0 was already requested; don't fail the DAG if draining
        # takes a little longer than the waiter timeout.
        print(f"warning: Ray services still draining: {exc}")
