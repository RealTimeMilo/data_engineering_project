"""Publish Airflow lifecycle events to the platform notifications SNS topic.

The Go Lambda subscribed to the topic renders the event and sends the email
through SES. Set the Airflow Variable ``NOTIFY_TOPIC_ARN`` (or env var of the
same name) to enable publishing. If it is unset, callbacks are a no-op.
"""

from __future__ import annotations

import json
import logging
import os

import boto3
from airflow.models import Variable

logger = logging.getLogger(__name__)


def _topic_arn() -> str:
    return (
        os.getenv("NOTIFY_TOPIC_ARN", "")
        or Variable.get("NOTIFY_TOPIC_ARN", default_var="")
        or ""
    ).strip()


def _attr(obj, name, default=""):
    if obj is None:
        return default
    value = getattr(obj, name, None)
    if value is None and isinstance(obj, dict):
        value = obj.get(name)
    return default if value is None else value


def _publish(state: str, context: dict) -> None:
    topic_arn = _topic_arn()
    if not topic_arn:
        logger.info("NOTIFY_TOPIC_ARN is not set; skipping Airflow %s notification", state)
        return

    region = Variable.get(
        "ML_AWS_REGION",
        default_var=os.getenv("AWS_REGION", "us-east-2"),
    )
    dag_run = context.get("dag_run")
    ti = context.get("task_instance")
    dag = context.get("dag")

    dag_id = (
        _attr(dag, "dag_id")
        or _attr(dag_run, "dag_id")
        or context.get("dag_id", "")
    )
    run_id = _attr(dag_run, "run_id") or context.get("run_id", "")
    task_id = _attr(ti, "task_id") if ti is not None else ""
    log_url = _attr(ti, "log_url") if ti is not None else ""
    logical_date = context.get("logical_date") or _attr(dag_run, "logical_date")
    if logical_date is not None and hasattr(logical_date, "isoformat"):
        logical_date = logical_date.isoformat()
    elif logical_date is not None:
        logical_date = str(logical_date)

    payload = {
        "source": "airflow",
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "state": state,
        "log_url": log_url,
        "logical_date": logical_date or "",
    }
    subject = f"Airflow {state}: {dag_id}"[:100]

    try:
        boto3.client("sns", region_name=region).publish(
            TopicArn=topic_arn,
            Subject=subject,
            Message=json.dumps(payload),
        )
        logger.info(
            "published Airflow %s notification for %s (%s)",
            state,
            dag_id,
            run_id,
        )
    except Exception:  # noqa: BLE001
        # Notification failures must not change the DAG run result.
        logger.exception("failed to publish Airflow %s notification", state)


def notify_failure(context=None, **kwargs) -> None:
    """DAG/task failure callback."""
    _publish("failed", context or kwargs)


def notify_success(context=None, **kwargs) -> None:
    """DAG success callback."""
    _publish("success", context or kwargs)
