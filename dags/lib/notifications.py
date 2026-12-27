"""Publish Airflow lifecycle events to the notifications SNS topic and Jira.

Failure callbacks publish to SNS (email via the notifications Lambda) and open
a Jira issue for on-call triage. Jira alerts use the Airflow HTTP connection
``JIRA_CONN_ID`` (default ``my-jira-conn``) and the project/issue-type IDs
from ``JIRA_PROJECT_ID`` / ``JIRA_ISSUE_TYPE_ID``. Set the Airflow Variable
``NOTIFY_TOPIC_ARN`` (or env var of the same name) to enable SNS publishing;
if it is unset, SNS publishing is a no-op. Jira failures are logged without
changing the DAG run result.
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


def _setting(name: str, default: str) -> str:
    return (
        os.getenv(name, "")
        or Variable.get(name, default_var=default)
        or ""
    ).strip()


def _int_setting(name: str, default: int) -> int:
    raw = _setting(name, str(default))
    try:
        return int(raw)
    except ValueError:
        logger.warning("Invalid integer for %s=%r; using %s", name, raw, default)
        return default


def notify_jira_failure(context=None, **kwargs) -> None:
    """Open a Jira issue when a DAG run fails.

    Configured through Airflow Variables (or matching environment variables):
    ``JIRA_CONN_ID``, ``JIRA_PROJECT_ID``, ``JIRA_ISSUE_TYPE_ID``. Notification
    failures are logged and never change the DAG run result.
    """
    ctx = context or kwargs
    dag = ctx.get("dag")
    dag_run = ctx.get("dag_run")
    ti = ctx.get("task_instance")

    dag_id = (
        _attr(dag, "dag_id")
        or _attr(dag_run, "dag_id")
        or ctx.get("dag_id", "")
    )
    task_id = _attr(ti, "task_id") if ti is not None else ""
    run_id = _attr(dag_run, "run_id") or ctx.get("run_id", "")
    log_url = _attr(ti, "log_url") if ti is not None else ""
    logical_date = ctx.get("logical_date") or _attr(
        dag_run, "logical_date"
    )
    if logical_date is not None and hasattr(logical_date, "isoformat"):
        logical_date = logical_date.isoformat()
    elif logical_date is not None:
        logical_date = str(logical_date)
    ds = ctx.get("ds") or logical_date or "unknown"

    jira_conn_id = _setting("JIRA_CONN_ID", "my-jira-conn")
    project_id = _int_setting("JIRA_PROJECT_ID", 10001)
    issue_type_id = _int_setting("JIRA_ISSUE_TYPE_ID", 10004)

    summary = f"Pipeline failed: {dag_id}"
    description = (
        f"Task {task_id} failed on {ds}.\n"
        f"DAG: {dag_id}\n"
        f"Run ID: {run_id}\n"
        f"Logical date: {logical_date or 'unknown'}\n"
        f"Log URL: {log_url}"
    )

    try:
        # Imported lazily so DAG parsing still succeeds if the optional provider
        # is not installed in a local development environment.
        from airflow.providers.atlassian.jira.notifications.jira import (
            send_jira_notification,
        )

        alert_jsm = send_jira_notification(
            jira_conn_id=jira_conn_id,
            summary=summary,
            description=description,
            project_id=project_id,
            issue_type_id=issue_type_id,
        )
        alert_jsm.notify(ctx)
        logger.info(
            "opened Jira alert for failed DAG %s (%s) in project %s",
            dag_id,
            run_id,
            project_id,
        )
    except Exception:  # noqa: BLE001
        # On-call integration failures must not mask the DAG failure.
        logger.exception(
            "failed to open Jira alert for DAG %s (%s)", dag_id, run_id
        )


def notify_failure(context=None, **kwargs) -> None:
    """DAG/task failure callback (SNS email + Jira on-call alert)."""
    ctx = context or kwargs
    _publish("failed", ctx)
    notify_jira_failure(ctx)


def notify_success(context=None, **kwargs) -> None:
    """DAG success callback."""
    _publish("success", context or kwargs)
