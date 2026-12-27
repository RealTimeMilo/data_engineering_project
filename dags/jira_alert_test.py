"""Temporary DAG used to verify the Jira failure alert integration."""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from lib.notifications import notify_failure


def fail_task() -> None:
    raise RuntimeError("Intentional test failure for Jira alert verification")


with DAG(
    dag_id="jira_alert_test",
    description="Temporary DAG that intentionally fails to verify Jira alerts",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "owner": "ml-platform-team",
        "retries": 0,
        "on_failure_callback": notify_failure,
    },
    tags=["test", "jira", "temporary"],
) as dag:
    PythonOperator(
        task_id="fail_task",
        python_callable=fail_task,
    )
