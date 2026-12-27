"""
Batch scoring with the promoted ``models/instacart/latest`` model.

Runs independently of ``instacart_ml_pipeline`` so it can score with the
current production model while a new one is training. Results are written to
``ml_analytics.model_predictions`` (run stage ``batch_score``) and summarised
under ``models/instacart/batch_scoring/<run>.json``.

Set ``ML_BATCH_SCORE_SCHEDULE`` (a cron expression) to schedule it; it is
manual by default to match the training DAG.

Required Airflow Variables (same as the training DAG):
    ML_ECS_CLUSTER, ML_SUBNET_IDS, ML_SECURITY_GROUP, ML_TASK_DEF_BATCH_SCORE
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.atlassian.jira.notifications.jira import (
    send_jira_notification,
)

from lib.notifications import notify_failure, notify_success

AWS_CONN_ID = Variable.get("ML_AWS_CONN_ID", default_var=None)
CLUSTER = Variable.get("ML_ECS_CLUSTER", default_var="sde-airflow-dev-ml")
CONTAINER_NAME = Variable.get("ML_CONTAINER_NAME", default_var="ml-task")
SUBNETS = [s for s in Variable.get("ML_SUBNET_IDS", default_var="").split(",") if s]
SECURITY_GROUP = Variable.get("ML_SECURITY_GROUP", default_var="")
AWS_REGION = Variable.get("ML_AWS_REGION", default_var="us-east-2")
MLFLOW_EXPERIMENT = Variable.get("MLFLOW_EXPERIMENT_NAME", default_var="")
SCHEDULE = Variable.get("ML_BATCH_SCORE_SCHEDULE", default_var=None)

DAG_ID = "instacart_batch_scoring"

TASK_DEFS = {
    "batch_score": Variable.get(
        "ML_TASK_DEF_BATCH_SCORE",
        default_var="sde-airflow-dev-ml-batch_score",
    ),
}

NETWORK_CONFIGURATION = {
    "awsvpcConfiguration": {
        "subnets": SUBNETS,
        "securityGroups": [SECURITY_GROUP] if SECURITY_GROUP else [],
        "assignPublicIp": "ENABLED",
    }
}

default_args = {
    "owner": "ml-platform-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "on_failure_callback": notify_failure,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def ml_task(
    task_id: str,
    step: str,
    command: list[str],
    extra_env: list[dict],
) -> EcsRunTaskOperator:
    """Launch a scoring step as an ECS task with Airflow-templated overrides."""
    environment = [
        {
            "name": "ML_RUN_ID",
            "value": (
                "{{ dag_run.run_id | replace(':', '-') | replace('+', '-') "
                "| replace('.', '-') }}"
            ),
        },
        {"name": "ML_DAG_ID", "value": DAG_ID},
        {"name": "MLFLOW_RUN_NAME", "value": "{{ dag_run.run_id }}"},
        *extra_env,
    ]
    if MLFLOW_EXPERIMENT:
        environment.append(
            {"name": "MLFLOW_EXPERIMENT_NAME", "value": MLFLOW_EXPERIMENT}
        )

    return EcsRunTaskOperator(
        task_id=task_id,
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        cluster=CLUSTER,
        task_definition=TASK_DEFS[step],
        launch_type="FARGATE",
        container_name=CONTAINER_NAME,
        awslogs_stream_prefix=f"ecs/{step}/{CONTAINER_NAME}",
        overrides={
            "containerOverrides": [
                {
                    "name": CONTAINER_NAME,
                    "command": command,
                    "environment": environment,
                }
            ]
        },
        network_configuration=NETWORK_CONFIGURATION,
        awslogs_group=f"/sde-airflow/dev/ecs-airflow/ml/{step}",
        awslogs_region=AWS_REGION,
        awslogs_fetch_interval=timedelta(seconds=10),
        deferrable=False,
        reattach=True,
    )


with DAG(
    dag_id=DAG_ID,
    description="Score candidates with the promoted latest model",
    default_args=default_args,
    schedule=SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_success_callback=notify_success,
    tags=["ml", "instacart", "scoring", "ecs"],
    params={
        "split": "test",
        "limit": 0,
    },
) as dag:

    score = ml_task(
        "score_latest_model",
        "batch_score",
        ["python", "batch_score.py"],
        [
            {"name": "ML_BATCH_SCORE_SPLIT", "value": "{{ params.split }}"},
            {"name": "ML_BATCH_SCORE_LIMIT", "value": "{{ params.limit }}"},
        ],
    )
