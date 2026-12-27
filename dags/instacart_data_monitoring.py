"""
Data + model monitoring, running independently of the training pipeline.

Two ECS tasks execute in parallel:

* ``validate_features`` checks the feature parquet for nulls, label balance and
  train/test drift (PSI), then writes ``features/instacart/quality/<run>.json``.
* ``monitor_model`` compares the latest successful ``instacart_ml_pipeline``
  run against the one before it and flags stale models or low ROC-AUC.

Neither task depends on ``instacart_ml_pipeline``, so this DAG can run while a
training run is in flight. Set ``ML_DQ_SCHEDULE`` (a cron expression) to
schedule it; it is manual by default to match the training DAG.

Required Airflow Variables (same as the training DAG):
    ML_ECS_CLUSTER, ML_SUBNET_IDS, ML_SECURITY_GROUP,
    ML_TASK_DEF_DATA_QUALITY, ML_TASK_DEF_MODEL_MONITOR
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
SCHEDULE = Variable.get("ML_DQ_SCHEDULE", default_var=None)

DAG_ID = "instacart_data_monitoring"

TASK_DEFS = {
    "data_quality": Variable.get(
        "ML_TASK_DEF_DATA_QUALITY",
        default_var="sde-airflow-dev-ml-data_quality",
    ),
    "model_monitor": Variable.get(
        "ML_TASK_DEF_MODEL_MONITOR",
        default_var="sde-airflow-dev-ml-model_monitor",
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
    run_suffix: str = "",
) -> EcsRunTaskOperator:
    """Launch a monitoring step as an ECS task with Airflow-templated overrides."""
    run_id = (
        "{{ dag_run.run_id | replace(':', '-') | replace('+', '-') "
        "| replace('.', '-') }}"
    )
    if run_suffix:
        run_id = f"{run_id}-{run_suffix}"

    environment = [
        {"name": "ML_RUN_ID", "value": run_id},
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
    description="Validate feature quality and monitor the latest promoted model",
    default_args=default_args,
    schedule=SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    on_success_callback=notify_success,
    tags=["ml", "instacart", "monitoring", "ecs"],
    params={
        "psi_threshold": 0.2,
        "max_null_fraction": 0.05,
        "max_model_age_hours": 168,
        "min_roc_auc": 0.6,
        "fail_on_threshold": "false",
    },
) as dag:

    t_quality = ml_task(
        "validate_features",
        "data_quality",
        ["python", "data_quality.py"],
        [
            {"name": "ML_DQ_PSI_THRESHOLD", "value": "{{ params.psi_threshold }}"},
            {
                "name": "ML_DQ_MAX_NULL_FRACTION",
                "value": "{{ params.max_null_fraction }}",
            },
            {
                "name": "ML_DQ_FAIL_ON_THRESHOLD",
                "value": "{{ params.fail_on_threshold }}",
            },
        ],
        run_suffix="data-quality",
    )

    t_model = ml_task(
        "monitor_model",
        "model_monitor",
        ["python", "model_monitor.py"],
        [
            {
                "name": "MODEL_MONITOR_MAX_AGE_HOURS",
                "value": "{{ params.max_model_age_hours }}",
            },
            {
                "name": "MODEL_MONITOR_MIN_ROC_AUC",
                "value": "{{ params.min_roc_auc }}",
            },
            {
                "name": "MODEL_MONITOR_FAIL_ON_THRESHOLD",
                "value": "{{ params.fail_on_threshold }}",
            },
        ],
        run_suffix="model-monitor",
    )

    # No dependency edge: both checks run in parallel.
