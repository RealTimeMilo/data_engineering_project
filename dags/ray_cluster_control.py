"""
Manual or scheduled control of the shared Ray head/worker ECS services.

Two one-task DAGs so up and down can have independent schedules:

* ``ray_cluster_up``   - scale Ray head + workers up and wait until stable.
* ``ray_cluster_down`` - scale Ray workers + head back to 0.

Both are manual by default (``schedule=None``). Trigger them now from the
Airflow UI or CLI:

    airflow dags trigger ray_cluster_up
    airflow dags trigger ray_cluster_up --conf '{"worker_count": 2}'
    airflow dags trigger ray_cluster_down

To schedule them, set the Airflow Variables (cron is UTC):

    ML_RAY_UP_SCHEDULE    e.g. "0 14 * * 1-5"  (8am CST weekdays)
    ML_RAY_DOWN_SCHEDULE  e.g. "0 2 * * 2-6"   (8pm CST weekdays)

Leave either empty/None to keep that action manual. Changing a Variable takes
effect after the DAG processor re-parses the DAGs.

Shared settings:
    ML_ECS_CLUSTER, ML_AWS_REGION,
    ML_RAY_HEAD_SERVICE, ML_RAY_WORKER_SERVICE, ML_RAY_WORKER_COUNT

The training DAG (``instacart_ml_pipeline``) also scales Ray up/down on its
own; these DAGs are for running Ray outside a training run (e.g. dashboard or
ad-hoc work).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.atlassian.jira.notifications.jira import (
    send_jira_notification,
)
from airflow.providers.standard.operators.python import PythonOperator

from lib.notifications import notify_failure, notify_success
from lib.ray_cluster import scale_ray_down as _scale_ray_down
from lib.ray_cluster import scale_ray_up as _scale_ray_up

CLUSTER = Variable.get("ML_ECS_CLUSTER", default_var="sde-airflow-dev-ml")
AWS_REGION = Variable.get("ML_AWS_REGION", default_var="us-east-2")
RAY_HEAD_SERVICE = Variable.get(
    "ML_RAY_HEAD_SERVICE", default_var=f"{CLUSTER}-ray-head"
)
RAY_WORKER_SERVICE = Variable.get(
    "ML_RAY_WORKER_SERVICE", default_var=f"{CLUSTER}-ray-worker"
)
RAY_WORKER_COUNT = int(Variable.get("ML_RAY_WORKER_COUNT", default_var="1"))

RAY_UP_SCHEDULE = (
    Variable.get("ML_RAY_UP_SCHEDULE", default_var=None) or None
)
RAY_DOWN_SCHEDULE = (
    Variable.get("ML_RAY_DOWN_SCHEDULE", default_var=None) or None
)

default_args = {
    "owner": "ml-platform-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def _option(conf: dict, params: dict, key: str, default):
    if key in conf:
        return conf[key]
    if key in params:
        return params[key]
    return default


def scale_ray_up_task(**context):
    """Scale Ray head/worker up using run conf/params overrides."""
    dag_run = context.get("dag_run")
    conf = (dag_run.conf if dag_run is not None else None) or {}
    params = context.get("params") or {}
    worker_count = int(_option(conf, params, "worker_count", RAY_WORKER_COUNT))
    if worker_count < 0:
        raise ValueError(f"worker_count must be >= 0, got {worker_count}")
    _scale_ray_up(
        cluster=CLUSTER,
        head_service=RAY_HEAD_SERVICE,
        worker_service=RAY_WORKER_SERVICE,
        region_name=AWS_REGION,
        worker_count=worker_count,
    )


def scale_ray_down_task(**_) -> None:
    """Scale Ray head/worker down to 0."""
    _scale_ray_down(
        cluster=CLUSTER,
        head_service=RAY_HEAD_SERVICE,
        worker_service=RAY_WORKER_SERVICE,
        region_name=AWS_REGION,
    )


with DAG(
    dag_id="ray_cluster_up",
    description="Scale the shared Ray head/worker ECS services up",
    default_args=default_args,
    schedule=RAY_UP_SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    on_failure_callback=notify_failure,
    on_success_callback=notify_success,
    tags=["ml", "ray", "ecs", "ops"],
    params={"worker_count": RAY_WORKER_COUNT},
) as ray_cluster_up:
    PythonOperator(
        task_id="scale_ray_up",
        python_callable=scale_ray_up_task,
    )

with DAG(
    dag_id="ray_cluster_down",
    description="Scale the shared Ray head/worker ECS services down to 0",
    default_args=default_args,
    schedule=RAY_DOWN_SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    on_failure_callback=notify_failure,
    on_success_callback=notify_success,
    tags=["ml", "ray", "ecs", "ops"],
) as ray_cluster_down:
    PythonOperator(
        task_id="scale_ray_down",
        python_callable=scale_ray_down_task,
    )
