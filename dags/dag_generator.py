import os
from datetime import datetime

import yaml
from airflow import DAG
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator


def create_dag_from_yaml(yaml_path: str) -> DAG:
    """Dynamically parses a YAML config and returns an Airflow DAG."""
    with open(yaml_path, 'r') as f:
        config = yaml.safe_load(f)

    dag_id = f"ml_launcher_{config['job_name']}"
    
    default_args = {
        'owner': 'ml-platform-team',
        'start_date': datetime(2026, 1, 1),
    }

    dag = DAG(
        dag_id=dag_id,
        default_args=default_args,
        schedule=config["schedule"],
        catchup=False,
    )

    with dag:
        # Dynamically inject the YAML environment variables into the ECS Task Overrides
        env_overrides = [
            {"name": k, "value": str(v)} for k, v in config["environment"].items()
        ]
        compute = config.get("compute", {})
        overrides = {
            "containerOverrides": [
                {
                    "name": "ml-worker-container",  # Name of your container in ECS
                    "environment": env_overrides,
                }
            ]
        }
        # Fargate task-level CPU/memory overrides are top-level RunTask fields.
        if "cpu" in compute:
            overrides["cpu"] = str(compute["cpu"])
        if "memory" in compute:
            overrides["memory"] = str(compute["memory"])

        EcsRunTaskOperator(
            task_id=f"run_{config['job_name']}_task",
            cluster=config["cluster"],
            task_definition=config["task_definition"],
            launch_type=compute.get("launch_type", "FARGATE"),
            overrides=overrides,
            aws_conn_id="aws_default",
        )

    return dag


# Load the YAML from the DAGs folder. Skip cleanly when no job spec is present
# so an absent optional config does not break DAG parsing in Airflow 3.
config_path = os.path.join(os.path.dirname(__file__), "ml_job_config.yaml")
if os.path.exists(config_path):
    with open(config_path) as f:
        _config = yaml.safe_load(f)
    globals()[f"ml_launcher_{_config['job_name']}"] = create_dag_from_yaml(config_path)
