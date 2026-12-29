####################################################################################################################
# Setup containers to run Airflow

docker-spin-up:
	@rm -rf containers/airflow/dags
	@mkdir -p containers/airflow/dags
	@cp -R dags/. containers/airflow/dags/
	# --force-recreate: a single-file bind mount (webserver_config.py) goes stale
	# when the file is replaced (e.g. git checkout/reset), so re-bind on every up.
	docker compose build && docker compose up airflow-init && docker compose up -d --force-recreate

perms:
	sudo mkdir -p logs plugins temp dags tests migrations data visualization && sudo chmod -R u=rwx,g=rwx,o=rwx logs plugins temp dags tests migrations data visualization

up: perms docker-spin-up 

down:
	docker compose down --volumes --rmi all

restart: down up

sh:
	docker exec -ti webserver bash

####################################################################################################################
# Testing, auto formatting, type checks, & Lint checks

pytest:
	docker exec data_engineering_project_template-airflow-apiserver-1 pytest -p no:warnings -v /opt/airflow/tests

format:
	docker exec data_engineering_project_template-airflow-apiserver-1 python -m black -S --line-length 79 .

isort:
	docker exec data_engineering_project_template-airflow-apiserver-1 isort .

type:
	docker exec data_engineering_project_template-airflow-apiserver-1 mypy --ignore-missing-imports /opt/airflow

lint: 
	docker exec data_engineering_project_template-airflow-apiserver-1 flake8 /opt/airflow/dags

ci: isort format type lint pytest

####################################################################################################################
# Set up cloud infrastructure

tf-init:
	terraform -chdir=./terraform init

infra-up:
	terraform -chdir=./terraform apply

infra-down:
	terraform -chdir=./terraform destroy

infra-config:
	terraform -chdir=./terraform output

####################################################################################################################
# Port forwarding to local machine

cloud-metaflow:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem && ssh -o "IdentitiesOnly yes" -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) -N -f -L 3001:$$(terraform -chdir=./terraform output -raw ec2_public_dns):3000 && open http://localhost:3001 && rm private_key.pem

cloud-airflow:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem && ssh -o "IdentitiesOnly yes" -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) -N -f -L 8081:$$(terraform -chdir=./terraform output -raw ec2_public_dns):8080 && open http://localhost:8081 && rm private_key.pem

####################################################################################################################
# ECS Airflow (second instance)

# Must match `aws_region` in terraform/variable.tf (override on the CLI if needed).
ECS_AWS_REGION ?= us-east-2
ECS_AIRFLOW_IMAGE_TAG ?= latest

ecr-login:
	aws ecr get-login-password --region $(ECS_AWS_REGION) | docker login --username AWS --password-stdin $$(terraform -chdir=./terraform output -raw ecs_airflow_ecr_repository_url | cut -d/ -f1)

# Stage the repo's dags/ into the image build context, then bake them into
# /opt/airflow/dags so they show up under Airflow's default local DAG bundle.
ecs-airflow-build:
	@rm -rf containers/airflow/dags
	@mkdir -p containers/airflow/dags
	@rsync -a --exclude '__pycache__' --exclude '*.pyc' --exclude '.DS_Store' dags/ containers/airflow/dags/
	docker build --platform linux/amd64 -t $$(terraform -chdir=./terraform output -raw ecs_airflow_ecr_repository_url):$(ECS_AIRFLOW_IMAGE_TAG) ./containers/airflow

ecs-airflow-push: ecs-airflow-build
	docker push $$(terraform -chdir=./terraform output -raw ecs_airflow_ecr_repository_url):$(ECS_AIRFLOW_IMAGE_TAG)

# Run the one-off DB migration + admin bootstrap task (run AFTER `make infra-up`).
ecs-airflow-init:
	aws ecs run-task \
		--region $(ECS_AWS_REGION) \
		--cluster $$(terraform -chdir=./terraform output -raw ecs_airflow_cluster_name) \
		--task-definition $$(terraform -chdir=./terraform output -raw ecs_airflow_init_task_definition_family) \
		--launch-type FARGATE \
		--network-configuration "awsvpcConfiguration={subnets=[$$(terraform -chdir=./terraform output -json ecs_airflow_subnets | jq -r 'join(",")')],securityGroups=[$$(terraform -chdir=./terraform output -raw ecs_airflow_security_group_id)],assignPublicIp=ENABLED}"

# Point the instacart_ml_pipeline DAG at the ML subnets/security group (values
# come from the Terraform outputs). Run once the API server is up; rerun after
# any change that rotates the subnets/SG. Without this the DAG fails with
# "InvalidParameterException: subnets can not be empty".
ecs-airflow-vars:
	bash scripts/set_airflow_vars.sh

# Read-only view of ECS clusters, services and one-off tasks.
# Extra flags: make ecs-jobs ECS_JOBS_ARGS="--cluster sde-airflow-dev-ml --stopped 30"
ECS_JOBS_PORT ?= 8765
ECS_JOBS_ARGS ?=

ecs-jobs:
	python3 scripts/ecs_jobs.py $(ECS_JOBS_ARGS)

# Local web UI for the same ECS snapshot (auto-refreshes every 10s).
ecs-jobs-ui:
	python3 scripts/ecs_jobs.py --serve --port $(ECS_JOBS_PORT) $(ECS_JOBS_ARGS)

####################################################################################################################
# EC2 Airflow (the docker-compose instance) — these targets act ONLY on the EC2 box

EC2_AWS_REGION ?= us-east-2
EC2_REPO_DIR ?= data_engineering_project
EC2_DATADOG_API_KEY_PARAM ?= /sde-airflow/dev/datadog/ml-inference-api-key

# Pull latest main on the EC2 instance and rebuild + restart Airflow there.
ec2-airflow-deploy:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem
	ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) \
		'cd $(EC2_REPO_DIR) && sudo git fetch origin main && sudo git reset --hard origin/main && sudo make up'
	rm -f private_key.pem

# Restart the EC2 Airflow containers (no image rebuild).
ec2-airflow-restart:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem
	ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) \
		'cd $(EC2_REPO_DIR) && sudo docker compose restart'
	rm -f private_key.pem

# Add/update DD_API_KEY, DD_SITE and ENVIRONMENT in the EC2 Airflow .env from
# the Datadog key stored in SSM. Run `make ec2-airflow-deploy` afterwards to
# rebuild and restart the stack so the datadog-agent ships Airflow metrics.
ec2-airflow-datadog:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem
	@set -e; trap 'rm -f private_key.pem' EXIT; \
	KEY="$$(aws ssm get-parameter --region $(EC2_AWS_REGION) --name "$(EC2_DATADOG_API_KEY_PARAM)" --with-decryption --query Parameter.Value --output text)"; \
	if [ -z "$$KEY" ]; then \
		echo "Could not read $(EC2_DATADOG_API_KEY_PARAM) from SSM"; \
		exit 1; \
	fi; \
	printf 'DD_API_KEY=%s\nDD_SITE=%s\nENVIRONMENT=%s\n' "$$KEY" "$${DD_SITE:-datadoghq.com}" "$${ENVIRONMENT:-dev}" | \
		ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem \
			ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) \
			'cd $(EC2_REPO_DIR) && sudo tee -a .env >/dev/null'

# Tail the EC2 Airflow api-server logs.
ec2-airflow-logs:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem
	ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) \
		'cd $(EC2_REPO_DIR) && sudo docker compose logs --tail=100 -f airflow-apiserver'
	rm -f private_key.pem

# Open a shell on the EC2 instance (alias of ssh-ec2, kept in this section).
ec2-airflow-ssh:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem && ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) ; rm -f private_key.pem

####################################################################################################################
# Instacart ML pipeline (train + serve on ECS with Ray)

ML_AWS_REGION ?= us-east-2
ML_IMAGE_TAG ?= latest
SAMPLE_FRACTION ?= 0.1

# 1. (optional) create a local user-level sample to keep uploads small
ml-sample:
	python3 scripts/sample_instacart.py --fraction $(SAMPLE_FRACTION)

# 2. upload raw CSVs (or instacart_data/sample if it exists) to the ML bucket
ml-upload-data:
	@src=instacart_data; \
	if [ -d instacart_data/sample ]; then src=instacart_data/sample; fi; \
	echo "Uploading $$src -> s3://$$(terraform -chdir=./terraform output -raw ml_s3_bucket)/raw/instacart"; \
	aws s3 sync $$src s3://$$(terraform -chdir=./terraform output -raw ml_s3_bucket)/raw/instacart --exclude '*' --include '*.csv'

ml-ecr-login:
	aws ecr get-login-password --region $(ML_AWS_REGION) | docker login --username AWS --password-stdin $$(terraform -chdir=./terraform output -raw ml_ecr_repository_url | cut -d/ -f1)

# Training + inference images build from the repo root so they can include
# feast_repo/ (the serving image needs the Feast feature definitions).
ml-build:
	docker build --platform linux/amd64 -f containers/ml/Dockerfile -t $$(terraform -chdir=./terraform output -raw ml_ecr_repository_url):$(ML_IMAGE_TAG) containers/ml
	docker build --platform linux/amd64 -f containers/ml/serve/Dockerfile -t $$(terraform -chdir=./terraform output -raw ml_inference_ecr_repository_url):$(ML_IMAGE_TAG) .
	docker build --platform linux/amd64 -f containers/feast/Dockerfile -t $$(terraform -chdir=./terraform output -raw feast_image_repository_url):$(ML_IMAGE_TAG) .

ml-push: ml-ecr-login ml-build
	@set -e; \
	for repo in \
	  $$(terraform -chdir=./terraform output -raw ml_ecr_repository_url) \
	  $$(terraform -chdir=./terraform output -raw ml_inference_ecr_repository_url) \
	  $$(terraform -chdir=./terraform output -raw feast_image_repository_url); do \
	  echo "Pushing $$repo:$(ML_IMAGE_TAG)"; \
	  docker push $$repo:$(ML_IMAGE_TAG); \
	  if [ "$(ML_IMAGE_TAG)" != "latest" ]; then \
	    echo "Updating $$repo:latest -> $(ML_IMAGE_TAG)"; \
	    docker tag $$repo:$(ML_IMAGE_TAG) $$repo:latest; \
	    docker push $$repo:latest; \
	  fi; \
	done

# Shared Ray cluster is on-demand (desired_count 0). The training DAG scales
# it up/down automatically; use these for manual runs or the dashboard.
ray-up:
	bash scripts/ray_services.sh up

ray-down:
	bash scripts/ray_services.sh down

# Show the shared Ray head/worker services and their rollout state.
ray-cluster-status:
	@bash scripts/ray_services.sh status

# Port-forward the shared Ray dashboard from the Ray head task.
# Pass arguments through, e.g. `make ray-dashboard RAY_DASHBOARD_ARGS="--open"`.
ray-dashboard:
	scripts/ray_dashboard.sh $(RAY_DASHBOARD_ARGS)

# One-off task: create the ml_analytics schema + writer/read-only roles.
# Safe to re-run (idempotent); also resets role passwords from SSM.
analytics-bootstrap:
	@CLUSTER=$$(terraform -chdir=./terraform output -raw ml_ecs_cluster_name); \
	FAMILY=$$(terraform -chdir=./terraform output -raw analytics_bootstrap_task_definition_family); \
	SUBNETS=$$(terraform -chdir=./terraform output -json ml_subnets | python3 -c 'import sys,json;print(",".join(json.load(sys.stdin)))'); \
	SG=$$(terraform -chdir=./terraform output -raw ml_security_group_id); \
	ARN=$$(aws ecs run-task --region $(ML_AWS_REGION) --cluster "$$CLUSTER" \
	  --task-definition "$$FAMILY" --launch-type FARGATE \
	  --network-configuration "awsvpcConfiguration={subnets=[$$SUBNETS],securityGroups=[$$SG],assignPublicIp=ENABLED}" \
	  --query 'tasks[0].taskArn' --output text); \
	echo "started $$ARN"; \
	aws ecs wait tasks-stopped --region $(ML_AWS_REGION) --cluster "$$CLUSTER" --tasks "$$ARN"; \
	aws ecs describe-tasks --region $(ML_AWS_REGION) --cluster "$$CLUSTER" --tasks "$$ARN" \
	  --query 'tasks[0].{exit:containers[0].exitCode,reason:stoppedReason}' --output json

# Print the Mode Analytics connection details (password is sensitive).
mode-connection:
	@echo "host:     $$(terraform -chdir=./terraform output -raw analytics_db_endpoint)"
	@echo "port:     $$(terraform -chdir=./terraform output -raw analytics_db_port)"
	@echo "database: $$(terraform -chdir=./terraform output -raw analytics_db_name)"
	@echo "user:     $$(terraform -chdir=./terraform output -raw analytics_mode_user)"
	@echo "password: $$(terraform -chdir=./terraform output -raw analytics_mode_password)"
	@echo "url:      $$(terraform -chdir=./terraform output -raw analytics_connection_url)"

# Run bootstrap + MLflow/analytics connectivity checks as one-off ECS tasks.
verify-integrations:
	bash scripts/verify_integrations.sh all

# Load the product/aisle/department dimensions into the analytics DB.
analytics-dimensions:
	bash scripts/verify_integrations.sh dimensions

# Ray Serve inference + Go gRPC gateway (terraform/rpc_serving.tf)
rpc-build:
	docker build --platform linux/amd64 -f containers/ray_serve/Dockerfile -t $$(terraform -chdir=./terraform output -raw ray_serve_ecr_repository_url):$(ML_IMAGE_TAG) .
	docker build --platform linux/amd64 -f containers/inference_rpc/Dockerfile -t $$(terraform -chdir=./terraform output -raw inference_rpc_ecr_repository_url):$(ML_IMAGE_TAG) .

rpc-push: ml-ecr-login rpc-build
	@set -e; \
	for repo in \
	  $$(terraform -chdir=./terraform output -raw ray_serve_ecr_repository_url) \
	  $$(terraform -chdir=./terraform output -raw inference_rpc_ecr_repository_url); do \
	  echo "Pushing $$repo:$(ML_IMAGE_TAG)"; \
	  docker push $$repo:$(ML_IMAGE_TAG); \
	  if [ "$(ML_IMAGE_TAG)" != "latest" ]; then \
	    echo "Updating $$repo:latest -> $(ML_IMAGE_TAG)"; \
	    docker tag $$repo:$(ML_IMAGE_TAG) $$repo:latest; \
	    docker push $$repo:latest; \
	  fi; \
	done

# Platform notifications Lambda image (Go, arm64). Lambda requires the image to
# exist before CreateFunction, so ensure the ECR repository exists first. This
# matters after a destroy/recreate, when Terraform is creating the repo and the
# Lambda in the same apply.
notifications-repo:
	terraform -chdir=./terraform apply -auto-approve -target=aws_ecr_repository.notifications

notifications-push: notifications-repo
	@set -e; \
	REPO=$$(terraform -chdir=./terraform output -raw notifications_ecr_repository_url 2>/dev/null || \
	  aws ecr describe-repositories --region $(ML_AWS_REGION) \
	    --repository-names sde-airflow-$${ENVIRONMENT:-dev}-notifications \
	    --query 'repositories[0].repositoryUri' --output text); \
	aws ecr get-login-password --region $(ML_AWS_REGION) | \
	  docker login --username AWS --password-stdin $${REPO%%/*}; \
	docker buildx build --platform linux/arm64 --provenance=false --sbom=false \
	  -t "$$REPO:$(ML_IMAGE_TAG)" --push notifications; \
	if [ "$(ML_IMAGE_TAG)" != "latest" ]; then \
	  docker buildx build --platform linux/arm64 --provenance=false --sbom=false \
	    -t "$$REPO:latest" --push notifications; \
	fi

notifications-build:
	docker buildx build --platform linux/arm64 --provenance=false --sbom=false \
	  -t sde-airflow-dev-notifications:local notifications

####################################################################################################################
# Feast feature-store notebook (online RDS + offline S3)

feast-tunnel:
	bash scripts/feast_tunnel.sh start

feast-tunnel-stop:
	bash scripts/feast_tunnel.sh stop

# Opens JupyterLab at http://localhost:8888 with the notebook in notebooks/.
# Reaches the private RDS through the SSH tunnel and uses your ~/.aws creds.
feast-notebook: feast-tunnel
	docker build --platform linux/amd64 -f notebooks/Dockerfile -t feast-notebook:local .
	docker run --rm -it -p 8888:8888 \
	  -e AWS_DEFAULT_REGION=$(ML_AWS_REGION) \
	  -e ML_S3_BUCKET=$$(terraform -chdir=./terraform output -raw ml_s3_bucket) \
	  -e FEAST_DB_HOST=host.docker.internal -e FEAST_DB_PORT=15432 -e FEAST_DB_SSLMODE=prefer \
	  -v $$HOME/.aws:/root/.aws:ro \
	  -v $$(pwd):/work -w /work \
	  feast-notebook:local

####################################################################################################################
# Helpers

ssh-ec2:
	terraform -chdir=./terraform output -raw private_key > private_key.pem && chmod 600 private_key.pem && ssh -o StrictHostKeyChecking=no -o IdentitiesOnly=yes -i private_key.pem ubuntu@$$(terraform -chdir=./terraform output -raw ec2_public_dns) && rm private_key.pem

####################################################################################################################
# Mini Instacart GA4 demo app

APP_PORT ?= 5000

# Rebuild app/data/products.json from instacart_data/*.csv (optional).
app-seed:
	python3 app/seed_products.py

# Run the storefront at http://127.0.0.1:$(APP_PORT).
app-run:
	cd app && PORT=$(APP_PORT) python3 app.py

# Export the local event warehouse to ML-friendly CSVs.
app-export-ml:
	python3 app/export_ml.py

####################################################################################################################
# Read-model services (order history + product catalog + RFM + tenure)
#
# They read the Instacart PostgreSQL database. Configure POSTGRES_HOST and
# related variables in the environment or services/.env before starting.


services-build:
	cd services && docker compose build

services-up:
	cd services && docker compose up -d --build

services-down:
	cd services && docker compose down

services-logs:
	cd services && docker compose logs -f --tail=100

# Integration tests create a throwaway `instacart_services_test` database.
services-test:
	cd services && PYTHONPATH=. python3 -m pytest -q
