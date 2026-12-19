FROM python:3.11-slim

# libgomp is required by LightGBM
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# MLflow inspects the git repo for source tags; there is no git in the image.
ENV GIT_PYTHON_REFRESH=quiet

COPY config.py utils.py mlflow_utils.py analytics.py snowflake_sync.py bootstrap_analytics.py check_connections.py load_dimensions.py ingest.py preprocess.py train.py evaluate.py deploy.py data_quality.py model_monitor.py batch_score.py ray_node.py ray_driver.sh ./
COPY mltrain /app/mltrain
COPY jobs /app/jobs

# Each ECS task overrides the command (e.g. ["python", "preprocess.py"]).
# The Ray head/worker services run `python ray_node.py`; preprocess/train run
# `sh ray_driver.sh ...` to join the shared cluster as a driver node.
CMD ["python", "-c", "print('Override the command with python <script>.py')"]
