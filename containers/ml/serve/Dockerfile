FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 libpq5 curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Build context is the repository root (see Makefile).
COPY containers/ml/serve/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY containers/ml/serve/app.py containers/ml/serve/proxy.py containers/ml/serve/worker.py containers/ml/serve/schemas.py containers/ml/serve/otel_metrics.py /app/
COPY containers/ml/mltrain /app/mltrain
COPY feast_repo /app/feature_repo

EXPOSE 8000 8001
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
