FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq5 curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY containers/feast/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Build context is the repository root (see Makefile).
COPY feast_repo /app/feature_repo
COPY containers/feast/dashboard.py /app/dashboard.py

EXPOSE 8000

# The materialize task uses this default; the dashboard task overrides it with
# `uvicorn dashboard:app --host 0.0.0.0 --port 8000`.
CMD ["python", "feature_repo/apply_materialize.py"]
