FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SERVICE_MODULE=order_history_service.main:app \
    PORT=8000

WORKDIR /srv

COPY pyproject.toml ./
COPY shared ./shared
COPY order_history_service ./order_history_service
COPY product_catalog_service ./product_catalog_service
COPY rfm_service ./rfm_service
COPY tenure_service ./tenure_service
RUN pip install --no-cache-dir .

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=5 \
    CMD python -c "import os, sys, urllib.request; port = os.getenv('PORT', '8000'); sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:' + port + '/health', timeout=2).status == 200 else 1)"

CMD ["sh", "-c", "exec uvicorn ${SERVICE_MODULE} --host 0.0.0.0 --port ${PORT}"]
