"""Tests for the ML serving proxy and worker versioned routes/timing headers."""

from __future__ import annotations

import logging
import os
import re
import sys
from pathlib import Path

import httpx
import pandas as pd
import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]
SERVE_DIR = ROOT / "containers" / "ml" / "serve"
ML_DIR = ROOT / "containers" / "ml"

for path in (SERVE_DIR, ML_DIR):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

os.environ.setdefault("ML_S3_BUCKET", "test-bucket")
os.environ.setdefault(
    "ML_FEATURE_COLUMNS",
    ",".join(
        [
            "times_bought",
            "reorder_rate",
            "avg_add_to_cart",
            "min_add_to_cart",
            "max_add_to_cart",
            "user_total_orders",
            "user_avg_days_between_orders",
            "user_reorder_rate",
            "times_bought_per_order",
            "days_since_last_purchase",
            "product_reorder_rate",
            "product_order_count",
            "product_avg_add_to_cart",
            "department_id",
            "aisle_id",
        ]
    ),
)

import otel_metrics  # noqa: E402
import proxy  # noqa: E402
import worker  # noqa: E402


MS_RE = re.compile(r"^\d+\.\d{2}$")
STAGE_HEADERS = (
    "X-Preprocess-Time-Ms",
    "X-Inference-Time-Ms",
    "X-Postprocess-Time-Ms",
)


class _FakeLoaded:
    def predict_proba(self, frame: pd.DataFrame) -> pd.Series:
        return pd.Series([0.25 for _ in range(len(frame))])


class _FakeFeastResult:
    def __init__(self, data: dict[str, list[float]]) -> None:
        self._data = data

    def to_dict(self) -> dict[str, list[float]]:
        return self._data


class _FakeFeast:
    def get_online_features(self, features, entity_rows):
        return _FakeFeastResult(
            {
                column: [1.0 for _ in entity_rows]
                for column in worker.FEATURE_COLUMNS
            }
        )


def _fake_bundle() -> worker.ModelBundle:
    return worker.ModelBundle(
        version="latest",
        framework="test",
        source="s3://test-bucket/models/instacart/latest/model.txt",
        loaded=_FakeLoaded(),
        feature_columns=list(worker.FEATURE_COLUMNS),
    )


def _assert_timing_headers(headers: httpx.Headers) -> None:
    assert "X-Process-Time-Ms" in headers
    assert MS_RE.match(headers["X-Process-Time-Ms"])
    for header in STAGE_HEADERS:
        assert header in headers
        assert MS_RE.match(headers[header])


def test_worker_v1_predict_returns_stage_timing_headers(
    monkeypatch, caplog
) -> None:
    monkeypatch.setattr(worker, "_get_bundle", lambda version: _fake_bundle())
    caplog.set_level(logging.INFO, logger="ml-worker")

    client = TestClient(worker.app)
    response = client.post(
        "/v1/predict",
        json={"instances": [{column: 1 for column in worker.FEATURE_COLUMNS}]},
    )

    assert response.status_code == 200
    assert response.json()["probabilities"] == [0.25]
    _assert_timing_headers(response.headers)
    assert any(
        "inference_summary route=/v1/predict status_code=200" in record.message
        for record in caplog.records
    )


def test_worker_v1_predict_online_returns_stage_timing_headers(
    monkeypatch,
) -> None:
    monkeypatch.setattr(worker, "_get_bundle", lambda version: _fake_bundle())
    monkeypatch.setitem(worker._state, "feast", _FakeFeast())

    client = TestClient(worker.app)
    response = client.post(
        "/v1/predict_online",
        json={"entities": [{"user_id": 1, "product_id": 2}]},
    )

    assert response.status_code == 200
    assert response.json()["probabilities"] == [0.25]
    _assert_timing_headers(response.headers)


def test_proxy_v1_predict_returns_end_to_end_and_stage_timing_headers() -> None:
    seen_paths: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "probabilities": [0.15],
                "model": "s3://bucket/model.txt",
                "model_version": "latest",
            },
            headers={
                "content-type": "application/json",
                "X-Preprocess-Time-Ms": "1.25",
                "X-Inference-Time-Ms": "2.50",
                "X-Postprocess-Time-Ms": "0.75",
            },
        )

    with TestClient(proxy.app) as client:
        proxy.app.state.client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        )
        response = client.post(
            "/v1/predict",
            json={"instances": [{"times_bought": 1}]},
        )

    assert response.status_code == 200
    assert seen_paths == ["/v1/predict"]
    assert response.json()["probabilities"] == [0.15]
    _assert_timing_headers(response.headers)


def test_proxy_v1_predict_online_serves_v1_only() -> None:
    seen_paths: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "probabilities": [0.18],
                "model": "s3://bucket/model.txt",
                "model_version": "latest",
            },
            headers={
                "content-type": "application/json",
                "X-Preprocess-Time-Ms": "1.00",
                "X-Inference-Time-Ms": "2.00",
                "X-Postprocess-Time-Ms": "0.50",
            },
        )

    with TestClient(proxy.app) as client:
        proxy.app.state.client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        )
        v1_response = client.post(
            "/v1/predict_online",
            json={"entities": [{"user_id": 1, "product_id": 2}]},
        )
        legacy_response = client.post(
            "/predict_online",
            json={"entities": [{"user_id": 1, "product_id": 2}]},
        )
        legacy_metadata = client.get("/metadata")

    assert v1_response.status_code == 200
    assert legacy_response.status_code == 404
    assert legacy_metadata.status_code == 404
    assert seen_paths == ["/v1/predict_online"]
    _assert_timing_headers(v1_response.headers)


def test_worker_removes_legacy_non_v1_routes(monkeypatch) -> None:
    monkeypatch.setattr(worker, "_get_bundle", lambda version: _fake_bundle())
    client = TestClient(worker.app)

    assert client.post("/predict", json={}).status_code == 404
    assert client.post("/predict_online", json={}).status_code == 404
    assert client.get("/metadata").status_code == 404


def _metrics_by_name(reader) -> dict[str, list]:
    data = reader.get_metrics_data()
    if data is None:
        return {}
    metrics: dict[str, list] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                metrics.setdefault(metric.name, []).extend(
                    metric.data.data_points
                )
    return metrics


def _in_memory_reader(monkeypatch):
    if not otel_metrics.OTEL_SDK_AVAILABLE:
        pytest.skip(
            f"OpenTelemetry SDK unavailable: {otel_metrics._OTEL_IMPORT_ERROR}"
        )
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    monkeypatch.setattr(otel_metrics, "_build_readers", lambda: [reader])
    monkeypatch.delenv("OTEL_SDK_DISABLED", raising=False)
    monkeypatch.delenv("ML_METRICS_ENABLED", raising=False)
    return reader


def test_proxy_records_opentelemetry_metrics(monkeypatch) -> None:
    reader = _in_memory_reader(monkeypatch)

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "probabilities": [0.15],
                "model": "s3://bucket/model.txt",
                "model_version": "latest",
            },
            headers={"content-type": "application/json"},
        )

    with TestClient(proxy.app) as client:
        proxy.app.state.client = httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        )
        response = client.post(
            "/v1/predict",
            json={"instances": [{"times_bought": 1}]},
        )
        metrics = _metrics_by_name(reader)

    assert response.status_code == 200
    request_points = metrics["ml_proxy_requests_total"]
    assert len(request_points) == 1
    attrs = dict(request_points[0].attributes)
    assert attrs["http.route"] == "/v1/predict"
    assert attrs["http.request.method"] == "POST"
    assert attrs["http.response.status_code"] == 200
    assert attrs["ml.model_version"] == "latest"
    assert request_points[0].value == 1
    assert "ml_proxy_request_duration" in metrics
    assert "ml_proxy_worker_request_duration" in metrics
    assert "ml_proxy_worker_requests_total" in metrics


def test_worker_records_opentelemetry_metrics(monkeypatch) -> None:
    reader = _in_memory_reader(monkeypatch)
    monkeypatch.setattr(worker, "_get_bundle", lambda version: _fake_bundle())
    monkeypatch.setattr(worker, "_init_feast", lambda: None)

    with TestClient(worker.app) as client:
        monkeypatch.setitem(worker._state, "feast", _FakeFeast())
        response = client.post(
            "/v1/predict_online",
            json={"entities": [{"user_id": 1, "product_id": 2}]},
            headers={
                "X-Experiment": "checkout",
                "X-Experiment-Variant": "candidate",
            },
        )
        metrics = _metrics_by_name(reader)

    assert response.status_code == 200
    inference_points = metrics["ml_inference_requests_total"]
    attrs = dict(inference_points[0].attributes)
    assert attrs["http.route"] == "/v1/predict_online"
    assert attrs["http.response.status_code"] == 200
    assert attrs["ml.model_version"] == "latest"
    assert attrs["ml.experiment"] == "checkout"
    assert attrs["ml.variant"] == "candidate"
    assert attrs["ml.framework"] == "test"
    assert "ml_inference_request_duration" in metrics
    assert "ml_inference_batch_size" in metrics
    assert "ml_inference_probability_mean" in metrics
    assert "ml_inference_feast_lookup_duration" in metrics
    stage_points = metrics["ml_inference_stage_duration"]
    assert {dict(point.attributes)["ml.stage"] for point in stage_points} == {
        "preprocess",
        "inference",
        "postprocess",
    }
    worker_points = metrics["ml_worker_requests_total"]
    assert any(
        dict(point.attributes).get("http.route") == "/v1/predict_online"
        for point in worker_points
    )
