"""OpenTelemetry metrics for the ML inference serving path.

The proxy and worker emit low-cardinality HTTP and inference metrics through the
OpenTelemetry metrics API. Export is opt-in via the standard OTel environment
variables (``OTEL_METRICS_EXPORTER`` or ``ML_METRICS_EXPORTER``):

* ``otlp``    -> OTLP/HTTP protobuf to ``OTEL_EXPORTER_OTLP_ENDPOINT`` (or the
                 metrics-specific endpoint), using ``opentelemetry-exporter-otlp-proto-http``.
* ``console`` -> periodic console dump (useful locally).
* ``none``    -> disabled.

If neither exporter nor endpoint is configured, metrics are disabled and all
``record_*`` helpers are cheap no-ops. The imports are optional so the serving
modules still load in minimal environments (for example a test venv without the
SDK installed).
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from typing import Any, Mapping

logger = logging.getLogger("ml-metrics")

try:  # pragma: no cover - exercised via real container image/tests
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.metrics import Counter, Histogram, Meter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import (
        ConsoleMetricExporter,
        PeriodicExportingMetricReader,
    )
    from opentelemetry.sdk.metrics.view import (
        ExplicitBucketHistogramAggregation,
        View,
    )
    from opentelemetry.sdk.resources import Resource

    OTEL_SDK_AVAILABLE = True
    _OTEL_IMPORT_ERROR = ""
except Exception as exc:  # noqa: BLE001 - optional dependency / bad install
    OTEL_SDK_AVAILABLE = False
    _OTEL_IMPORT_ERROR = f"{type(exc).__name__}: {exc}"


# Duration histograms are recorded in seconds. The SDK defaults are still the
# millisecond-oriented boundaries (0, 5, 10, ... 10000), which would put every
# sub-second latency in the 0-5 s bucket and distort histogram_quantile output.
_LATENCY_BUCKETS_SECONDS = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
)
_LATENCY_HISTOGRAM_NAMES = (
    "ml_proxy_request_duration",
    "ml_proxy_worker_request_duration",
    "ml_worker_request_duration",
    "ml_inference_request_duration",
    "ml_inference_stage_duration",
    "ml_inference_feast_lookup_duration",
    "ml_model_load_duration",
)


@dataclass
class _Instruments:
    proxy_requests: Any
    proxy_request_duration: Any
    proxy_worker_requests: Any
    proxy_worker_request_duration: Any
    proxy_worker_errors: Any
    worker_requests: Any
    worker_request_duration: Any
    inference_requests: Any
    inference_request_duration: Any
    inference_stage_duration: Any
    inference_batch_size: Any
    inference_probability_mean: Any
    feast_lookup_duration: Any
    model_load_duration: Any
    model_loads: Any
    model_cache_lookups: Any


@dataclass
class _Runtime:
    provider: Any
    instruments: _Instruments
    exporter: str


_runtime: _Runtime | None = None
_lock = threading.Lock()


def _create_instruments(meter: Meter) -> _Instruments:
    return _Instruments(
        proxy_requests=meter.create_counter(
            "ml_proxy_requests_total",
            unit="{request}",
            description="Total HTTP requests handled by the ML inference proxy",
        ),
        proxy_request_duration=meter.create_histogram(
            "ml_proxy_request_duration",
            unit="s",
            description="End-to-end proxy request latency",
        ),
        proxy_worker_requests=meter.create_counter(
            "ml_proxy_worker_requests_total",
            unit="{request}",
            description="Outbound requests from the proxy to an inference worker",
        ),
        proxy_worker_request_duration=meter.create_histogram(
            "ml_proxy_worker_request_duration",
            unit="s",
            description="Latency of proxy to worker forwarding",
        ),
        proxy_worker_errors=meter.create_counter(
            "ml_proxy_worker_errors_total",
            unit="{error}",
            description="Failed proxy to worker forwards",
        ),
        worker_requests=meter.create_counter(
            "ml_worker_requests_total",
            unit="{request}",
            description="Total HTTP requests handled by the ML inference worker",
        ),
        worker_request_duration=meter.create_histogram(
            "ml_worker_request_duration",
            unit="s",
            description="End-to-end worker request latency",
        ),
        inference_requests=meter.create_counter(
            "ml_inference_requests_total",
            unit="{request}",
            description="Inference requests by route, model version, and status",
        ),
        inference_request_duration=meter.create_histogram(
            "ml_inference_request_duration",
            unit="s",
            description="Total inference request latency including feature lookup",
        ),
        inference_stage_duration=meter.create_histogram(
            "ml_inference_stage_duration",
            unit="s",
            description="Inference latency by stage (preprocess/inference/postprocess)",
        ),
        inference_batch_size=meter.create_histogram(
            "ml_inference_batch_size",
            unit="{item}",
            description="Instances or entities per inference request",
        ),
        inference_probability_mean=meter.create_histogram(
            "ml_inference_probability_mean",
            unit="1",
            description="Mean predicted probability per successful inference batch",
        ),
        feast_lookup_duration=meter.create_histogram(
            "ml_inference_feast_lookup_duration",
            unit="s",
            description="Feast online feature lookup latency",
        ),
        model_load_duration=meter.create_histogram(
            "ml_model_load_duration",
            unit="s",
            description="Model download/load latency on worker cache miss",
        ),
        model_loads=meter.create_counter(
            "ml_model_loads_total",
            unit="{load}",
            description="Model bundle load attempts by outcome",
        ),
        model_cache_lookups=meter.create_counter(
            "ml_model_cache_lookups_total",
            unit="{lookup}",
            description="Worker model cache lookups by result",
        ),
    )


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Ignoring non-integer %s=%r", name, raw)
        return default
    return value if value > 0 else default


def _configured_exporters() -> list[str]:
    raw = (
        os.getenv("ML_METRICS_EXPORTER")
        or os.getenv("OTEL_METRICS_EXPORTER")
        or ""
    ).strip()
    if not raw:
        if os.getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") or os.getenv(
            "OTEL_EXPORTER_OTLP_ENDPOINT"
        ):
            return ["otlp"]
        return []

    exporters: list[str] = []
    for token in raw.replace(";", ",").split(","):
        name = token.strip().lower()
        if not name:
            continue
        if name == "none":
            return []
        if name in ("otlp", "console"):
            if name not in exporters:
                exporters.append(name)
        else:
            logger.warning("Ignoring unsupported metrics exporter %r", name)
    return exporters


def _build_readers() -> list[Any]:
    if not OTEL_SDK_AVAILABLE:
        return []
    exporters = _configured_exporters()
    if not exporters:
        return []
    interval_ms = _env_int("OTEL_METRIC_EXPORT_INTERVAL", 60_000)
    timeout_ms = _env_int("OTEL_METRIC_EXPORT_TIMEOUT", 30_000)
    readers: list[Any] = []
    for name in exporters:
        if name == "otlp":
            exporter = OTLPMetricExporter()
        elif name == "console":
            exporter = ConsoleMetricExporter()
        else:
            continue
        readers.append(
            PeriodicExportingMetricReader(
                exporter,
                export_interval_millis=interval_ms,
                export_timeout_millis=timeout_ms,
            )
        )
    return readers


def _histogram_views() -> list[Any]:
    if not OTEL_SDK_AVAILABLE:
        return []
    return [
        View(
            instrument_name=name,
            aggregation=ExplicitBucketHistogramAggregation(
                boundaries=_LATENCY_BUCKETS_SECONDS
            ),
        )
        for name in _LATENCY_HISTOGRAM_NAMES
    ]


def configure_metrics(service_name: str, role: str) -> str:
    """Configure (or reset) the process-wide metrics runtime.

    Returns a short status string for startup logging.
    """
    global _runtime
    shutdown_metrics()

    if os.getenv("OTEL_SDK_DISABLED", "").strip().lower() in (
        "1",
        "true",
        "yes",
    ):
        return "disabled (OTEL_SDK_DISABLED)"
    if os.getenv("ML_METRICS_ENABLED", "true").strip().lower() in (
        "0",
        "false",
        "no",
    ):
        return "disabled (ML_METRICS_ENABLED=false)"
    if not OTEL_SDK_AVAILABLE:
        return f"disabled (OpenTelemetry SDK unavailable: {_OTEL_IMPORT_ERROR})"

    readers = _build_readers()
    if not readers:
        return "disabled (no metrics exporter configured)"

    resource = Resource.create(
        {
            "service.name": os.getenv("OTEL_SERVICE_NAME") or service_name,
            "service.role": role,
        }
    )
    provider = MeterProvider(
        metric_readers=readers,
        resource=resource,
        views=_histogram_views(),
    )
    meter = provider.get_meter("ml.serving", "1.0.0")
    instruments = _create_instruments(meter)
    exporters = ",".join(_configured_exporters()) or "custom"
    with _lock:
        _runtime = _Runtime(
            provider=provider,
            instruments=instruments,
            exporter=exporters,
        )
    return f"enabled exporter={exporters} role={role}"


def shutdown_metrics() -> None:
    """Flush and shut down the metrics provider, if one is active."""
    global _runtime
    with _lock:
        runtime = _runtime
        _runtime = None
    if runtime is None:
        return
    try:
        runtime.provider.shutdown()
    except Exception as exc:  # noqa: BLE001 - never fail shutdown on telemetry
        logger.warning("OpenTelemetry metrics shutdown failed: %s", exc)


def _clean_attrs(attrs: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in attrs.items()
        if value is not None and value != ""
    }


def _http_attrs(
    *,
    route: str,
    method: str,
    status_code: int,
    error_type: str = "",
    model_version: str = "",
    experiment: str = "",
    variant: str = "",
    framework: str = "",
) -> dict[str, Any]:
    return _clean_attrs(
        {
            "http.route": route,
            "http.request.method": method,
            "http.response.status_code": status_code,
            "error.type": error_type,
            "ml.model_version": model_version,
            "ml.experiment": experiment,
            "ml.variant": variant,
            "ml.framework": framework,
        }
    )


def record_proxy_request(
    *,
    route: str,
    method: str,
    status_code: int,
    duration_ms: float,
    model_version: str = "",
    experiment: str = "",
    variant: str = "",
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _http_attrs(
        route=route,
        method=method,
        status_code=status_code,
        error_type=error_type,
        model_version=model_version,
        experiment=experiment,
        variant=variant,
    )
    runtime.instruments.proxy_requests.add(1, attrs)
    runtime.instruments.proxy_request_duration.record(duration_ms / 1000.0, attrs)


def record_proxy_worker_request(
    *,
    model_version: str,
    status_code: int,
    duration_ms: float,
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _clean_attrs(
        {
            "http.response.status_code": status_code,
            "error.type": error_type,
            "ml.model_version": model_version,
        }
    )
    runtime.instruments.proxy_worker_requests.add(1, attrs)
    runtime.instruments.proxy_worker_request_duration.record(
        duration_ms / 1000.0, attrs
    )
    if error_type or status_code >= 500:
        runtime.instruments.proxy_worker_errors.add(1, attrs)


def record_worker_request(
    *,
    route: str,
    method: str,
    status_code: int,
    duration_ms: float,
    model_version: str = "",
    framework: str = "",
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _http_attrs(
        route=route,
        method=method,
        status_code=status_code,
        error_type=error_type,
        model_version=model_version,
        framework=framework,
    )
    runtime.instruments.worker_requests.add(1, attrs)
    runtime.instruments.worker_request_duration.record(
        duration_ms / 1000.0, attrs
    )


def record_inference(
    *,
    route: str,
    status_code: int,
    model_version: str = "",
    framework: str = "",
    experiment: str = "",
    variant: str = "",
    num_items: int = 0,
    total_ms: float = 0.0,
    preprocess_ms: float = 0.0,
    inference_ms: float = 0.0,
    postprocess_ms: float = 0.0,
    probability_mean: float | None = None,
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _http_attrs(
        route=route,
        method="POST",
        status_code=status_code,
        error_type=error_type,
        model_version=model_version,
        experiment=experiment,
        variant=variant,
        framework=framework,
    )
    runtime.instruments.inference_requests.add(1, attrs)
    runtime.instruments.inference_request_duration.record(
        total_ms / 1000.0, attrs
    )
    for stage, value in (
        ("preprocess", preprocess_ms),
        ("inference", inference_ms),
        ("postprocess", postprocess_ms),
    ):
        if value > 0:
            runtime.instruments.inference_stage_duration.record(
                value / 1000.0, {**attrs, "ml.stage": stage}
            )
    if num_items > 0:
        runtime.instruments.inference_batch_size.record(num_items, attrs)
    if probability_mean is not None:
        runtime.instruments.inference_probability_mean.record(
            probability_mean, attrs
        )


def record_feast_lookup(
    *,
    duration_ms: float,
    outcome: str,
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _clean_attrs(
        {
            "ml.outcome": outcome,
            "error.type": error_type,
        }
    )
    runtime.instruments.feast_lookup_duration.record(
        duration_ms / 1000.0, attrs
    )


def record_model_load(
    *,
    model_version: str,
    duration_ms: float,
    outcome: str,
    framework: str = "",
    error_type: str = "",
) -> None:
    runtime = _runtime
    if runtime is None:
        return
    attrs = _clean_attrs(
        {
            "ml.model_version": model_version,
            "ml.outcome": outcome,
            "ml.framework": framework,
            "error.type": error_type,
        }
    )
    runtime.instruments.model_load_duration.record(
        duration_ms / 1000.0, attrs
    )
    runtime.instruments.model_loads.add(1, attrs)


def record_model_cache_lookup(*, model_version: str, hit: bool) -> None:
    runtime = _runtime
    if runtime is None:
        return
    runtime.instruments.model_cache_lookups.add(
        1,
        {
            "ml.model_version": model_version,
            "ml.cache_result": "hit" if hit else "miss",
        },
    )
