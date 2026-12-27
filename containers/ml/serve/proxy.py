"""Public serving proxy for the ML serving platform.

The proxy is the only component behind the ALB. It owns traffic assignment
between model versions and forwards the request to a worker:

    client -> proxy (experiment routing) -> worker (features + inference)

There is deliberately no model registry or control plane here yet. Model
versions are S3 prefixes under ``ML_MODELS_PREFIX``; experiments are declared in
``ML_EXPERIMENTS`` and can be overridden per request with headers:

    X-Experiment: checkout-v2          # experiment name
    X-Experiment-Variant: candidate    # force a variant (debugging)
    X-Model-Version: run-abc123        # pin a version, bypass experiments

For ``/v1/predict_online`` the assignment is sticky on the first entity's
``user_id`` or ``session_id``. For raw ``/v1/predict`` it is sticky on the
``X-User-Id`` / ``X-Session-Id`` header, otherwise weighted-random.

Endpoints:
  GET  /health            -> proxy + worker readiness
  GET  /v1/metadata       -> selected worker model metadata
  GET  /routes            -> configured default + experiments (read-only)
  POST /v1/predict        -> raw feature instances
  POST /v1/predict_online -> (user_id, product_id) pairs with Feast lookup
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import re
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response

import otel_metrics
from schemas import OnlineRequest, PredictRequest, PredictResponse

logger = logging.getLogger("ml-proxy")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    logger.addHandler(_handler)
logger.setLevel(os.getenv("ML_LOG_LEVEL", "INFO").upper())

WORKER_URL = os.getenv("ML_WORKER_URL", "http://127.0.0.1:8001").rstrip("/")
DEFAULT_MODEL_VERSION = (
    os.getenv("ML_DEFAULT_MODEL_VERSION", "latest").strip() or "latest"
)
DEFAULT_EXPERIMENT = os.getenv("ML_DEFAULT_EXPERIMENT", "").strip()
PROXY_TIMEOUT_SECONDS = float(os.getenv("ML_PROXY_TIMEOUT_SECONDS", "10"))

_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _parse_worker_urls(raw: str) -> dict[str, str]:
    """Map model versions to dedicated workers.

    ``ML_WORKER_URLS`` is an optional JSON object, for example:

        {"latest": "http://127.0.0.1:8001",
         "run-abc123": "http://127.0.0.1:8002"}

    Versions that are not listed fall back to ``ML_WORKER_URL``. The fallback
    worker can still download any version from S3; the map is for pinning a
    version to a dedicated worker.
    """
    if not raw.strip():
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("ML_WORKER_URLS must be a JSON object")

    urls: dict[str, str] = {}
    for version, url in data.items():
        version = str(version).strip()
        url = str(url).strip().rstrip("/")
        if not _VERSION_RE.match(version):
            raise ValueError(f"ML_WORKER_URLS has an invalid model version: {version!r}")
        if not url:
            raise ValueError(f"ML_WORKER_URLS has an empty URL for {version!r}")
        urls[version] = url
    return urls


WORKER_URLS = _parse_worker_urls(os.getenv("ML_WORKER_URLS", "{}"))


@dataclass(frozen=True)
class Variant:
    name: str
    model_version: str
    weight: float


@dataclass(frozen=True)
class Experiment:
    name: str
    salt: str
    variants: tuple[Variant, ...]

    @property
    def total_weight(self) -> float:
        return sum(variant.weight for variant in self.variants)


@dataclass(frozen=True)
class Route:
    model_version: str
    experiment: str = ""
    variant: str = ""


def _parse_experiments(raw: str) -> dict[str, Experiment]:
    if not raw.strip():
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("ML_EXPERIMENTS must be a JSON object")

    experiments: dict[str, Experiment] = {}
    for name, spec in data.items():
        if not isinstance(spec, dict):
            raise ValueError(f"Experiment {name!r} must be an object")
        raw_variants = spec.get("variants")
        if not isinstance(raw_variants, list) or not raw_variants:
            raise ValueError(f"Experiment {name!r} needs a non-empty variants list")

        variants: list[Variant] = []
        for index, item in enumerate(raw_variants):
            if not isinstance(item, dict):
                raise ValueError(f"Experiment {name!r} variant {index} must be an object")
            model_version = str(
                item.get("model_version") or item.get("version") or ""
            ).strip()
            if not _VERSION_RE.match(model_version):
                raise ValueError(
                    f"Experiment {name!r} variant {index} has an invalid model_version"
                )
            try:
                weight = float(item.get("weight", 1.0))
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"Experiment {name!r} variant {index} has a non-numeric weight"
                ) from exc
            if weight <= 0:
                raise ValueError(
                    f"Experiment {name!r} variant {index} weight must be positive"
                )
            variants.append(
                Variant(
                    name=str(item.get("name") or f"variant-{index}"),
                    model_version=model_version,
                    weight=weight,
                )
            )

        experiments[str(name)] = Experiment(
            name=str(name),
            salt=str(spec.get("salt") or name),
            variants=tuple(variants),
        )
    return experiments


EXPERIMENTS = _parse_experiments(os.getenv("ML_EXPERIMENTS", "{}"))
if DEFAULT_EXPERIMENT and DEFAULT_EXPERIMENT not in EXPERIMENTS:
    logger.warning(
        "ML_DEFAULT_EXPERIMENT=%r is not configured; using %s",
        DEFAULT_EXPERIMENT,
        DEFAULT_MODEL_VERSION,
    )


def _validate_version(version: str) -> str:
    value = str(version or "").strip()
    if not _VERSION_RE.match(value):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Invalid model version {value!r}; use letters, numbers, "
                "dots, underscores, and dashes"
            ),
        )
    return value


def _worker_url(model_version: str) -> str:
    return WORKER_URLS.get(model_version, WORKER_URL)


def _entity_key(request: Request, payload: dict[str, Any]) -> str:
    for header in ("x-user-id", "x-session-id"):
        value = request.headers.get(header)
        if value:
            return f"{header}:{value}"

    entities = payload.get("entities")
    if isinstance(entities, list) and entities and isinstance(entities[0], dict):
        first = entities[0]
        for field in ("user_id", "session_id"):
            value = first.get(field)
            if value is not None and str(value):
                return f"{field}:{value}"
    return ""


def _select_variant(experiment: Experiment, entity_key: str) -> Variant:
    total = experiment.total_weight
    if entity_key:
        digest = hashlib.sha256(
            f"{experiment.salt}:{entity_key}".encode("utf-8")
        ).hexdigest()
        point = (int(digest[:16], 16) / float(16**16)) * total
    else:
        point = random.random() * total

    cumulative = 0.0
    for variant in experiment.variants:
        cumulative += variant.weight
        if point < cumulative:
            return variant
    return experiment.variants[-1]


def _resolve_route(
    *,
    model_version: str | None,
    experiment: str | None,
    variant: str | None,
    entity_key: str,
    strict_experiment: bool,
) -> Route:
    # An explicit model version is the strongest pin (debugging/rollback).
    if model_version:
        return Route(model_version=_validate_version(model_version))

    experiment_name = (experiment or DEFAULT_EXPERIMENT or "").strip()
    if not experiment_name:
        return Route(model_version=_validate_version(DEFAULT_MODEL_VERSION))

    selected = EXPERIMENTS.get(experiment_name)
    if selected is None:
        if strict_experiment:
            raise HTTPException(
                status_code=404,
                detail=f"Unknown experiment: {experiment_name}",
            )
        logger.warning(
            "Default experiment %r is not configured; using %s",
            experiment_name,
            DEFAULT_MODEL_VERSION,
        )
        return Route(model_version=_validate_version(DEFAULT_MODEL_VERSION))

    if variant:
        for candidate in selected.variants:
            if candidate.name == variant:
                return Route(
                    model_version=candidate.model_version,
                    experiment=selected.name,
                    variant=candidate.name,
                )
        raise HTTPException(
            status_code=404,
            detail=f"Unknown variant {variant!r} for experiment {selected.name!r}",
        )

    chosen = _select_variant(selected, entity_key)
    return Route(
        model_version=chosen.model_version,
        experiment=selected.name,
        variant=chosen.name,
    )


def _route_from_request(request: Request, payload: dict[str, Any]) -> Route:
    experiment_header = request.headers.get("x-experiment")
    return _resolve_route(
        model_version=request.headers.get("x-model-version"),
        experiment=experiment_header,
        variant=request.headers.get("x-experiment-variant"),
        entity_key=_entity_key(request, payload),
        strict_experiment=bool(experiment_header),
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(timeout=PROXY_TIMEOUT_SECONDS)
    metrics_status = otel_metrics.configure_metrics(
        "ml-inference-proxy", "proxy"
    )
    logger.info(
        "Proxy worker=%s worker_urls=%s default_version=%s default_experiment=%s experiments=%s metrics=%s",
        WORKER_URL,
        WORKER_URLS or "-",
        DEFAULT_MODEL_VERSION,
        DEFAULT_EXPERIMENT or "-",
        ",".join(sorted(EXPERIMENTS)) or "-",
        metrics_status,
    )
    try:
        yield
    finally:
        await app.state.client.aclose()
        otel_metrics.shutdown_metrics()


app = FastAPI(title="instacart-reorder-proxy", version="1.0.0", lifespan=lifespan)

STAGE_TIMING_HEADERS = (
    "X-Preprocess-Time-Ms",
    "X-Inference-Time-Ms",
    "X-Postprocess-Time-Ms",
)

_KNOWN_ROUTES = frozenset(
    {
        "/health",
        "/v1/metadata",
        "/routes",
        "/v1/predict",
        "/v1/predict_online",
    }
)


def _route_template(request: Request) -> str:
    route = request.scope.get("route")
    path = getattr(route, "path", None)
    if path:
        return str(path)
    raw_path = request.url.path
    return raw_path if raw_path in _KNOWN_ROUTES else "unmatched"


@app.middleware("http")
async def add_process_time_header(request: Request, call_next: Any) -> Response:
    start_time = time.perf_counter()
    response: Response | None = None
    status_code = 500
    error_type = ""
    try:
        response = await call_next(request)
        status_code = response.status_code
    except Exception as exc:
        error_type = type(exc).__name__
        raise
    finally:
        process_time_ms = (time.perf_counter() - start_time) * 1000
        if response is not None:
            response.headers["X-Process-Time-Ms"] = f"{process_time_ms:.2f}"
        otel_metrics.record_proxy_request(
            route=_route_template(request),
            method=request.method,
            status_code=status_code,
            duration_ms=process_time_ms,
            model_version=getattr(request.state, "model_version", ""),
            experiment=getattr(request.state, "experiment", ""),
            variant=getattr(request.state, "variant", ""),
            error_type=error_type
            or getattr(request.state, "error_type", ""),
        )
    assert response is not None
    return response


async def _forward(
    request: Request,
    path: str,
    route: Route,
    payload: dict[str, Any] | None = None,
) -> Response:
    request.state.model_version = route.model_version
    request.state.experiment = route.experiment
    request.state.variant = route.variant
    request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
    headers = {
        "X-Model-Version": route.model_version,
        "X-Request-ID": request_id,
    }
    if route.experiment:
        headers["X-Experiment"] = route.experiment
        headers["X-Experiment-Variant"] = route.variant

    client: httpx.AsyncClient = request.app.state.client
    worker_url = _worker_url(route.model_version)
    worker_start = time.perf_counter()
    status_code = 0
    worker_error = ""
    try:
        if payload is None:
            response = await client.get(f"{worker_url}{path}", headers=headers)
        else:
            response = await client.post(
                f"{worker_url}{path}",
                json=payload,
                headers=headers,
            )
        status_code = response.status_code
    except httpx.HTTPError as exc:
        worker_error = type(exc).__name__
        request.state.error_type = worker_error
        raise HTTPException(
            status_code=502,
            detail=f"Worker unavailable: {type(exc).__name__}: {exc}",
        ) from exc
    except Exception as exc:
        worker_error = type(exc).__name__
        request.state.error_type = worker_error
        raise
    finally:
        otel_metrics.record_proxy_worker_request(
            model_version=route.model_version,
            status_code=status_code,
            duration_ms=(time.perf_counter() - worker_start) * 1000,
            error_type=worker_error,
        )

    forwarded = Response(
        content=response.content,
        status_code=response.status_code,
        media_type=response.headers.get("content-type"),
    )
    forwarded.headers["X-Model-Version"] = route.model_version
    forwarded.headers["X-Request-ID"] = request_id
    for header in STAGE_TIMING_HEADERS:
        value = response.headers.get(header)
        if value is not None:
            forwarded.headers[header] = value
    if route.experiment:
        forwarded.headers["X-Experiment"] = route.experiment
        forwarded.headers["X-Experiment-Variant"] = route.variant
    return forwarded


async def _worker_health(client: httpx.AsyncClient, url: str) -> dict[str, Any]:
    try:
        response = await client.get(f"{url}/health")
    except httpx.HTTPError as exc:
        return {
            "status": "unavailable",
            "error": f"{type(exc).__name__}: {exc}",
        }

    try:
        payload = response.json()
    except ValueError:
        payload = {"detail": response.text}

    payload.setdefault("status", "ok" if response.status_code == 200 else "degraded")
    return payload


@app.get("/health")
async def health(request: Request) -> JSONResponse:
    client: httpx.AsyncClient = request.app.state.client
    urls = list(dict.fromkeys([WORKER_URL, *WORKER_URLS.values()]))
    workers: dict[str, Any] = {}
    for url in urls:
        workers[url] = await _worker_health(client, url)

    default_health = workers[WORKER_URL]
    healthy = default_health.get("status") == "ok"
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "status": "ok" if healthy else "degraded",
            "role": "proxy",
            "worker_ready": healthy,
            "worker": default_health,
            "workers": workers,
            "worker_versions": WORKER_URLS,
        },
    )


async def _metadata(
    request: Request,
    model_version: str | None,
    experiment: str | None,
) -> Response:
    header_version = request.headers.get("x-model-version")
    header_experiment = request.headers.get("x-experiment")
    route = _resolve_route(
        model_version=model_version or header_version,
        experiment=experiment or header_experiment,
        variant=request.headers.get("x-experiment-variant"),
        entity_key=_entity_key(request, {}),
        strict_experiment=bool(experiment or header_experiment),
    )
    return await _forward(request, "/v1/metadata", route)


@app.get("/v1/metadata")
async def metadata_v1(
    request: Request,
    model_version: str | None = None,
    experiment: str | None = None,
) -> Response:
    return await _metadata(request, model_version, experiment)


@app.get("/routes")
def routes() -> dict:
    return {
        "default_model_version": DEFAULT_MODEL_VERSION,
        "default_experiment": DEFAULT_EXPERIMENT or None,
        "default_worker_url": WORKER_URL,
        "worker_urls": WORKER_URLS,
        "experiments": {
            name: {
                "salt": experiment.salt,
                "variants": [
                    {
                        "name": variant.name,
                        "model_version": variant.model_version,
                        "weight": variant.weight,
                    }
                    for variant in experiment.variants
                ],
            }
            for name, experiment in EXPERIMENTS.items()
        },
    }


async def _predict(
    request: Request,
    body: PredictRequest,
    worker_path: str,
) -> Response:
    payload = body.model_dump()
    route = _route_from_request(request, payload)
    return await _forward(request, worker_path, route, payload)


async def _predict_online(
    request: Request,
    body: OnlineRequest,
    worker_path: str,
) -> Response:
    payload = body.model_dump()
    route = _route_from_request(request, payload)
    return await _forward(request, worker_path, route, payload)


@app.post("/v1/predict", response_model=PredictResponse)
async def predict_v1(request: Request, body: PredictRequest) -> Response:
    return await _predict(request, body, "/v1/predict")


@app.post("/v1/predict_online", response_model=PredictResponse)
async def predict_online_v1(request: Request, body: OnlineRequest) -> Response:
    return await _predict_online(request, body, "/v1/predict_online")
