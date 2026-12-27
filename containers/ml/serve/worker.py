"""Internal model worker for the ML serving platform.

The worker owns the parts that must run close to the model:

* fetch the requested model version from S3 (``manifest.json`` + artifact),
* retrieve online features from the Feast Postgres store,
* preprocess the request frame, and
* run framework-specific inference through ``mltrain.serving``.

The public FastAPI proxy calls this service over HTTP. Workers are addressed by
model version through the ``X-Model-Version`` header, so a single worker can
serve several versions and the proxy can run experiments between them without a
model registry.

Endpoints (internal):
  GET  /health               -> worker/model/Feast readiness
  GET  /v1/metadata          -> model + feature metadata
  POST /v1/predict           -> raw feature instances
  POST /v1/predict_online    -> (user_id, product_id) pairs with Feast lookup
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import tempfile
import threading
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
import pandas as pd
from fastapi import FastAPI, HTTPException, Request, Response

import otel_metrics
from mltrain.serving import load_predictor
from schemas import OnlineRequest, PredictRequest, PredictResponse

logger = logging.getLogger("ml-worker")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    logger.addHandler(_handler)
logger.setLevel(os.getenv("ML_LOG_LEVEL", "INFO").upper())

AWS_REGION = os.getenv("AWS_REGION", "us-east-2")
S3_BUCKET = os.environ["ML_S3_BUCKET"]
MODELS_PREFIX = os.getenv("ML_MODELS_PREFIX", "models/instacart").strip("/")
DEFAULT_MODEL_VERSION = os.getenv("ML_MODEL_VERSION", "latest").strip() or "latest"
FEATURE_COLUMNS = [
    column.strip()
    for column in os.getenv("ML_FEATURE_COLUMNS", "").split(",")
    if column.strip()
]
MODEL_CACHE_SIZE = max(1, int(os.getenv("ML_MODEL_CACHE_SIZE", "4")))

FEAST_REPO = os.getenv("FEAST_REPO", "/app/feature_repo")
FEATURE_VIEW = "user_product_reorder_features"

if FEAST_REPO not in sys.path:
    sys.path.insert(0, FEAST_REPO)

_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


@dataclass(frozen=True)
class ModelBundle:
    version: str
    framework: str
    source: str
    loaded: Any
    feature_columns: list[str]


_CACHE: "OrderedDict[str, ModelBundle]" = OrderedDict()
_CACHE_LOCK = threading.Lock()
_state: dict[str, Any] = {
    "feast": None,
    "feast_error": None,
    "startup_model_error": None,
}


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


def _requested_version(request: Request, explicit: str | None = None) -> str:
    raw = (
        explicit
        or request.headers.get("x-model-version")
        or request.query_params.get("model_version")
        or DEFAULT_MODEL_VERSION
    )
    return _validate_version(raw)


def _download(client: Any, key: str, local_path: str) -> None:
    Path(local_path).parent.mkdir(parents=True, exist_ok=True)
    client.download_file(S3_BUCKET, key, local_path)


def _safe_model_file(name: str) -> str:
    relative = Path(str(name))
    if not name or relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"Unsafe model_file in manifest: {name!r}")
    return relative.as_posix()


def _download_bundle(version: str) -> ModelBundle:
    """Download one model version, preferring the manifest layout."""
    local = tempfile.mkdtemp(prefix=f"ml-worker-{version}-")
    prefix = f"{MODELS_PREFIX}/{version}"
    client = boto3.client("s3", region_name=AWS_REGION)
    errors: list[str] = []

    try:
        manifest_path = os.path.join(local, "manifest.json")
        _download(client, f"{prefix}/manifest.json", manifest_path)
        with open(manifest_path, encoding="utf-8") as handle:
            manifest = json.load(handle)

        model_file = _safe_model_file(str(manifest["model_file"]))
        model_path = os.path.join(local, model_file)
        _download(client, f"{prefix}/{model_file}", model_path)
        loaded = load_predictor(
            manifest,
            local,
            source=f"s3://{S3_BUCKET}/{prefix}/{model_file}",
        )
        features = loaded.feature_columns or FEATURE_COLUMNS
        if not features:
            raise RuntimeError(
                "manifest has no feature_columns and ML_FEATURE_COLUMNS is empty"
            )
        return ModelBundle(
            version=version,
            framework=loaded.framework,
            source=loaded.source,
            loaded=loaded,
            feature_columns=list(features),
        )
    except Exception as exc:  # noqa: BLE001 - legacy artifacts have no manifest
        errors.append(f"manifest: {type(exc).__name__}: {exc}")
        logger.info(
            "Manifest bundle unavailable for %s; trying legacy model.txt (%s)",
            version,
            exc,
        )

    # Legacy layout: a bare LightGBM model.txt with no manifest.
    try:
        model_path = os.path.join(local, "model.txt")
        _download(client, f"{prefix}/model.txt", model_path)
        manifest = {
            "framework": "lightgbm",
            "model_file": "model.txt",
            "feature_columns": FEATURE_COLUMNS,
        }
        loaded = load_predictor(
            manifest,
            local,
            source=f"s3://{S3_BUCKET}/{prefix}/model.txt",
        )
        if not FEATURE_COLUMNS:
            raise RuntimeError("ML_FEATURE_COLUMNS is empty")
        return ModelBundle(
            version=version,
            framework=loaded.framework,
            source=loaded.source,
            loaded=loaded,
            feature_columns=list(FEATURE_COLUMNS),
        )
    except Exception as exc:  # noqa: BLE001 - report both attempts
        errors.append(f"legacy: {type(exc).__name__}: {exc}")

    raise RuntimeError(
        f"could not load model version {version!r}: {'; '.join(errors)}"
    )


def _get_bundle(version: str) -> ModelBundle:
    version = _validate_version(version)
    with _CACHE_LOCK:
        cached = _CACHE.get(version)
        if cached is not None:
            _CACHE.move_to_end(version)
            otel_metrics.record_model_cache_lookup(
                model_version=version, hit=True
            )
            return cached
        otel_metrics.record_model_cache_lookup(model_version=version, hit=False)

    load_start = time.perf_counter()
    try:
        bundle = _download_bundle(version)
    except Exception as exc:
        otel_metrics.record_model_load(
            model_version=version,
            duration_ms=(time.perf_counter() - load_start) * 1000,
            outcome="error",
            error_type=type(exc).__name__,
        )
        raise
    otel_metrics.record_model_load(
        model_version=version,
        duration_ms=(time.perf_counter() - load_start) * 1000,
        outcome="success",
        framework=bundle.framework,
    )

    with _CACHE_LOCK:
        _CACHE[version] = bundle
        _CACHE.move_to_end(version)
        while len(_CACHE) > MODEL_CACHE_SIZE:
            _CACHE.popitem(last=False)
    logger.info(
        "Loaded model version=%s framework=%s source=%s",
        bundle.version,
        bundle.framework,
        bundle.source,
    )
    return bundle


def _bundle_or_503(version: str) -> ModelBundle:
    try:
        return _get_bundle(version)
    except HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001 - surface a clean serving error
        raise HTTPException(
            status_code=503,
            detail=f"Model version {version!r} unavailable: {exc}",
        ) from exc


def _init_feast() -> None:
    try:
        import feast_config  # noqa: WPS433 (runtime import)
        import features  # noqa: WPS433
        from feast import FeatureStore  # noqa: WPS433

        feast_config.write_feature_store_yaml(FEAST_REPO)
        store = FeatureStore(repo_path=FEAST_REPO)
        store.apply(
            [features.user, features.product, features.user_product_reorder_features]
        )
        _state["feast"] = store
        _state["feast_error"] = None
        logger.info("Feast online store ready")
    except Exception as exc:  # noqa: BLE001 - raw /v1/predict still works
        _state["feast"] = None
        _state["feast_error"] = f"{type(exc).__name__}: {exc}"
        logger.warning("Feast init failed: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    metrics_status = otel_metrics.configure_metrics(
        "ml-inference-worker", "worker"
    )
    logger.info("Worker metrics=%s", metrics_status)
    try:
        try:
            _get_bundle(DEFAULT_MODEL_VERSION)
            _state["startup_model_error"] = None
        except Exception as exc:  # noqa: BLE001 - model may not exist yet
            _state["startup_model_error"] = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "Default model %s not loaded at startup: %s",
                DEFAULT_MODEL_VERSION,
                exc,
            )
        _init_feast()
        yield
    finally:
        otel_metrics.shutdown_metrics()


app = FastAPI(title="instacart-reorder-worker", version="1.0.0", lifespan=lifespan)

_KNOWN_ROUTES = frozenset(
    {
        "/health",
        "/v1/metadata",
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
        otel_metrics.record_worker_request(
            route=_route_template(request),
            method=request.method,
            status_code=status_code,
            duration_ms=process_time_ms,
            model_version=getattr(request.state, "model_version", ""),
            framework=getattr(request.state, "framework", ""),
            error_type=error_type
            or getattr(request.state, "error_type", ""),
        )
    assert response is not None
    return response


def _elapsed_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000


def _set_stage_headers(
    response: Response,
    preprocess_ms: float,
    inference_ms: float,
    postprocess_ms: float,
) -> None:
    response.headers["X-Preprocess-Time-Ms"] = f"{preprocess_ms:.2f}"
    response.headers["X-Inference-Time-Ms"] = f"{inference_ms:.2f}"
    response.headers["X-Postprocess-Time-Ms"] = f"{postprocess_ms:.2f}"


def _log_inference_summary(
    *,
    route: str,
    status_code: int,
    total_ms: float,
    preprocess_ms: float,
    inference_ms: float,
    postprocess_ms: float,
) -> None:
    logger.info(
        "inference_summary route=%s status_code=%s total_ms=%.2f "
        "preprocess_ms=%.2f inference_ms=%.2f postprocess_ms=%.2f",
        route,
        status_code,
        total_ms,
        preprocess_ms,
        inference_ms,
        postprocess_ms,
    )


def _metric_version(request: Request) -> str:
    raw = (
        request.headers.get("x-model-version")
        or request.query_params.get("model_version")
        or DEFAULT_MODEL_VERSION
    )
    value = str(raw).strip()
    return value if _VERSION_RE.match(value) else "invalid"


def _observe_inference(
    request: Request,
    *,
    route: str,
    status_code: int,
    model_version: str,
    framework: str,
    num_items: int,
    total_ms: float,
    preprocess_ms: float,
    inference_ms: float,
    postprocess_ms: float,
    probability_mean: float | None = None,
    error_type: str = "",
) -> None:
    _log_inference_summary(
        route=route,
        status_code=status_code,
        total_ms=total_ms,
        preprocess_ms=preprocess_ms,
        inference_ms=inference_ms,
        postprocess_ms=postprocess_ms,
    )
    otel_metrics.record_inference(
        route=route,
        status_code=status_code,
        model_version=model_version,
        framework=framework,
        experiment=request.headers.get("x-experiment", ""),
        variant=request.headers.get("x-experiment-variant", ""),
        num_items=num_items,
        total_ms=total_ms,
        preprocess_ms=preprocess_ms,
        inference_ms=inference_ms,
        postprocess_ms=postprocess_ms,
        probability_mean=probability_mean,
        error_type=error_type,
    )


@app.get("/health")
def health() -> dict:
    loaded_versions = list(_CACHE)
    default_loaded = DEFAULT_MODEL_VERSION in _CACHE
    return {
        "status": "ok",
        "role": "worker",
        "model_version": DEFAULT_MODEL_VERSION,
        "model_loaded": default_loaded,
        "loaded_versions": loaded_versions,
        "feast_ready": _state["feast"] is not None,
        "model_error": None if default_loaded else _state["startup_model_error"],
        "feast_error": _state["feast_error"],
    }


@app.get("/v1/metadata")
def metadata(request: Request, model_version: str | None = None) -> dict:
    version = _requested_version(request, model_version)
    bundle = _bundle_or_503(version)
    request.state.model_version = bundle.version
    request.state.framework = bundle.framework
    return {
        "model": bundle.source,
        "model_version": bundle.version,
        "framework": bundle.framework,
        "n_features": len(bundle.feature_columns),
        "features": bundle.feature_columns,
        "feature_view": FEATURE_VIEW,
    }


def _run_predict(
    request: Request,
    body: PredictRequest,
    response: Response,
    route: str,
) -> PredictResponse:
    request_start = time.perf_counter()
    stage = "preprocess"
    stage_start = request_start
    preprocess_ms = inference_ms = postprocess_ms = 0.0
    metric_version = _metric_version(request)
    request.state.model_version = metric_version
    framework = ""
    num_items = len(body.instances)
    probability_mean: float | None = None

    try:
        if not body.instances:
            raise HTTPException(status_code=400, detail="No instances provided")

        version = _requested_version(request)
        metric_version = version
        request.state.model_version = version
        bundle = _bundle_or_503(version)
        framework = bundle.framework
        request.state.framework = framework
        frame = pd.DataFrame(body.instances)
        missing = [c for c in bundle.feature_columns if c not in frame.columns]
        if missing:
            raise HTTPException(
                status_code=422,
                detail=f"Missing feature columns: {missing}",
            )
        preprocess_ms = _elapsed_ms(stage_start)

        stage = "inference"
        stage_start = time.perf_counter()
        probabilities = bundle.loaded.predict_proba(
            frame[bundle.feature_columns]
        ).tolist()
        if probabilities:
            probability_mean = float(
                sum(probabilities) / len(probabilities)
            )
        inference_ms = _elapsed_ms(stage_start)

        stage = "postprocess"
        stage_start = time.perf_counter()
        result = PredictResponse(
            probabilities=probabilities,
            model=bundle.source,
            model_version=bundle.version,
        )
        postprocess_ms = _elapsed_ms(stage_start)

        _set_stage_headers(response, preprocess_ms, inference_ms, postprocess_ms)
        _observe_inference(
            request,
            route=route,
            status_code=200,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            probability_mean=probability_mean,
        )
        return result
    except HTTPException as exc:
        elapsed = _elapsed_ms(stage_start)
        if stage == "preprocess":
            preprocess_ms = elapsed
        elif stage == "inference":
            inference_ms = elapsed
        else:
            postprocess_ms = elapsed
        error_type = type(exc).__name__
        request.state.error_type = error_type
        _observe_inference(
            request,
            route=route,
            status_code=exc.status_code,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            error_type=error_type,
        )
        raise
    except Exception as exc:
        elapsed = _elapsed_ms(stage_start)
        if stage == "preprocess":
            preprocess_ms = elapsed
        elif stage == "inference":
            inference_ms = elapsed
        else:
            postprocess_ms = elapsed
        error_type = type(exc).__name__
        request.state.error_type = error_type
        _observe_inference(
            request,
            route=route,
            status_code=500,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            error_type=error_type,
        )
        raise


def _run_predict_online(
    request: Request,
    body: OnlineRequest,
    response: Response,
    route: str,
) -> PredictResponse:
    request_start = time.perf_counter()
    stage = "preprocess"
    stage_start = request_start
    preprocess_ms = inference_ms = postprocess_ms = 0.0
    metric_version = _metric_version(request)
    request.state.model_version = metric_version
    framework = ""
    num_items = len(body.entities)
    probability_mean: float | None = None

    try:
        if not body.entities:
            raise HTTPException(status_code=400, detail="No entities provided")
        if _state["feast"] is None:
            raise HTTPException(
                status_code=503,
                detail=f"Feast online store unavailable: {_state['feast_error']}",
            )

        version = _requested_version(request)
        metric_version = version
        request.state.model_version = version
        bundle = _bundle_or_503(version)
        framework = bundle.framework
        request.state.framework = framework
        feature_refs = [f"{FEATURE_VIEW}:{c}" for c in bundle.feature_columns]
        feast_start = time.perf_counter()
        try:
            online_features = _state["feast"].get_online_features(
                features=feature_refs,
                entity_rows=body.entities,
            )
        except Exception as exc:
            otel_metrics.record_feast_lookup(
                duration_ms=_elapsed_ms(feast_start),
                outcome="error",
                error_type=type(exc).__name__,
            )
            raise
        else:
            otel_metrics.record_feast_lookup(
                duration_ms=_elapsed_ms(feast_start),
                outcome="success",
            )
        rows = online_features.to_dict()

        frame = pd.DataFrame(
            {column: rows.get(column, []) for column in bundle.feature_columns}
        )
        if frame.empty or frame.isnull().any(axis=None):
            raise HTTPException(
                status_code=404,
                detail="No online features for those entities",
            )
        preprocess_ms = _elapsed_ms(stage_start)

        stage = "inference"
        stage_start = time.perf_counter()
        probabilities = bundle.loaded.predict_proba(
            frame[bundle.feature_columns]
        ).tolist()
        if probabilities:
            probability_mean = float(
                sum(probabilities) / len(probabilities)
            )
        inference_ms = _elapsed_ms(stage_start)

        stage = "postprocess"
        stage_start = time.perf_counter()
        result = PredictResponse(
            probabilities=probabilities,
            model=bundle.source,
            model_version=bundle.version,
        )
        postprocess_ms = _elapsed_ms(stage_start)

        _set_stage_headers(response, preprocess_ms, inference_ms, postprocess_ms)
        _observe_inference(
            request,
            route=route,
            status_code=200,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            probability_mean=probability_mean,
        )
        return result
    except HTTPException as exc:
        elapsed = _elapsed_ms(stage_start)
        if stage == "preprocess":
            preprocess_ms = elapsed
        elif stage == "inference":
            inference_ms = elapsed
        else:
            postprocess_ms = elapsed
        error_type = type(exc).__name__
        request.state.error_type = error_type
        _observe_inference(
            request,
            route=route,
            status_code=exc.status_code,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            error_type=error_type,
        )
        raise
    except Exception as exc:
        elapsed = _elapsed_ms(stage_start)
        if stage == "preprocess":
            preprocess_ms = elapsed
        elif stage == "inference":
            inference_ms = elapsed
        else:
            postprocess_ms = elapsed
        error_type = type(exc).__name__
        request.state.error_type = error_type
        _observe_inference(
            request,
            route=route,
            status_code=500,
            model_version=metric_version,
            framework=framework,
            num_items=num_items,
            total_ms=_elapsed_ms(request_start),
            preprocess_ms=preprocess_ms,
            inference_ms=inference_ms,
            postprocess_ms=postprocess_ms,
            error_type=error_type,
        )
        raise


@app.post("/v1/predict", response_model=PredictResponse)
def predict_v1(
    request: Request,
    body: PredictRequest,
    response: Response,
) -> PredictResponse:
    return _run_predict(request, body, response, "/v1/predict")


@app.post("/v1/predict_online", response_model=PredictResponse)
def predict_online_v1(
    request: Request,
    body: OnlineRequest,
    response: Response,
) -> PredictResponse:
    return _run_predict_online(request, body, response, "/v1/predict_online")
