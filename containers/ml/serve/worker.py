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
  GET  /health          -> worker/model/Feast readiness
  GET  /metadata        -> model + feature metadata
  POST /predict         -> raw feature instances
  POST /predict_online  -> (user_id, product_id) pairs with Feast lookup
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import tempfile
import threading
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
import pandas as pd
from fastapi import FastAPI, HTTPException, Request

from mltrain.serving import load_predictor
from schemas import OnlineRequest, PredictRequest, PredictResponse

logger = logging.getLogger("ml-worker")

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
            return cached

    bundle = _download_bundle(version)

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
    except Exception as exc:  # noqa: BLE001 - raw /predict still works
        _state["feast"] = None
        _state["feast_error"] = f"{type(exc).__name__}: {exc}"
        logger.warning("Feast init failed: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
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


app = FastAPI(title="instacart-reorder-worker", lifespan=lifespan)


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


@app.get("/metadata")
def metadata(request: Request, model_version: str | None = None) -> dict:
    version = _requested_version(request, model_version)
    bundle = _bundle_or_503(version)
    return {
        "model": bundle.source,
        "model_version": bundle.version,
        "framework": bundle.framework,
        "n_features": len(bundle.feature_columns),
        "features": bundle.feature_columns,
        "feature_view": FEATURE_VIEW,
    }


@app.post("/predict", response_model=PredictResponse)
def predict(request: Request, body: PredictRequest) -> PredictResponse:
    if not body.instances:
        raise HTTPException(status_code=400, detail="No instances provided")

    version = _requested_version(request)
    bundle = _bundle_or_503(version)
    frame = pd.DataFrame(body.instances)
    missing = [c for c in bundle.feature_columns if c not in frame.columns]
    if missing:
        raise HTTPException(
            status_code=422,
            detail=f"Missing feature columns: {missing}",
        )

    proba = bundle.loaded.predict_proba(frame[bundle.feature_columns]).tolist()
    return PredictResponse(
        probabilities=proba,
        model=bundle.source,
        model_version=bundle.version,
    )


@app.post("/predict_online", response_model=PredictResponse)
def predict_online(request: Request, body: OnlineRequest) -> PredictResponse:
    if not body.entities:
        raise HTTPException(status_code=400, detail="No entities provided")
    if _state["feast"] is None:
        raise HTTPException(
            status_code=503,
            detail=f"Feast online store unavailable: {_state['feast_error']}",
        )

    version = _requested_version(request)
    bundle = _bundle_or_503(version)
    feature_refs = [f"{FEATURE_VIEW}:{c}" for c in bundle.feature_columns]
    rows = _state["feast"].get_online_features(
        features=feature_refs,
        entity_rows=body.entities,
    ).to_dict()

    frame = pd.DataFrame(
        {column: rows.get(column, []) for column in bundle.feature_columns}
    )
    if frame.empty or frame.isnull().any(axis=None):
        raise HTTPException(
            status_code=404,
            detail="No online features for those entities",
        )

    proba = bundle.loaded.predict_proba(frame[bundle.feature_columns]).tolist()
    return PredictResponse(
        probabilities=proba,
        model=bundle.source,
        model_version=bundle.version,
    )
