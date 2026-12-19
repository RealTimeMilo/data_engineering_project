"""Train one model from a YAML job spec and publish its artifacts."""

from __future__ import annotations

import logging
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Iterator

from .artifacts import upload_directory, write_json, write_model_card
from .data import load_data
from .metrics import compute_metrics
from .registry import get_adapter
from .spec import JobSpec, load_spec

logger = logging.getLogger("mltrain")


class _NullRecorder:
    """No-op stand-in when MLflow is not configured."""

    def log_metrics(self, *args: Any, **kwargs: Any) -> None:
        return None

    def log_dict(self, *args: Any, **kwargs: Any) -> None:
        return None

    def log_artifact(self, *args: Any, **kwargs: Any) -> None:
        return None


@contextmanager
def _mlflow_stage(name: str, params: dict[str, Any]) -> Iterator[Any]:
    try:
        from mlflow_utils import stage
    except Exception as exc:  # noqa: BLE001 - optional integration
        logger.info("MLflow logging unavailable: %s", exc)
        yield _NullRecorder()
        return

    with stage(name, params=params) as recorder:
        yield recorder


def _framework_version(adapter: Any) -> str:
    try:
        return version(adapter.package_name)
    except PackageNotFoundError:
        return "unknown"


def _manifest(
    spec: JobSpec,
    run_id: str,
    model_file: str,
    metrics: dict[str, Any],
    adapter: Any,
) -> dict[str, Any]:
    return {
        "job": spec.metadata.name,
        "run_id": run_id,
        "framework": spec.metadata.framework,
        "framework_version": _framework_version(adapter),
        "task": spec.task.type,
        "label_column": spec.task.label_column,
        "feature_columns": spec.data.feature_columns,
        "model_file": model_file,
        "metrics": metrics,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "spec": spec.path.name,
    }


def _record_analytics(run_id: str, metrics: dict[str, Any]) -> None:
    try:
        import analytics

        if analytics.enabled():
            analytics.record_metrics(run_id, "train", metrics)
    except Exception as exc:  # noqa: BLE001 - telemetry is best-effort
        logger.warning("Analytics write skipped: %s", exc)


def run_job(spec_path: str | Path, run_id: str | None = None) -> dict[str, Any]:
    """Run a YAML training job and return its manifest."""
    run_id = run_id or os.getenv("ML_RUN_ID", "local")
    spec = load_spec(spec_path, run_id=run_id)
    adapter = get_adapter(spec.metadata.framework)

    logger.info(
        "Training %s with %s (run_id=%s)",
        spec.metadata.name,
        spec.metadata.framework,
        run_id,
    )
    data = load_data(spec)
    evaluation = data.test if data.test is not None else data.validation

    with _mlflow_stage(
        "train",
        params={
            "job": spec.metadata.name,
            "framework": spec.metadata.framework,
            **spec.training,
        },
    ) as recorder:
        model = adapter.fit(data, spec.training)
        probabilities = adapter.predict_proba(
            model,
            evaluation[data.feature_columns],
        )
        metrics = compute_metrics(evaluation[data.label_column], probabilities)

        with tempfile.TemporaryDirectory(prefix="mltrain-") as directory:
            model_file = adapter.save(model, directory)
            manifest = _manifest(
                spec,
                run_id=run_id,
                model_file=model_file,
                metrics=metrics,
                adapter=adapter,
            )
            write_json(Path(directory, "manifest.json"), manifest)
            write_json(Path(directory, "metrics.json"), metrics)
            write_model_card(directory, manifest)
            uploaded = upload_directory(directory, spec.artifacts.output_uri)

            recorder.log_metrics(metrics)
            recorder.log_dict(manifest, "manifest.json")
            recorder.log_artifact(
                os.path.join(directory, model_file),
                artifact_path="model",
            )

    _record_analytics(run_id, metrics)
    logger.info(
        "Uploaded %s artifacts to %s (metrics: %s)",
        uploaded,
        spec.artifacts.output_uri,
        metrics,
    )
    return manifest
