"""Load and validate the YAML training-job specification."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

_ENV_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True)
class Metadata:
    name: str
    framework: str


@dataclass(frozen=True)
class TaskSpec:
    type: str
    label_column: str


@dataclass(frozen=True)
class DataSpec:
    backend: str
    format: str
    train_uri: str
    validation_uri: str
    test_uri: str | None
    feature_columns: list[str]


@dataclass(frozen=True)
class ArtifactSpec:
    output_uri: str
    promote_to: str | None = None


@dataclass(frozen=True)
class JobSpec:
    metadata: Metadata
    task: TaskSpec
    data: DataSpec
    training: dict[str, Any]
    resources: dict[str, Any]
    artifacts: ArtifactSpec
    path: Path


def _expand(value: Any, run_id: str) -> Any:
    """Expand ${VAR} references using the environment and the current run id."""
    if isinstance(value, str):

        def replace(match: re.Match) -> str:
            name = match.group(1)
            if name == "run_id":
                return run_id
            if name in os.environ:
                return os.environ[name]
            raise ValueError(f"Missing environment variable in job spec: {name}")

        return _ENV_VAR.sub(replace, value)
    if isinstance(value, list):
        return [_expand(item, run_id) for item in value]
    if isinstance(value, dict):
        return {key: _expand(item, run_id) for key, item in value.items()}
    return value


def load_spec(path: str | Path, run_id: str | None = None) -> JobSpec:
    """Read a YAML job spec and return a validated JobSpec."""
    path = Path(path)
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Job spec must be a mapping: {path}")

    run_id = run_id or os.getenv("ML_RUN_ID", "local")
    raw = _expand(raw, run_id)

    metadata = raw.get("metadata") or {}
    task = raw.get("task") or {}
    data = raw.get("data") or {}
    artifacts = raw.get("artifacts") or {}

    missing = [
        f"{section}.{key}"
        for section, values, keys in (
            ("metadata", metadata, ("name", "framework")),
            ("task", task, ("type", "label_column")),
            ("data", data, ("train_uri", "validation_uri", "feature_columns")),
            ("artifacts", artifacts, ("output_uri",)),
        )
        for key in keys
        if not values.get(key)
    ]
    if missing:
        raise ValueError(f"Missing required job-spec fields: {', '.join(missing)}")

    return JobSpec(
        metadata=Metadata(
            name=str(metadata["name"]),
            framework=str(metadata["framework"]),
        ),
        task=TaskSpec(
            type=str(task["type"]),
            label_column=str(task["label_column"]),
        ),
        data=DataSpec(
            backend=str(data.get("backend", "ray")),
            format=str(data.get("format", "parquet")),
            train_uri=str(data["train_uri"]),
            validation_uri=str(data["validation_uri"]),
            test_uri=str(data["test_uri"]) if data.get("test_uri") else None,
            feature_columns=[str(column) for column in data["feature_columns"]],
        ),
        training=dict(raw.get("training") or {}),
        resources=dict(raw.get("resources") or {}),
        artifacts=ArtifactSpec(
            output_uri=str(artifacts["output_uri"]),
            promote_to=(
                str(artifacts["promote_to"])
                if artifacts.get("promote_to")
                else None
            ),
        ),
        path=path,
    )
