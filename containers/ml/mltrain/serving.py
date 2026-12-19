"""Load a model bundle from its manifest for framework-agnostic serving."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .adapters.base import BaseAdapter
from .registry import get_adapter


@dataclass
class LoadedModel:
    framework: str
    adapter: BaseAdapter
    model: Any
    feature_columns: list[str]
    source: str

    def predict_proba(self, frame: Any) -> Any:
        return self.adapter.predict_proba(self.model, frame)


def load_predictor(
    manifest: dict[str, Any],
    directory: str,
    source: str = "",
) -> LoadedModel:
    """Load the model named by manifest['model_file'] from directory."""
    framework = str(manifest["framework"])
    model_file = str(manifest["model_file"])
    adapter = get_adapter(framework)
    model = adapter.load(directory, model_file)
    return LoadedModel(
        framework=framework,
        adapter=adapter,
        model=model,
        feature_columns=[str(column) for column in manifest["feature_columns"]],
        source=source,
    )
