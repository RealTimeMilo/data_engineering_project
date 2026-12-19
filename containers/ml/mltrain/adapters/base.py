"""Shared adapter contract for every supported ML framework."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any


@dataclass
class TrainData:
    train: Any
    validation: Any
    test: Any
    feature_columns: list[str]
    label_column: str


class BaseAdapter(ABC):
    """Framework-specific fit/predict/save/load implementation."""

    framework: str = ""
    package_name: str = ""

    @abstractmethod
    def fit(self, data: TrainData, config: dict[str, Any]) -> Any:
        """Train and return the native model object."""

    @abstractmethod
    def predict_proba(self, model: Any, frame: Any) -> Any:
        """Return positive-class probabilities."""

    @abstractmethod
    def save(self, model: Any, directory: str) -> str:
        """Save the model and return its filename relative to directory."""

    @abstractmethod
    def load(self, directory: str, filename: str) -> Any:
        """Load a model saved by save()."""
