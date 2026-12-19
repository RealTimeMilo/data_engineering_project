"""Scikit-learn adapter."""

from __future__ import annotations

import os
from importlib import import_module
from typing import Any

from .base import BaseAdapter, TrainData


class Adapter(BaseAdapter):
    framework = "sklearn"
    package_name = "scikit-learn"

    def _estimator(self, config: dict[str, Any]) -> Any:
        path = str(config.get("estimator", ""))
        if "." not in path:
            raise ValueError(
                "sklearn training.estimator must be a dotted import path, "
                "e.g. sklearn.ensemble.HistGradientBoostingClassifier"
            )
        module_name, class_name = path.rsplit(".", 1)
        estimator = getattr(import_module(module_name), class_name)
        return estimator(**dict(config.get("params") or {}))

    def fit(self, data: TrainData, config: dict[str, Any]) -> Any:
        model = self._estimator(config)
        model.fit(
            data.train[data.feature_columns],
            data.train[data.label_column],
        )
        return model

    def predict_proba(self, model: Any, frame: Any) -> Any:
        return model.predict_proba(frame)[:, 1]

    def save(self, model: Any, directory: str) -> str:
        import joblib

        filename = "model.joblib"
        joblib.dump(model, os.path.join(directory, filename))
        return filename

    def load(self, directory: str, filename: str) -> Any:
        import joblib

        return joblib.load(os.path.join(directory, filename))
