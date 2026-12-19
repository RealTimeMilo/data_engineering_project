"""XGBoost adapter."""

from __future__ import annotations

import os
from typing import Any

from .base import BaseAdapter, TrainData


class Adapter(BaseAdapter):
    framework = "xgboost"
    package_name = "xgboost"

    def fit(self, data: TrainData, config: dict[str, Any]) -> Any:
        import xgboost as xgb

        features = data.feature_columns
        dtrain = xgb.DMatrix(
            data.train[features],
            label=data.train[data.label_column],
        )
        dvalid = xgb.DMatrix(
            data.validation[features],
            label=data.validation[data.label_column],
        )
        return xgb.train(
            dict(config.get("params") or {}),
            dtrain,
            num_boost_round=int(config.get("num_boost_round", 100)),
            evals=[(dvalid, "valid")],
            early_stopping_rounds=config.get("early_stopping_rounds"),
        )

    def predict_proba(self, model: Any, frame: Any) -> Any:
        import xgboost as xgb

        kwargs = {}
        best_iteration = getattr(model, "best_iteration", None)
        if best_iteration is not None:
            kwargs["iteration_range"] = (0, best_iteration + 1)
        return model.predict(xgb.DMatrix(frame), **kwargs)

    def save(self, model: Any, directory: str) -> str:
        filename = "model.json"
        model.save_model(os.path.join(directory, filename))
        return filename

    def load(self, directory: str, filename: str) -> Any:
        import xgboost as xgb

        booster = xgb.Booster()
        booster.load_model(os.path.join(directory, filename))
        return booster
