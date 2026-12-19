"""LightGBM adapter."""

from __future__ import annotations

import os
from typing import Any

from .base import BaseAdapter, TrainData


class Adapter(BaseAdapter):
    framework = "lightgbm"
    package_name = "lightgbm"

    def fit(self, data: TrainData, config: dict[str, Any]) -> Any:
        import lightgbm as lgb

        features = data.feature_columns
        dtrain = lgb.Dataset(
            data.train[features],
            label=data.train[data.label_column],
        )
        dvalid = lgb.Dataset(
            data.validation[features],
            label=data.validation[data.label_column],
            reference=dtrain,
        )
        callbacks = []
        early_stopping = config.get("early_stopping_rounds")
        if early_stopping:
            callbacks.append(lgb.early_stopping(int(early_stopping)))

        return lgb.train(
            dict(config.get("params") or {}),
            dtrain,
            num_boost_round=int(config.get("num_boost_round", 100)),
            valid_sets=[dvalid],
            valid_names=["valid"],
            callbacks=callbacks,
        )

    def predict_proba(self, model: Any, frame: Any) -> Any:
        return model.predict(frame)

    def save(self, model: Any, directory: str) -> str:
        filename = "model.txt"
        model.save_model(os.path.join(directory, filename))
        return filename

    def load(self, directory: str, filename: str) -> Any:
        import lightgbm as lgb

        return lgb.Booster(model_file=os.path.join(directory, filename))
