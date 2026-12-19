"""Load train/validation/test frames from S3 or local parquet."""

from __future__ import annotations

import os

from .adapters.base import TrainData
from .spec import JobSpec


def _read_frame(uri: str, spec: JobSpec) -> object:
    columns = list(
        dict.fromkeys(spec.data.feature_columns + [spec.task.label_column])
    )
    if spec.data.backend == "pandas":
        import pandas as pd

        return pd.read_parquet(uri, columns=columns)

    if spec.data.backend != "ray":
        raise ValueError(
            f"Unsupported data backend {spec.data.backend!r}; use 'ray' or 'pandas'"
        )

    import ray

    if not ray.is_initialized():
        address = os.getenv("RAY_ADDRESS", "")
        if address:
            ray.init(
                address=address,
                ignore_reinit_error=True,
                logging_level="WARNING",
            )
        else:
            ray.init(
                ignore_reinit_error=True,
                logging_level="WARNING",
                include_dashboard=False,
            )

    if spec.data.format == "csv":
        dataset = ray.data.read_csv(uri).select_columns(columns)
    else:
        dataset = ray.data.read_parquet(uri, columns=columns)
    return dataset.to_pandas()


def load_data(spec: JobSpec) -> TrainData:
    """Load all configured splits into memory for the framework adapter."""
    train = _read_frame(spec.data.train_uri, spec)
    validation = _read_frame(spec.data.validation_uri, spec)
    test = _read_frame(spec.data.test_uri, spec) if spec.data.test_uri else None
    return TrainData(
        train=train,
        validation=validation,
        test=test,
        feature_columns=spec.data.feature_columns,
        label_column=spec.task.label_column,
    )
