"""
Score a candidate set with the promoted ``models/instacart/latest`` model.

This is the batch consumption path that runs alongside training. It reads a
feature split (default: ``test``), applies the current promoted booster, and
writes one row per ``(user, product)`` pair to
``ml_analytics.model_predictions``. The JSON summary lands under
``models/instacart/batch_scoring/<run_id>.json``.

Environment
-----------
ML_BATCH_SCORE_SPLIT   Feature split to score: train / validation / test
ML_BATCH_SCORE_LIMIT   Optional row cap (0 = score the whole split)
"""

from __future__ import annotations

import os
import tempfile

import lightgbm as lgb
import numpy as np

import analytics
import snowflake_sync
from config import (
    FEATURE_COLUMNS,
    FEATURES_PREFIX,
    LABEL_COLUMN,
    MODELS_PREFIX,
    RUN_ID,
    S3_BUCKET,
    s3_uri,
)
from utils import configure_logging, download_file, read_parquet, write_json

logger = configure_logging("batch_score")

SPLIT = os.getenv("ML_BATCH_SCORE_SPLIT", "test").strip() or "test"
LIMIT = int(os.getenv("ML_BATCH_SCORE_LIMIT", "0"))
REPORT_KEY = f"{MODELS_PREFIX}/batch_scoring/{RUN_ID}.json"


def _download_latest_model() -> str:
    local_path = os.path.join(tempfile.mkdtemp(), "model.txt")
    download_file(S3_BUCKET, f"{MODELS_PREFIX}/latest/model.txt", local_path)
    return local_path


def main() -> None:
    analytics.start_run(
        RUN_ID,
        {
            "split": SPLIT,
            "limit": LIMIT,
            "model": f"{MODELS_PREFIX}/latest",
        },
    )

    try:
        model_path = _download_latest_model()
        booster = lgb.Booster(model_file=model_path)

        frame = read_parquet(f"{s3_uri(FEATURES_PREFIX)}/{SPLIT}")
        if LIMIT > 0:
            frame = frame.head(LIMIT)
        if frame.empty:
            raise RuntimeError(f"Feature split {SPLIT!r} is empty")

        missing = [column for column in FEATURE_COLUMNS if column not in frame.columns]
        if missing:
            raise RuntimeError(f"Feature split {SPLIT!r} is missing columns: {missing}")

        probabilities = booster.predict(frame[FEATURE_COLUMNS])
        labels = (
            frame[LABEL_COLUMN].astype(int).to_numpy()
            if LABEL_COLUMN in frame.columns
            else [None] * len(frame)
        )

        analytics.record_predictions(
            RUN_ID,
            user_ids=frame["user_id"].to_numpy(),
            product_ids=frame["product_id"].to_numpy(),
            labels=labels,
            probabilities=probabilities,
        )
        # Optional Snowflake consumption copy (no-op unless SNOWFLAKE_* is set).
        snowflake_sync.record_predictions(
            RUN_ID,
            user_ids=frame["user_id"].to_numpy(),
            product_ids=frame["product_id"].to_numpy(),
            labels=labels,
            probabilities=probabilities,
        )

        metrics: dict[str, float] = {
            "rows_scored": float(len(frame)),
            "avg_probability": float(np.mean(probabilities)),
            "positive_rate": float(np.mean(probabilities >= 0.5)),
            "best_iteration": float(booster.best_iteration or 0),
        }
        if LABEL_COLUMN in frame.columns:
            metrics["label_positive_rate"] = float(np.mean(labels))
            metrics["accuracy"] = float(
                np.mean((probabilities >= 0.5).astype(int) == labels)
            )
        analytics.record_metrics(RUN_ID, "batch_score", metrics)

        report = {
            "run_id": RUN_ID,
            "stage": "batch_score",
            "model": f"s3://{S3_BUCKET}/{MODELS_PREFIX}/latest/model.txt",
            "split": SPLIT,
            "limit": LIMIT,
            "rows_scored": int(len(frame)),
            "metrics": metrics,
        }
        write_json(S3_BUCKET, REPORT_KEY, report)

        logger.info(
            "Batch scoring complete: split=%s rows=%s avg_probability=%.4f report=s3://%s/%s",
            SPLIT,
            len(frame),
            metrics["avg_probability"],
            S3_BUCKET,
            REPORT_KEY,
        )
        analytics.finish_run(RUN_ID, "succeeded")
    except Exception:
        analytics.finish_run(RUN_ID, "failed")
        raise


if __name__ == "__main__":
    main()
