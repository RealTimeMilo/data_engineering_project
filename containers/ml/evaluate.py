"""
Evaluate the trained model on the held-out test split and persist metrics.

The model is loaded from the run's manifest.json (LightGBM, XGBoost, or
scikit-learn) through mltrain's framework-agnostic predictor, with a fallback to
the legacy LightGBM ``model.txt`` artifact.

Besides the S3 artifacts, this stage records the evaluation metrics to MLflow and
publishes one row per scored (user, product) pair to the analytics Postgres that
Mode Analytics reads.
"""

import json
import os
import tempfile

import numpy as np

from mltrain.metrics import compute_metrics
from mltrain.serving import load_predictor

import analytics
from config import (
    FEATURE_COLUMNS,
    LABEL_COLUMN,
    MODELS_PREFIX,
    RUN_ID,
    S3_BUCKET,
    s3_uri,
)
from mlflow_utils import stage as mlflow_stage
from utils import configure_logging, download_file, read_parquet, write_json

logger = configure_logging("evaluate")


def _load_model():
    """Download the promoted/run model and return (loaded, manifest)."""
    tmp = tempfile.mkdtemp()
    candidates = (
        f"{MODELS_PREFIX}/{RUN_ID}",
        f"{MODELS_PREFIX}/latest",
    )

    for prefix in candidates:
        manifest_path = os.path.join(tmp, "manifest.json")
        try:
            download_file(S3_BUCKET, f"{prefix}/manifest.json", manifest_path)
            with open(manifest_path, encoding="utf-8") as handle:
                manifest = json.load(handle)
            model_file = str(manifest["model_file"])
        except Exception as exc:  # noqa: BLE001 - fall back to latest/legacy
            logger.warning("No usable manifest at %s (%s)", prefix, exc)
            continue

        model_path = os.path.join(tmp, model_file)
        try:
            download_file(S3_BUCKET, f"{prefix}/{model_file}", model_path)
        except Exception as exc:  # noqa: BLE001 - try the next candidate
            logger.warning(
                "Model %s missing under %s (%s)", model_file, prefix, exc
            )
            continue

        loaded = load_predictor(
            manifest,
            tmp,
            source=f"s3://{S3_BUCKET}/{prefix}/{model_file}",
        )
        logger.info(
            "Loaded %s model from %s", loaded.framework, loaded.source
        )
        return loaded, manifest

    # Legacy layout: a bare LightGBM model.txt with no manifest.
    for prefix in candidates:
        model_path = os.path.join(tmp, "model.txt")
        try:
            download_file(S3_BUCKET, f"{prefix}/model.txt", model_path)
        except Exception as exc:  # noqa: BLE001 - try the next candidate
            logger.warning("Legacy model.txt missing under %s (%s)", prefix, exc)
            continue

        manifest = {
            "framework": "lightgbm",
            "model_file": "model.txt",
            "feature_columns": FEATURE_COLUMNS,
            "label_column": LABEL_COLUMN,
        }
        loaded = load_predictor(
            manifest,
            tmp,
            source=f"s3://{S3_BUCKET}/{prefix}/model.txt",
        )
        logger.info("Loaded legacy LightGBM model from %s", loaded.source)
        return loaded, manifest

    raise RuntimeError(
        f"No model artifacts found under {MODELS_PREFIX}/{RUN_ID} or latest"
    )


def main() -> None:
    features_uri = s3_uri(os.getenv("ML_FEATURES_PREFIX", "features/instacart"))
    test_df = read_parquet(f"{features_uri}/test")
    logger.info("Evaluating on %s rows", len(test_df))

    loaded, manifest = _load_model()
    features = loaded.feature_columns or FEATURE_COLUMNS
    label_column = str(manifest.get("label_column") or LABEL_COLUMN)

    X = test_df[features]
    y = test_df[label_column].astype(int)
    proba = np.asarray(loaded.predict_proba(X), dtype=float)

    computed = compute_metrics(y, proba)
    metrics = {
        "run_id": RUN_ID,
        "stage": "evaluate",
        "framework": loaded.framework,
        "n_test_rows": int(computed["n_rows"]),
        "positive_rate": computed["positive_rate"],
        "mean_prediction": computed["mean_prediction"],
    }
    for key in ("roc_auc", "pr_auc", "accuracy", "log_loss"):
        if key in computed:
            metrics[key] = computed[key]

    best_iteration = getattr(loaded.model, "best_iteration", None)
    if best_iteration is not None:
        metrics["best_iteration"] = int(best_iteration or 0)

    logger.info("Evaluation metrics: %s", metrics)
    write_json(
        S3_BUCKET,
        f"{MODELS_PREFIX}/{RUN_ID}/eval_metrics.json",
        metrics,
    )

    with mlflow_stage("evaluate", tags={"model_run": RUN_ID}) as ml:
        ml.log_metrics(metrics)
        ml.log_dict(metrics, "eval_metrics.json")

    analytics.record_metrics(RUN_ID, "evaluate", metrics)
    analytics.record_predictions(
        RUN_ID,
        user_ids=test_df["user_id"].to_numpy(),
        product_ids=test_df["product_id"].to_numpy(),
        labels=y.to_numpy(),
        probabilities=proba,
    )
    logger.info("Evaluation complete.")


if __name__ == "__main__":
    main()
