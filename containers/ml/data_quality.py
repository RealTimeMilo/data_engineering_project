"""
Validate the feature splits and publish drift / quality metrics.

The task is intentionally read-only: it never rewrites the feature parquet. It
compares the train and test distributions (population stability index), checks
null rates and label balance, writes a JSON report under
``features/instacart/quality/`` and records numeric metrics in
``ml_analytics.model_metrics`` under the ``data_quality`` stage.

Environment
-----------
ML_DQ_PSI_THRESHOLD        PSI above this value is a drift breach (default 0.2)
ML_DQ_MAX_NULL_FRACTION    Max tolerated null fraction per feature (default 0.05)
ML_DQ_FAIL_ON_THRESHOLD    "true" to fail the ECS task on a breach
"""

from __future__ import annotations

import os

import numpy as np
import pandas as pd

import analytics
from config import (
    FEATURE_COLUMNS,
    FEATURES_PREFIX,
    LABEL_COLUMN,
    RUN_ID,
    S3_BUCKET,
    s3_uri,
)
from utils import configure_logging, read_parquet, write_json

logger = configure_logging("data_quality")

PSI_THRESHOLD = float(os.getenv("ML_DQ_PSI_THRESHOLD", "0.2"))
MAX_NULL_FRACTION = float(os.getenv("ML_DQ_MAX_NULL_FRACTION", "0.05"))
FAIL_ON_THRESHOLD = os.getenv("ML_DQ_FAIL_ON_THRESHOLD", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}

SPLITS = ("train", "validation", "test")
REPORT_KEY = f"{FEATURES_PREFIX}/quality/{RUN_ID}.json"


def _num(value) -> float | None:
    """Convert numpy/pandas scalars to JSON-safe floats."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return float(value)


def _psi(expected: pd.Series, actual: pd.Series, bins: int = 10) -> float:
    """Population stability index between two numeric samples.

    PSI < 0.1 is usually considered stable, 0.1-0.2 moderate drift, and > 0.2
    significant drift. Edges come from the expected (train) quantiles so the
    score is comparable across runs.
    """
    expected_values = pd.to_numeric(expected, errors="coerce").dropna().to_numpy(dtype=float)
    actual_values = pd.to_numeric(actual, errors="coerce").dropna().to_numpy(dtype=float)
    if expected_values.size == 0 or actual_values.size == 0:
        return 0.0

    edges = np.unique(np.quantile(expected_values, np.linspace(0.0, 1.0, bins + 1)))
    if edges.size < 2:
        return 0.0

    # digitize puts the maximum value in the final bucket (histogram does not).
    expected_idx = np.digitize(expected_values, edges[1:-1])
    actual_idx = np.digitize(actual_values, edges[1:-1])
    expected_counts = np.bincount(expected_idx, minlength=edges.size - 1)
    actual_counts = np.bincount(actual_idx, minlength=edges.size - 1)

    expected_pct = (expected_counts + 1e-6) / (expected_values.size + 1e-6 * edges.size)
    actual_pct = (actual_counts + 1e-6) / (actual_values.size + 1e-6 * edges.size)
    return float(np.sum((actual_pct - expected_pct) * np.log(actual_pct / expected_pct)))


def _feature_stats(frame: pd.DataFrame) -> dict[str, dict[str, float | None]]:
    stats: dict[str, dict[str, float | None]] = {}
    for column in FEATURE_COLUMNS:
        if column not in frame.columns:
            continue
        series = pd.to_numeric(frame[column], errors="coerce")
        has_values = bool(series.notna().any())
        stats[column] = {
            "mean": _num(series.mean()) if has_values else None,
            "std": _num(series.std()) if has_values else None,
            "min": _num(series.min()) if has_values else None,
            "max": _num(series.max()) if has_values else None,
        }
    return stats


def _split_report(frame: pd.DataFrame) -> dict:
    label = (
        pd.to_numeric(frame[LABEL_COLUMN], errors="coerce")
        if LABEL_COLUMN in frame.columns
        else None
    )
    null_fractions = (
        frame[[c for c in FEATURE_COLUMNS if c in frame.columns]].isna().mean()
        if any(c in frame.columns for c in FEATURE_COLUMNS)
        else pd.Series(dtype=float)
    )
    return {
        "rows": int(len(frame)),
        "positive_rate": _num(label.mean()) if label is not None else None,
        "max_null_fraction": _num(null_fractions.max()) if not null_fractions.empty else None,
        "columns_with_nulls": int((null_fractions > 0).sum()) if not null_fractions.empty else 0,
        "nulls_by_feature": {
            column: int(frame[column].isna().sum())
            for column in FEATURE_COLUMNS
            if column in frame.columns
        },
        "feature_stats": _feature_stats(frame),
    }


def _load_split(name: str) -> pd.DataFrame | None:
    uri = f"{s3_uri(FEATURES_PREFIX)}/{name}"
    try:
        frame = read_parquet(uri)
    except Exception as exc:  # noqa: BLE001 - a missing split is reported, not fatal
        logger.warning("Could not read %s split (%s): %s", name, uri, exc)
        return None
    logger.info("Loaded %s split: %s rows", name, len(frame))
    return frame


def main() -> None:
    params = {
        "psi_threshold": PSI_THRESHOLD,
        "max_null_fraction": MAX_NULL_FRACTION,
        "features_prefix": FEATURES_PREFIX,
    }
    analytics.start_run(RUN_ID, params)

    try:
        frames = {name: _load_split(name) for name in SPLITS}
        if frames["train"] is None and frames["test"] is None:
            raise RuntimeError(
                f"No train or test feature split found under {s3_uri(FEATURES_PREFIX)}"
            )

        reports = {
            name: _split_report(frame)
            for name, frame in frames.items()
            if frame is not None
        }

        drift: dict[str, float] = {}
        if frames["train"] is not None and frames["test"] is not None:
            for column in FEATURE_COLUMNS:
                if column in frames["train"].columns and column in frames["test"].columns:
                    drift[column] = _psi(frames["train"][column], frames["test"][column])

        max_psi = max(drift.values()) if drift else 0.0
        drifted = sorted(column for column, value in drift.items() if value > PSI_THRESHOLD)
        max_null_fraction = max(
            (report["max_null_fraction"] or 0.0) for report in reports.values()
        ) if reports else 0.0

        breaches: list[str] = []
        if max_null_fraction > MAX_NULL_FRACTION:
            breaches.append(
                f"max_null_fraction {max_null_fraction:.4f} > {MAX_NULL_FRACTION:.4f}"
            )
        if max_psi > PSI_THRESHOLD:
            breaches.append(f"max_psi {max_psi:.4f} > {PSI_THRESHOLD:.4f}")

        report = {
            "run_id": RUN_ID,
            "stage": "data_quality",
            "features_prefix": FEATURES_PREFIX,
            "psi_threshold": PSI_THRESHOLD,
            "max_null_fraction": MAX_NULL_FRACTION,
            "splits": reports,
            "drift": {
                "psi": drift,
                "max_psi": max_psi,
                "features_over_threshold": drifted,
            },
            "breaches": breaches,
        }
        write_json(S3_BUCKET, REPORT_KEY, report)

        metrics: dict[str, float] = {
            "train_rows": float(reports.get("train", {}).get("rows", 0)),
            "validation_rows": float(reports.get("validation", {}).get("rows", 0)),
            "test_rows": float(reports.get("test", {}).get("rows", 0)),
            "train_positive_rate": float(reports.get("train", {}).get("positive_rate") or 0.0),
            "test_positive_rate": float(reports.get("test", {}).get("positive_rate") or 0.0),
            "max_null_fraction": float(max_null_fraction),
            "max_psi": float(max_psi),
            "features_over_psi_threshold": float(len(drifted)),
            "feature_count": float(len(FEATURE_COLUMNS)),
        }
        metrics.update({f"psi_{column}": float(value) for column, value in drift.items()})
        analytics.record_metrics(RUN_ID, "data_quality", metrics)

        logger.info(
            "Data quality complete: rows=%s max_psi=%.4f breaches=%s report=s3://%s/%s",
            {name: report["rows"] for name, report in reports.items()},
            max_psi,
            breaches,
            S3_BUCKET,
            REPORT_KEY,
        )

        if breaches and FAIL_ON_THRESHOLD:
            raise RuntimeError("Data quality breaches: " + "; ".join(breaches))

        analytics.finish_run(RUN_ID, "succeeded")
    except Exception:
        analytics.finish_run(RUN_ID, "failed")
        raise


if __name__ == "__main__":
    main()
