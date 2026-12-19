"""
Monitor the latest successful training run.

Reads the most recent ``instacart_ml_pipeline`` run and its ``evaluate``
metrics from the analytics Postgres, compares them with the run before it, and
records freshness / performance signals under the ``model_monitor`` stage. The
report is also written to ``models/instacart/monitoring/<run_id>.json``.

Environment
-----------
ML_REFERENCE_DAG_ID            DAG whose runs are the baseline (default instacart_ml_pipeline)
MODEL_MONITOR_MAX_AGE_HOURS    Flag a model older than this (default 168 = 7 days)
MODEL_MONITOR_MIN_ROC_AUC      Flag ROC-AUC below this value (default 0.6)
MODEL_MONITOR_FAIL_ON_THRESHOLD "true" to fail the ECS task on a breach
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

from psycopg2.extras import RealDictCursor

import analytics
from config import MODELS_PREFIX, RUN_ID, S3_BUCKET
from utils import configure_logging, write_json

logger = configure_logging("model_monitor")

REFERENCE_DAG_ID = os.getenv("ML_REFERENCE_DAG_ID", "instacart_ml_pipeline")
MAX_AGE_HOURS = float(os.getenv("MODEL_MONITOR_MAX_AGE_HOURS", "168"))
MIN_ROC_AUC = float(os.getenv("MODEL_MONITOR_MIN_ROC_AUC", "0.6"))
FAIL_ON_THRESHOLD = os.getenv(
    "MODEL_MONITOR_FAIL_ON_THRESHOLD", "false"
).strip().lower() in {"1", "true", "yes", "on"}

REPORT_KEY = f"{MODELS_PREFIX}/monitoring/{RUN_ID}.json"
REFERENCE_METRICS = (
    "roc_auc",
    "pr_auc",
    "accuracy",
    "log_loss",
    "n_test_rows",
    "positive_rate",
    "mean_prediction",
)


def _num(value) -> float | None:
    if value is None:
        return None
    return float(value)


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


def _recent_runs(cur, limit: int = 2) -> list[dict]:
    cur.execute(
        """
        SELECT run_id, started_at, finished_at, params
          FROM ml_analytics.pipeline_runs
         WHERE dag_id = %s
           AND status = 'succeeded'
         ORDER BY finished_at DESC NULLS LAST, started_at DESC
         LIMIT %s
        """,
        (REFERENCE_DAG_ID, limit),
    )
    return list(cur.fetchall())


def _evaluate_metrics(cur, run_id: str) -> dict[str, float]:
    cur.execute(
        """
        SELECT metric, value
          FROM ml_analytics.model_metrics
         WHERE run_id = %s
           AND stage = 'evaluate'
        """,
        (run_id,),
    )
    return {row["metric"]: float(row["value"]) for row in cur.fetchall()}


def _prediction_stats(cur, run_id: str) -> dict:
    cur.execute(
        """
        SELECT count(*) AS rows,
               avg(reorder_probability) AS avg_probability,
               avg(CASE WHEN reorder_probability >= 0.5 THEN 1.0 ELSE 0.0 END)
                   AS positive_rate,
               avg(label) AS label_positive_rate
          FROM ml_analytics.model_predictions
         WHERE run_id = %s
        """,
        (run_id,),
    )
    row = cur.fetchone() or {}
    return {
        "rows": int(row.get("rows") or 0),
        "avg_probability": _num(row.get("avg_probability")),
        "positive_rate": _num(row.get("positive_rate")),
        "label_positive_rate": _num(row.get("label_positive_rate")),
    }


def _write_no_reference(reason: str) -> None:
    report = {
        "run_id": RUN_ID,
        "stage": "model_monitor",
        "reference_dag_id": REFERENCE_DAG_ID,
        "status": reason,
        "breaches": [],
    }
    write_json(S3_BUCKET, REPORT_KEY, report)
    analytics.record_metrics(
        RUN_ID,
        "model_monitor",
        {"reference_runs": 0.0, "threshold_breaches": 0.0},
    )
    analytics.finish_run(RUN_ID, "succeeded")
    logger.warning("Model monitor: %s (report=s3://%s/%s)", reason, S3_BUCKET, REPORT_KEY)


def main() -> None:
    analytics.start_run(
        RUN_ID,
        {
            "reference_dag_id": REFERENCE_DAG_ID,
            "max_age_hours": MAX_AGE_HOURS,
            "min_roc_auc": MIN_ROC_AUC,
        },
    )

    try:
        if not analytics.enabled():
            _write_no_reference("analytics_disabled")
            return

        with analytics.connect() as conn, conn.cursor(
            cursor_factory=RealDictCursor
        ) as cur:
            runs = _recent_runs(cur)
            if not runs:
                _write_no_reference("no_reference_run")
                return

            reference = runs[0]
            previous = runs[1] if len(runs) > 1 else None
            current_metrics = _evaluate_metrics(cur, reference["run_id"])
            previous_metrics = (
                _evaluate_metrics(cur, previous["run_id"]) if previous else {}
            )
            predictions = _prediction_stats(cur, reference["run_id"])

        finished_at = _as_utc(reference.get("finished_at"))
        age_hours = (
            (datetime.now(timezone.utc) - finished_at).total_seconds() / 3600.0
            if finished_at
            else None
        )

        breaches: list[str] = []
        if age_hours is not None and age_hours > MAX_AGE_HOURS:
            breaches.append(
                f"model age {age_hours:.1f}h > {MAX_AGE_HOURS:.0f}h"
            )
        roc_auc = current_metrics.get("roc_auc")
        if roc_auc is not None and roc_auc < MIN_ROC_AUC:
            breaches.append(f"roc_auc {roc_auc:.4f} < {MIN_ROC_AUC:.4f}")

        metrics: dict[str, float] = {
            "reference_runs": 1.0,
            "reference_age_hours": float(age_hours or 0.0),
            "prediction_rows": float(predictions["rows"]),
            "prediction_avg_probability": float(predictions["avg_probability"] or 0.0),
            "prediction_positive_rate": float(predictions["positive_rate"] or 0.0),
            "prediction_label_positive_rate": float(
                predictions["label_positive_rate"] or 0.0
            ),
            "threshold_breaches": float(len(breaches)),
        }
        for name in REFERENCE_METRICS:
            if name in current_metrics:
                metrics[f"reference_{name}"] = current_metrics[name]
        for name in ("roc_auc", "pr_auc", "accuracy", "log_loss"):
            if name in current_metrics and name in previous_metrics:
                metrics[f"{name}_delta_vs_previous"] = (
                    current_metrics[name] - previous_metrics[name]
                )

        report = {
            "run_id": RUN_ID,
            "stage": "model_monitor",
            "reference_dag_id": REFERENCE_DAG_ID,
            "reference_run_id": reference["run_id"],
            "reference_finished_at": str(reference.get("finished_at")),
            "previous_run_id": previous["run_id"] if previous else None,
            "age_hours": age_hours,
            "max_age_hours": MAX_AGE_HOURS,
            "min_roc_auc": MIN_ROC_AUC,
            "metrics": current_metrics,
            "previous_metrics": previous_metrics,
            "prediction_stats": predictions,
            "breaches": breaches,
        }
        write_json(S3_BUCKET, REPORT_KEY, report)
        analytics.record_metrics(RUN_ID, "model_monitor", metrics)

        logger.info(
            "Model monitor complete: reference=%s age=%.1fh roc_auc=%s breaches=%s",
            reference["run_id"],
            age_hours or 0.0,
            roc_auc,
            breaches,
        )

        if breaches and FAIL_ON_THRESHOLD:
            raise RuntimeError("Model monitor breaches: " + "; ".join(breaches))

        analytics.finish_run(RUN_ID, "succeeded")
    except Exception:
        analytics.finish_run(RUN_ID, "failed")
        raise


if __name__ == "__main__":
    main()
