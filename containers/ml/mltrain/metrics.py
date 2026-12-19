"""Shared binary-classification metrics for every framework adapter."""

from __future__ import annotations

from typing import Any

import numpy as np


def compute_metrics(y_true: Any, probabilities: Any) -> dict[str, float | int]:
    """Compute the metrics the Instacart pipeline records for a model."""
    from sklearn.metrics import (
        accuracy_score,
        average_precision_score,
        log_loss,
        roc_auc_score,
    )

    y_true = np.asarray(y_true).astype(int)
    probabilities = np.asarray(probabilities, dtype=float)

    metrics: dict[str, float | int] = {
        "n_rows": int(len(y_true)),
        "positive_rate": float(np.mean(y_true)) if len(y_true) else 0.0,
        "mean_prediction": (
            float(np.mean(probabilities)) if len(probabilities) else 0.0
        ),
    }

    # A one-class holdout makes AUC/PR-AUC undefined; keep the run useful.
    if len(np.unique(y_true)) > 1:
        metrics["roc_auc"] = float(roc_auc_score(y_true, probabilities))
        metrics["pr_auc"] = float(
            average_precision_score(y_true, probabilities)
        )
        metrics["log_loss"] = float(
            log_loss(y_true, np.clip(probabilities, 1e-7, 1 - 1e-7))
        )
        metrics["accuracy"] = float(
            accuracy_score(y_true, (probabilities >= 0.5).astype(int))
        )

    return metrics
