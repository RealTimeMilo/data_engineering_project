# mltrain

YAML-driven training for the Instacart reorder pipeline. The same runner trains
LightGBM, XGBoost, and scikit-learn models and writes one artifact contract that
the serving layer can deploy without per-framework scripts.

## Usage

From the ML container image (`WORKDIR /app`):

```bash
python -m mltrain train --spec jobs/instacart_reorder_lightgbm.yaml
python -m mltrain train --spec jobs/instacart_reorder_xgboost.yaml
python -m mltrain train --spec jobs/instacart_reorder_sklearn.yaml
```

Locally, from `containers/ml`:

```bash
ML_S3_BUCKET=my-bucket PYTHONPATH=. \
  python -m mltrain train --spec jobs/instacart_reorder_sklearn.yaml
```

## Job spec

`jobs/*.yaml` select the framework and its native parameters:

- `metadata.framework`: `lightgbm`, `xgboost`, or `sklearn`
- `data.*`: S3 parquet URIs and feature columns
- `training.*`: framework-specific parameters
- `resources.*`: informational; the DAG maps these to ECS CPU/memory
- `artifacts.output_uri`: destination for the run artifacts

`${ML_S3_BUCKET}` and `${run_id}` are expanded at runtime.

## Artifacts

Each run writes:

```text
manifest.json     # framework, version, features, label, model file, metrics
metrics.json      # roc_auc, pr_auc, accuracy, log_loss, ...
model.txt         # LightGBM
model.json        # XGBoost
model.joblib      # scikit-learn
model_card.md
```

The existing `deploy.py` promotes the whole run directory to
`models/instacart/latest`, so any framework can be promoted the same way.

## Adding a framework

1. Implement `adapters/base.py` in a new module under `mltrain/adapters/`.
2. Register it in `mltrain/registry.py`.
3. Add a YAML spec under `jobs/`.
4. Add the dependency to `requirements.txt` (or use a separate framework image).
