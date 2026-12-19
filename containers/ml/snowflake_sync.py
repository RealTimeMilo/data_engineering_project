"""
Publish the offline feature table and scored predictions to Snowflake.

Snowflake is a *second* sink next to the analytics Postgres: the pipeline keeps
writing parquet to S3 and rows to ``ml_analytics``, and additionally loads two
consumption tables when Snowflake is configured.

Tables (created on first write, unquoted/uppercase identifiers):

    INSTACART_FEATURES
        RUN_ID, USER_ID, PRODUCT_ID, EVENT_TIMESTAMP, LOADED_AT, <feature_columns>, LABEL
        One row per candidate (user, product) pair, i.e. the same frame written
        to ``features/instacart/offline/features.parquet`` for Feast.

    INSTACART_PREDICTIONS
        RUN_ID, USER_ID, PRODUCT_ID, LABEL, REORDER_PROBABILITY, SCORED_AT
        One row per pair scored by ``batch_score.py``.

Writes are idempotent per run: rows for ``ML_RUN_ID`` are deleted before the
new frame is loaded, so re-running a task does not duplicate data.

All writes are best-effort: a Snowflake outage logs a warning and leaves the S3
artifacts and Postgres rows untouched. Set ``SNOWFLAKE_REQUIRED=true`` to make
failures fatal.

Environment
-----------
SNOWFLAKE_ACCOUNT              account identifier (e.g. org-account)
SNOWFLAKE_USER                 user login name
SNOWFLAKE_ROLE                 optional role
SNOWFLAKE_WAREHOUSE            optional warehouse (needed for PUT/COPY)
SNOWFLAKE_DATABASE             target database
SNOWFLAKE_SCHEMA               target schema (default: ML)
SNOWFLAKE_FEATURES_TABLE       feature table (default: INSTACART_FEATURES)
SNOWFLAKE_PREDICTIONS_TABLE    prediction table (default: INSTACART_PREDICTIONS)
SNOWFLAKE_PRIVATE_KEY          PEM private key (preferred) or a path to one
SNOWFLAKE_PASSWORD             password fallback when no key is configured
SNOWFLAKE_CHUNK_SIZE           rows per write_pandas chunk (default: 50000)
SNOWFLAKE_REQUIRED             "true" to raise instead of warning
"""

from __future__ import annotations

import logging
import os
import re
import tempfile
from typing import Any, Iterable

logger = logging.getLogger("snowflake_sync")

ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "YN77269").strip()
USER = os.getenv("SNOWFLAKE_USER", "").strip()
ROLE = os.getenv("SNOWFLAKE_ROLE", "").strip()
WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "").strip()
DATABASE = os.getenv("SNOWFLAKE_DATABASE", "").strip()
SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "ML").strip() or "ML"
FEATURES_TABLE = (
    os.getenv("SNOWFLAKE_FEATURES_TABLE", "INSTACART_FEATURES").strip()
    or "INSTACART_FEATURES"
)
PREDICTIONS_TABLE = (
    os.getenv("SNOWFLAKE_PREDICTIONS_TABLE", "INSTACART_PREDICTIONS").strip()
    or "INSTACART_PREDICTIONS"
)
PRIVATE_KEY = os.getenv("SNOWFLAKE_PRIVATE_KEY", "").strip()
PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "")
CHUNK_SIZE = int(os.getenv("SNOWFLAKE_CHUNK_SIZE", "50000"))
REQUIRED = os.getenv("SNOWFLAKE_REQUIRED", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
RUN_ID = os.getenv("ML_RUN_ID", "manual")

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_private_key_path: str | None = None


def enabled() -> bool:
    """True when enough configuration is present to attempt a connection."""
    return bool(ACCOUNT and USER and DATABASE and (PRIVATE_KEY or PASSWORD))


def describe() -> dict[str, Any]:
    """Non-secret summary for diagnostics (used by check_connections.py)."""
    return {
        "enabled": enabled(),
        "account": ACCOUNT,
        "user": USER,
        "database": DATABASE,
        "schema": SCHEMA,
        "features_table": FEATURES_TABLE,
        "predictions_table": PREDICTIONS_TABLE,
        "auth": "key-pair" if PRIVATE_KEY else ("password" if PASSWORD else "none"),
    }


def _warn(exc: Exception) -> None:
    if REQUIRED:
        raise exc
    logger.warning("Snowflake write skipped: %s", exc)


def _identifier(value: str, label: str) -> str:
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid Snowflake {label}: {value!r}")
    return value


def _qualified(table: str) -> str:
    return ".".join(
        _identifier(part, label)
        for part, label in ((DATABASE, "database"), (SCHEMA, "schema"), (table, "table"))
    )


def _private_key_file() -> str:
    """Return a path to the PEM key, materialising the env value if needed."""
    global _private_key_path
    if _private_key_path and os.path.exists(_private_key_path):
        return _private_key_path
    if os.path.isfile(PRIVATE_KEY):
        _private_key_path = PRIVATE_KEY
        return _private_key_path
    fd, path = tempfile.mkstemp(prefix="snowflake-", suffix=".pem")
    os.close(fd)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(PRIVATE_KEY if PRIVATE_KEY.endswith("\n") else PRIVATE_KEY + "\n")
    os.chmod(path, 0o600)
    _private_key_path = path
    return path


def connect():
    """Open a Snowflake connection using key-pair auth, or a password."""
    import snowflake.connector

    kwargs: dict[str, Any] = {
        "account": ACCOUNT,
        "user": USER,
        "database": DATABASE,
        "schema": SCHEMA,
        "application": "instacart-ml",
        "login_timeout": 10,
        "network_timeout": 60,
    }
    if ROLE:
        kwargs["role"] = ROLE
    if WAREHOUSE:
        kwargs["warehouse"] = WAREHOUSE
    if PRIVATE_KEY:
        kwargs["private_key_file"] = _private_key_file()
    else:
        kwargs["password"] = PASSWORD
    return snowflake.connector.connect(**kwargs)


def _write(table: str, frame, run_id: str) -> None:
    """Replace one run's rows in ``table`` with ``frame`` (best-effort)."""
    if not enabled() or frame is None or frame.empty:
        return
    try:
        from snowflake.connector.pandas_tools import write_pandas

        qualified = _qualified(table)
        with connect() as conn:
            with conn.cursor() as cur:
                try:
                    cur.execute(f"DELETE FROM {qualified} WHERE RUN_ID = %s", (run_id,))
                except Exception as exc:  # noqa: BLE001
                    # The table is created by write_pandas on the first load.
                    if "does not exist" not in str(exc).lower():
                        raise
            success, chunks, rows, _ = write_pandas(
                conn,
                frame,
                table_name=table,
                database=DATABASE,
                schema=SCHEMA,
                chunk_size=CHUNK_SIZE,
                quote_identifiers=False,
                auto_create_table=True,
                overwrite=False,
            )
            if not success:
                raise RuntimeError(f"write_pandas reported failure for {qualified}")
            logger.info(
                "Snowflake: wrote %s rows to %s in %s chunk(s) (run_id=%s)",
                rows,
                qualified,
                chunks,
                run_id,
            )
    except Exception as exc:  # noqa: BLE001
        _warn(exc)


def record_features(frame, run_id: str | None = None) -> None:
    """Load the offline feature frame (one row per user/product pair)."""
    if not enabled():
        return
    run_id = run_id or RUN_ID
    try:
        import pandas as pd

        out = frame.copy()
        if "run_id" in out.columns:
            out = out.drop(columns=["run_id"])
        out.insert(0, "run_id", run_id)
        if "event_timestamp" in out.columns:
            out["event_timestamp"] = pd.to_datetime(
                out["event_timestamp"], utc=True
            ).dt.tz_localize(None)
        out["loaded_at"] = pd.Timestamp.utcnow().tz_localize(None)
        _write(FEATURES_TABLE, out, run_id)
    except Exception as exc:  # noqa: BLE001
        _warn(exc)


def record_predictions(
    run_id: str,
    user_ids: Iterable[Any],
    product_ids: Iterable[Any],
    labels: Iterable[Any],
    probabilities: Iterable[Any],
) -> None:
    """Load scored (user, product) pairs, mirroring analytics.record_predictions."""
    if not enabled():
        return
    try:
        import pandas as pd

        out = pd.DataFrame(
            {
                "run_id": run_id,
                "user_id": pd.Series(list(user_ids), dtype="int64"),
                "product_id": pd.Series(list(product_ids), dtype="int64"),
                "label": pd.array(list(labels), dtype="Int64"),
                "reorder_probability": pd.Series(
                    list(probabilities), dtype="float64"
                ),
                "scored_at": pd.Timestamp.utcnow().tz_localize(None),
            }
        )
        _write(PREDICTIONS_TABLE, out, run_id)
    except Exception as exc:  # noqa: BLE001
        _warn(exc)
