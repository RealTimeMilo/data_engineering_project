"""Environment-driven configuration shared by the read-model services."""

from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import quote_plus

DEFAULT_POOL_MIN_SIZE = 1
DEFAULT_POOL_MAX_SIZE = 10
DEFAULT_COMMAND_TIMEOUT_SECONDS = 30.0


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name, "1" if default else "0").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def database_url_from_env() -> str:
    """Build a PostgreSQL DSN from DATABASE_URL or discrete POSTGRES_* vars."""
    explicit = os.getenv("DATABASE_URL")
    if explicit:
        return explicit
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "instacart")
    user = quote_plus(os.getenv("POSTGRES_USER", "instacart"))
    password = quote_plus(os.getenv("POSTGRES_PASSWORD", "instacart"))
    return f"postgresql://{user}:{password}@{host}:{port}/{database}"


@dataclass(frozen=True)
class ServiceSettings:
    service_name: str
    database_url: str
    pool_min_size: int = DEFAULT_POOL_MIN_SIZE
    pool_max_size: int = DEFAULT_POOL_MAX_SIZE
    command_timeout_seconds: float = DEFAULT_COMMAND_TIMEOUT_SECONDS
    read_only: bool = True
    log_level: str = "INFO"

    @classmethod
    def from_env(cls, service_name: str) -> "ServiceSettings":
        pool_min = max(0, _env_int("SERVICE_DB_POOL_MIN_SIZE", DEFAULT_POOL_MIN_SIZE))
        pool_max = max(1, _env_int("SERVICE_DB_POOL_MAX_SIZE", DEFAULT_POOL_MAX_SIZE))
        if pool_min > pool_max:
            pool_min = pool_max
        return cls(
            service_name=service_name,
            database_url=database_url_from_env(),
            pool_min_size=pool_min,
            pool_max_size=pool_max,
            command_timeout_seconds=max(
                1.0,
                _env_float(
                    "SERVICE_DB_COMMAND_TIMEOUT_SECONDS",
                    DEFAULT_COMMAND_TIMEOUT_SECONDS,
                ),
            ),
            read_only=_env_bool("SERVICE_DB_READ_ONLY", True),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
