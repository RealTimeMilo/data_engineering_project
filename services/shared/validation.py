"""Validation and small response helpers shared by the services."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone

USER_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
ORDER_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,64}$")
MAX_LIMIT = 100
DEFAULT_LIMIT = 20


def validate_user_id(raw: str) -> str:
    value = (raw or "").strip()
    if not value:
        raise ValueError("userId must not be empty")
    if not USER_ID_PATTERN.fullmatch(value):
        raise ValueError(
            "userId must be 1-128 characters of letters, digits, '.', '_', ':' or '-'"
        )
    return value


def numeric_user_id(raw: str) -> int | None:
    """Return the historical Instacart integer user id, if the id is numeric."""
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None
    if value <= 0:
        return None
    return value


def parse_order_id(raw: str) -> tuple[str, str | int]:
    """Classify a basket id as ``("storefront", uuid)`` or ``("instacart", int)``."""
    value = (raw or "").strip()
    if not ORDER_ID_PATTERN.fullmatch(value):
        raise ValueError("orderId must be a UUID or a positive integer")
    try:
        return "storefront", uuid.UUID(value)
    except ValueError:
        pass
    try:
        number = int(value)
    except ValueError as exc:
        raise ValueError("orderId must be a UUID or a positive integer") from exc
    if number <= 0:
        raise ValueError("orderId must be a positive integer")
    return "instacart", number


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def days_between(later: datetime | None, earlier: datetime | None) -> float | None:
    if later is None or earlier is None:
        return None
    return round((later - earlier).total_seconds() / 86400.0, 2)


def clamp_limit(limit: int) -> int:
    return max(1, min(int(limit), MAX_LIMIT))
