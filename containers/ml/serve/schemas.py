"""Request/response contracts shared by the serving proxy and worker."""

from __future__ import annotations

from pydantic import BaseModel


class PredictRequest(BaseModel):
    instances: list[dict]


class OnlineRequest(BaseModel):
    entities: list[dict]  # [{"user_id": 1, "product_id": 2}, ...]


class PredictResponse(BaseModel):
    probabilities: list[float]
    model: str
    model_version: str | None = None
