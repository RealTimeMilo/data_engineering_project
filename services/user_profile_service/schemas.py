"""Response models for the user-profile service."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

ProfileSource = Literal["instacart", "storefront", "hybrid", "events"]
SegmentDimension = Literal[
    "lifecycle", "frequency", "tenure", "value", "shopping_mission"
]


class OrderFrequency(BaseModel):
    total_orders: int = Field(ge=0)
    historical_orders: int = Field(ge=0)
    storefront_orders: int = Field(ge=0)
    orders_per_month: float | None = None
    avg_days_between_orders: float | None = None
    avg_basket_size: float | None = None


class Engagement(BaseModel):
    total_items: int = Field(ge=0, description="Basket line items")
    total_units: int = Field(ge=0, description="Quantity-aware units")
    distinct_products: int = Field(ge=0)
    reorder_rate: float | None = Field(
        default=None, description="Historical reordered-line rate"
    )
    historical_reorder_rate: float | None = None
    favorite_department: str | None = None
    favorite_aisle: str | None = None


class CustomerValue(BaseModel):
    storefront_spend: float = Field(ge=0)
    avg_order_value: float | None = None


class LifecycleProfile(BaseModel):
    segment: str
    label: str
    description: str
    recency_days: float | None = None
    tenure_days: float | None = None
    score: float | None = Field(default=None, ge=0, le=1)


class UserProfileResponse(BaseModel):
    user_id: str
    source: ProfileSource
    generated_at: datetime
    first_order_at: datetime | None = None
    last_order_at: datetime | None = None
    tenure_days: float | None = None
    tenure_basis: Literal["live", "observed_history", "observed_history+live", "none"]
    days_since_last_order: float | None = None
    recency_basis: Literal["live", "dataset_snapshot"]
    order_frequency: OrderFrequency
    engagement: Engagement
    value: CustomerValue
    lifecycle: LifecycleProfile


class SegmentMembership(BaseModel):
    dimension: SegmentDimension
    code: str
    label: str
    description: str
    score: float | None = Field(default=None, ge=0, le=1)


class UserSegmentsResponse(BaseModel):
    user_id: str
    generated_at: datetime
    segments: list[SegmentMembership]
