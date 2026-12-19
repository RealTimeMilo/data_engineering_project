"""Derived customer-profile service.

Provides a single derived profile (tenure, frequency, engagement, value and
lifecycle) plus explainable segment memberships for a user. Metrics come from
the same historical Instacart orders and live storefront tables that feed the
reorder model.
"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Path

from shared.config import ServiceSettings
from shared.db import Database
from shared.service import build_service_app
from shared.validation import numeric_user_id, validate_user_id

from . import repository
from .schemas import (
    CustomerValue,
    Engagement,
    LifecycleProfile,
    OrderFrequency,
    UserProfileResponse,
    UserSegmentsResponse,
)
from .segments import all_segments, lifecycle_profile

SERVICE_NAME = "user-profile-service"
VERSION = "1.0.0"
settings = ServiceSettings.from_env(SERVICE_NAME)
database = Database(settings)
router = APIRouter()


@router.get(
    "/users/{user_id}/profile",
    response_model=UserProfileResponse,
    tags=["profiles"],
    summary="Get a derived customer profile",
)
async def profile(
    user_id: str = Path(..., min_length=1, max_length=128),
) -> UserProfileResponse:
    try:
        cleaned = validate_user_id(user_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    metrics = await repository.load_metrics(
        database,
        user_id=cleaned,
        historical_user_id=numeric_user_id(cleaned),
    )
    if metrics is None:
        raise HTTPException(status_code=404, detail="User not found")

    lifecycle = lifecycle_profile(metrics)
    return UserProfileResponse(
        user_id=cleaned,
        source=metrics["source"],
        generated_at=metrics["generated_at"],
        first_order_at=metrics["first_order_at"],
        last_order_at=metrics["last_order_at"],
        tenure_days=metrics["tenure_days"],
        tenure_basis=metrics["tenure_basis"],
        days_since_last_order=metrics["days_since_last_order"],
        recency_basis=(
            "live" if metrics["storefront_orders"] else "dataset_snapshot"
        ),
        order_frequency=OrderFrequency(
            total_orders=metrics["total_orders"],
            historical_orders=metrics["historical_orders"],
            storefront_orders=metrics["storefront_orders"],
            orders_per_month=metrics["orders_per_month"],
            avg_days_between_orders=metrics["avg_days_between_orders"],
            avg_basket_size=metrics["avg_basket_size"],
        ),
        engagement=Engagement(
            total_items=metrics["total_items"],
            total_units=metrics["total_units"],
            distinct_products=metrics["distinct_products"],
            reorder_rate=metrics["reorder_rate"],
            historical_reorder_rate=metrics["historical_reorder_rate"],
            favorite_department=metrics["favorite_department"],
            favorite_aisle=metrics["favorite_aisle"],
        ),
        value=CustomerValue(
            storefront_spend=metrics["storefront_spend"],
            avg_order_value=metrics["avg_order_value"],
        ),
        lifecycle=LifecycleProfile(
            segment=lifecycle.segment,
            label=lifecycle.label,
            description=lifecycle.description,
            recency_days=lifecycle.recency_days,
            tenure_days=lifecycle.tenure_days,
            score=lifecycle.score,
        ),
    )


@router.get(
    "/users/{user_id}/segments",
    response_model=UserSegmentsResponse,
    tags=["profiles"],
    summary="Get a user's explainable segment memberships",
)
async def segments(
    user_id: str = Path(..., min_length=1, max_length=128),
) -> UserSegmentsResponse:
    try:
        cleaned = validate_user_id(user_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    metrics = await repository.load_metrics(
        database,
        user_id=cleaned,
        historical_user_id=numeric_user_id(cleaned),
    )
    if metrics is None:
        raise HTTPException(status_code=404, detail="User not found")

    return UserSegmentsResponse(
        user_id=cleaned,
        generated_at=metrics["generated_at"],
        segments=all_segments(metrics),
    )


def create_app():
    return build_service_app(
        service_name=SERVICE_NAME,
        title="Instacart User Profile Service",
        description=(
            "Derived customer profile and segmentation service: tenure, order "
            "frequency, engagement, value and lifecycle/shopping-mission segments."
        ),
        version=VERSION,
        database=database,
        settings=settings,
        routers=[router],
    )


app = create_app()
