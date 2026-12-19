"""Order-history read service.

Exposes the transaction facts used by the reorder model:
  * order history for a user (historical Instacart + live storefront)
  * per-product purchase history (times bought, recency, reorder signals)
  * a single basket by historical order id or storefront order UUID
"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException, Path, Query

from shared.config import ServiceSettings
from shared.db import Database
from shared.schemas import PaginationMeta
from shared.service import build_service_app
from shared.validation import (
    clamp_limit,
    numeric_user_id,
    parse_order_id,
    validate_user_id,
)

from . import repository
from .schemas import (
    BasketResponse,
    OrderListResponse,
    OrderSummary,
    ProductHistoryResponse,
    ProductReference,
)

SERVICE_NAME = "order-history-service"
VERSION = "1.0.0"
settings = ServiceSettings.from_env(SERVICE_NAME)
database = Database(settings)
router = APIRouter()


def _user_or_404_error(exc: ValueError) -> HTTPException:
    return HTTPException(status_code=422, detail=str(exc))


@router.get(
    "/users/{user_id}/orders",
    response_model=OrderListResponse,
    tags=["orders"],
    summary="List a user's order history",
)
async def list_orders(
    user_id: str = Path(..., min_length=1, max_length=128),
    source: Literal["all", "instacart", "storefront"] = Query(
        "all", description="Filter by transaction source"
    ),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
) -> OrderListResponse:
    try:
        cleaned = validate_user_id(user_id)
    except ValueError as exc:
        raise _user_or_404_error(exc) from exc

    historical_user_id = numeric_user_id(cleaned)
    if not await repository.user_exists(database, cleaned, historical_user_id):
        raise HTTPException(status_code=404, detail="User not found")

    safe_limit = clamp_limit(limit)
    rows, total = await repository.list_orders(
        database,
        user_id=cleaned,
        historical_user_id=historical_user_id,
        source=None if source == "all" else source,
        limit=safe_limit,
        offset=offset,
    )
    orders = [
        OrderSummary(**{key: value for key, value in row.items() if key != "total_count"})
        for row in rows
    ]
    return OrderListResponse(
        user_id=cleaned,
        orders=orders,
        pagination=PaginationMeta(
            limit=safe_limit,
            offset=offset,
            total=total,
            has_more=offset + len(orders) < total,
        ),
    )


@router.get(
    "/users/{user_id}/products/{product_id}/history",
    response_model=ProductHistoryResponse,
    tags=["orders"],
    summary="Get a user's purchase history for one product",
)
async def product_history(
    user_id: str = Path(..., min_length=1, max_length=128),
    product_id: int = Path(..., gt=0),
) -> ProductHistoryResponse:
    try:
        cleaned = validate_user_id(user_id)
    except ValueError as exc:
        raise _user_or_404_error(exc) from exc

    historical_user_id = numeric_user_id(cleaned)
    if not await repository.user_exists(database, cleaned, historical_user_id):
        raise HTTPException(status_code=404, detail="User not found")

    product = await repository.get_product_metadata(database, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Product not found")

    history = await repository.get_product_history(
        database,
        user_id=cleaned,
        historical_user_id=historical_user_id,
        product_id=product_id,
    )
    if history is None:
        raise HTTPException(
            status_code=404,
            detail=f"No purchase history for product {product_id}",
        )

    return ProductHistoryResponse(
        user_id=cleaned,
        product=ProductReference(**product),
        **history,
    )


@router.get(
    "/baskets/{order_id}",
    response_model=BasketResponse,
    tags=["baskets"],
    summary="Get one basket by historical order id or storefront UUID",
)
async def basket(
    order_id: str = Path(..., min_length=1, max_length=64),
) -> BasketResponse:
    try:
        source, order_key = parse_order_id(order_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    record = await repository.get_basket(
        database, source=source, order_key=order_key
    )
    if record is None:
        raise HTTPException(status_code=404, detail="Basket not found")
    return BasketResponse(**record)


def create_app():
    return build_service_app(
        service_name=SERVICE_NAME,
        title="Instacart Order History Service",
        description=(
            "Read-only transaction service for order history, basket details and "
            "per-user/product reorder features (times bought, recency, reorder rate)."
        ),
        version=VERSION,
        database=database,
        settings=settings,
        routers=[router],
    )


app = create_app()
