"""Response models for the order-history service."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from shared.schemas import PaginationMeta

OrderSource = Literal["instacart", "storefront"]
PurchaseBasis = Literal["storefront", "order_sequence", "none"]


class OrderSummary(BaseModel):
    order_id: str
    user_id: str
    source: OrderSource
    order_number: int | None = None
    ordered_at: datetime | None = None
    day_of_week: int | None = Field(
        default=None, description="0=Sunday … 6=Saturday"
    )
    hour_of_day: int | None = Field(default=None, ge=0, le=23)
    days_since_prior_order: float | None = None
    item_count: int = Field(ge=0, description="Distinct line items in the basket")
    unit_count: int = Field(ge=0, description="Units purchased (quantity aware)")
    reordered_item_count: int | None = Field(
        default=None, description="Historical Instacart reordered lines"
    )
    subtotal: float | None = None
    delivery_fee: float | None = None
    total: float | None = None


class OrderListResponse(BaseModel):
    user_id: str
    orders: list[OrderSummary]
    pagination: PaginationMeta


class BasketItem(BaseModel):
    product_id: int
    product_name: str
    aisle: str | None = None
    department: str | None = None
    quantity: int = Field(ge=1)
    unit_price: float | None = None
    line_total: float | None = None
    add_to_cart_order: int | None = None
    reordered: bool | None = None


class BasketResponse(BaseModel):
    order_id: str
    user_id: str
    source: OrderSource
    session_id: str | None = None
    order_number: int | None = None
    ordered_at: datetime | None = None
    day_of_week: int | None = None
    hour_of_day: int | None = None
    days_since_prior_order: float | None = None
    item_count: int = Field(ge=0)
    unit_count: int = Field(ge=0)
    subtotal: float | None = None
    delivery_fee: float | None = None
    total: float | None = None
    items: list[BasketItem]


class PurchaseEvent(BaseModel):
    order_id: str
    source: OrderSource
    ordered_at: datetime | None = None
    order_number: int | None = None
    quantity: int = Field(ge=1)
    add_to_cart_order: int | None = None
    reordered: bool | None = None
    days_since_first_order: float | None = None


class ProductReference(BaseModel):
    product_id: int
    product_name: str
    aisle_id: int | None = None
    aisle: str | None = None
    department_id: int | None = None
    department: str | None = None
    total_orders: int | None = None
    reorder_rate: float | None = None


class ProductHistoryResponse(BaseModel):
    user_id: str
    product: ProductReference
    times_bought: int = Field(ge=0, description="Distinct orders containing the product")
    historical_times_bought: int = Field(ge=0)
    storefront_times_bought: int = Field(ge=0)
    total_quantity: int = Field(ge=0)
    historical_reorder_count: int = Field(ge=0)
    storefront_repeat_purchases: int = Field(ge=0)
    reorder_count: int = Field(ge=0)
    reorder_rate: float | None = None
    historical_reorder_rate: float | None = None
    average_add_to_cart_order: float | None = None
    first_purchase_order_number: int | None = None
    last_purchase_order_number: int | None = None
    last_purchase_order_id: str | None = None
    last_purchased_at: datetime | None = None
    days_since_last_purchase: float | None = None
    days_since_last_purchase_basis: PurchaseBasis = "none"
    purchases: list[PurchaseEvent]
