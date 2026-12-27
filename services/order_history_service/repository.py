"""Read-only queries for historical Instacart orders."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from shared.db import Database

ALL_ORDER_PRODUCTS = """
    SELECT order_id, product_id, add_to_cart_order, reordered
    FROM order_products__prior
    UNION ALL
    SELECT order_id, product_id, add_to_cart_order, reordered
    FROM order_products__train
"""


async def user_exists(
    db: Database, user_id: str, historical_user_id: int | None
) -> bool:
    return bool(
        historical_user_id is not None
        and await db.fetchval(
            "SELECT EXISTS (SELECT 1 FROM orders WHERE user_id = $1::bigint)",
            historical_user_id,
        )
    )


async def list_orders(
    db: Database,
    *,
    user_id: str,
    historical_user_id: int | None,
    source: str | None,
    limit: int,
    offset: int,
) -> tuple[list[dict[str, Any]], int]:
    if historical_user_id is None or (source and source != "instacart"):
        return [], 0
    rows = await db.fetch(
        f"""
        WITH historical AS (
            SELECT
                o.order_id::text AS order_id,
                o.user_id::text AS user_id,
                'instacart'::text AS source,
                o.order_number,
                NULL::timestamptz AS ordered_at,
                o.order_dow::int AS day_of_week,
                o.order_hour_of_day::int AS hour_of_day,
                o.days_since_prior_order::double precision AS days_since_prior_order,
                COUNT(op.product_id)::int AS item_count,
                COUNT(op.product_id)::int AS unit_count,
                COUNT(*) FILTER (WHERE op.reordered = 1)::int
                    AS reordered_item_count,
                NULL::double precision AS subtotal,
                NULL::double precision AS delivery_fee,
                NULL::double precision AS total
            FROM orders o
            LEFT JOIN ({ALL_ORDER_PRODUCTS}) op ON op.order_id = o.order_id
            WHERE o.user_id = $1::bigint
            GROUP BY o.order_id, o.user_id, o.order_number, o.order_dow,
                     o.order_hour_of_day, o.days_since_prior_order
        )
        SELECT *, COUNT(*) OVER()::int AS total_count
        FROM historical
        ORDER BY order_number DESC NULLS LAST, order_id DESC
        LIMIT $2 OFFSET $3
        """,
        historical_user_id,
        limit,
        offset,
    )
    if not rows:
        return [], 0
    total = int(rows[0]["total_count"])
    return [dict(row) for row in rows], total

async def get_basket(
    db: Database,
    *,
    source: str,
    order_key: str | int,
) -> dict[str, Any] | None:
    if source != "instacart" or not isinstance(order_key, int):
        return None
    order = await db.fetchrow(
        """
        SELECT order_id::text AS order_id, user_id::text AS user_id,
               NULL::text AS session_id, order_number,
               NULL::timestamptz AS ordered_at,
               order_dow::int AS day_of_week,
               order_hour_of_day::int AS hour_of_day,
               days_since_prior_order::double precision AS days_since_prior_order,
               NULL::double precision AS subtotal,
               NULL::double precision AS delivery_fee,
               NULL::double precision AS total
        FROM orders
        WHERE order_id = $1::bigint
        """,
        order_key,
    )
    if order is None:
        return None
    items = await db.fetch(
        f"""
        SELECT op.product_id, p.product_name, p.aisle, p.department,
               1::int AS quantity, NULL::double precision AS unit_price,
               NULL::double precision AS line_total,
               op.add_to_cart_order::int AS add_to_cart_order,
               (op.reordered = 1) AS reordered
        FROM ({ALL_ORDER_PRODUCTS}) op
        JOIN product_analytics p ON p.product_id = op.product_id
        WHERE op.order_id = $1::bigint
        ORDER BY op.add_to_cart_order, op.product_id
        """,
        order_key,
    )
    result = dict(order)
    result["source"] = "instacart"
    result["items"] = [dict(row) for row in items]
    result["item_count"] = len(items)
    result["unit_count"] = len(items)
    return result

async def get_product_metadata(
    db: Database, product_id: int
) -> dict[str, Any] | None:
    row = await db.fetchrow(
        """
        SELECT product_id, product_name, aisle_id, aisle, department_id,
               department, total_orders::int AS total_orders,
               reorder_rate::double precision AS reorder_rate
        FROM product_analytics
        WHERE product_id = $1
        """,
        product_id,
    )
    return dict(row) if row is not None else None


async def get_product_history(
    db: Database,
    *,
    user_id: str,
    historical_user_id: int | None,
    product_id: int,
) -> dict[str, Any] | None:
    if historical_user_id is None:
        return None
    historical = await db.fetch(
        f"""
        WITH user_orders AS (
            SELECT order_id, order_number, days_since_prior_order,
                   SUM(COALESCE(days_since_prior_order, 0)) OVER (
                       ORDER BY order_number, order_id
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                   )::double precision AS day_offset
            FROM orders
            WHERE user_id = $1::bigint
        ),
        purchases AS (
            SELECT o.order_id::text AS order_id, o.order_number,
                   o.day_offset, op.add_to_cart_order, op.reordered,
                   (SELECT MAX(day_offset) FROM user_orders)::double precision
                       AS latest_day_offset
            FROM user_orders o
            JOIN ({ALL_ORDER_PRODUCTS}) op ON op.order_id = o.order_id
            WHERE op.product_id = $2
        )
        SELECT *
        FROM purchases
        ORDER BY order_number DESC, order_id DESC
        """,
        historical_user_id,
        product_id,
    )
    if not historical:
        return None

    historical_times = len(historical)
    historical_reorders = sum(
        1 for row in historical if int(row["reordered"]) == 1
    )
    add_positions = [
        int(row["add_to_cart_order"])
        for row in historical
        if row["add_to_cart_order"] is not None
    ]
    average_add_to_cart = (
        round(sum(add_positions) / len(add_positions), 2)
        if add_positions
        else None
    )
    order_numbers = [
        int(row["order_number"])
        for row in historical
        if row["order_number"] is not None
    ]
    latest_day_offset = float(historical[0]["latest_day_offset"])
    last_historical_offset = max(float(row["day_offset"]) for row in historical)
    days_since_last = round(
        max(0.0, latest_day_offset - last_historical_offset), 2
    )
    purchases = [
        {
            "order_id": row["order_id"],
            "source": "instacart",
            "ordered_at": None,
            "order_number": int(row["order_number"]),
            "quantity": 1,
            "add_to_cart_order": int(row["add_to_cart_order"]),
            "reordered": bool(row["reordered"]),
            "days_since_first_order": round(float(row["day_offset"]), 2),
        }
        for row in historical
    ]
    return {
        "times_bought": historical_times,
        "historical_times_bought": historical_times,
        "storefront_times_bought": 0,
        "total_quantity": historical_times,
        "historical_reorder_count": historical_reorders,
        "storefront_repeat_purchases": 0,
        "reorder_count": historical_reorders,
        "reorder_rate": round(historical_reorders / historical_times, 4),
        "historical_reorder_rate": round(
            historical_reorders / historical_times, 4
        ),
        "average_add_to_cart_order": average_add_to_cart,
        "first_purchase_order_number": min(order_numbers) if order_numbers else None,
        "last_purchase_order_number": max(order_numbers) if order_numbers else None,
        "last_purchase_order_id": historical[0]["order_id"],
        "last_purchased_at": None,
        "days_since_last_purchase": days_since_last,
        "days_since_last_purchase_basis": "order_sequence",
        "purchases": purchases,
    }
