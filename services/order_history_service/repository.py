"""Read-only queries for historical Instacart and live storefront orders."""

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
        await db.fetchval(
            """
            SELECT
                (
                    $1::bigint IS NOT NULL
                    AND EXISTS (SELECT 1 FROM orders WHERE user_id = $1::bigint)
                )
                OR EXISTS (
                    SELECT 1 FROM storefront_orders WHERE user_id = $2
                )
                OR EXISTS (
                    SELECT 1 FROM interaction_events WHERE user_id = $2
                )
            """,
            historical_user_id,
            user_id,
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
                NULL::double precision AS total,
                1 AS sort_group
            FROM orders o
            LEFT JOIN ({ALL_ORDER_PRODUCTS}) op ON op.order_id = o.order_id
            WHERE $1::bigint IS NOT NULL AND o.user_id = $1::bigint
            GROUP BY o.order_id, o.user_id, o.order_number, o.order_dow,
                     o.order_hour_of_day, o.days_since_prior_order
        ),
        storefront AS (
            SELECT
                so.order_id::text AS order_id,
                so.user_id,
                'storefront'::text AS source,
                NULL::int AS order_number,
                so.created_at AS ordered_at,
                EXTRACT(DOW FROM so.created_at)::int AS day_of_week,
                EXTRACT(HOUR FROM so.created_at)::int AS hour_of_day,
                NULL::double precision AS days_since_prior_order,
                COUNT(oi.product_id)::int AS item_count,
                COALESCE(SUM(oi.quantity), 0)::int AS unit_count,
                NULL::int AS reordered_item_count,
                so.subtotal::double precision AS subtotal,
                so.delivery_fee::double precision AS delivery_fee,
                so.total::double precision AS total,
                0 AS sort_group
            FROM storefront_orders so
            LEFT JOIN storefront_order_items oi ON oi.order_id = so.order_id
            WHERE so.user_id = $2
            GROUP BY so.order_id, so.user_id, so.created_at, so.subtotal,
                     so.delivery_fee, so.total
        ),
        combined AS (
            SELECT * FROM historical
            UNION ALL
            SELECT * FROM storefront
        ),
        filtered AS (
            SELECT *
            FROM combined
            WHERE $3::text IS NULL OR source = $3::text
        )
        SELECT *, COUNT(*) OVER()::int AS total_count
        FROM filtered
        ORDER BY sort_group ASC,
                 ordered_at DESC NULLS LAST,
                 order_number DESC NULLS LAST,
                 order_id DESC
        LIMIT $4 OFFSET $5
        """,
        historical_user_id,
        user_id,
        source,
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
    if source == "storefront":
        order = await db.fetchrow(
            """
            SELECT order_id::text AS order_id, user_id, session_id,
                   NULL::int AS order_number, created_at AS ordered_at,
                   EXTRACT(DOW FROM created_at)::int AS day_of_week,
                   EXTRACT(HOUR FROM created_at)::int AS hour_of_day,
                   NULL::double precision AS days_since_prior_order,
                   subtotal::double precision AS subtotal,
                   delivery_fee::double precision AS delivery_fee,
                   total::double precision AS total
            FROM storefront_orders
            WHERE order_id = $1::uuid
            """,
            order_key,
        )
        if order is None:
            return None
        items = await db.fetch(
            """
            SELECT oi.product_id, p.product_name, p.aisle, p.department,
                   oi.quantity, oi.unit_price::double precision AS unit_price,
                   (oi.unit_price * oi.quantity)::double precision AS line_total,
                   NULL::int AS add_to_cart_order,
                   NULL::boolean AS reordered
            FROM storefront_order_items oi
            JOIN product_analytics p ON p.product_id = oi.product_id
            WHERE oi.order_id = $1::uuid
            ORDER BY oi.product_id
            """,
            order_key,
        )
        result = dict(order)
        result["source"] = "storefront"
        result["items"] = [dict(row) for row in items]
        result["item_count"] = len(items)
        result["unit_count"] = sum(int(row["quantity"]) for row in items)
        return result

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
    historical = await db.fetch(
        f"""
        WITH user_orders AS (
            SELECT order_id, order_number, days_since_prior_order,
                   SUM(COALESCE(days_since_prior_order, 0)) OVER (
                       ORDER BY order_number, order_id
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                   )::double precision AS day_offset
            FROM orders
            WHERE $1::bigint IS NOT NULL AND user_id = $1::bigint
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
    storefront = await db.fetch(
        """
        SELECT so.order_id::text AS order_id, so.created_at AS ordered_at,
               oi.quantity, oi.unit_price::double precision AS unit_price
        FROM storefront_orders so
        JOIN storefront_order_items oi ON oi.order_id = so.order_id
        WHERE so.user_id = $1 AND oi.product_id = $2
        ORDER BY so.created_at DESC, so.order_id DESC
        """,
        user_id,
        product_id,
    )

    if not historical and not storefront:
        return None

    historical_times = len(historical)
    storefront_times = len(storefront)
    historical_reorders = sum(
        1 for row in historical if int(row["reordered"]) == 1
    )
    historical_quantity = historical_times
    storefront_quantity = sum(int(row["quantity"]) for row in storefront)
    total_quantity = historical_quantity + storefront_quantity
    storefront_repeats = max(0, storefront_times - 1)
    reorder_count = historical_reorders + storefront_repeats
    times_bought = historical_times + storefront_times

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
    latest_day_offset = (
        float(historical[0]["latest_day_offset"]) if historical else None
    )
    last_historical_offset = (
        max(float(row["day_offset"]) for row in historical)
        if historical
        else None
    )

    now = datetime.now(timezone.utc)
    if storefront:
        last_purchased_at = storefront[0]["ordered_at"]
        days_since_last = round(
            (now - last_purchased_at).total_seconds() / 86400.0, 2
        )
        basis = "storefront"
        last_purchase_order_id = storefront[0]["order_id"]
    elif historical:
        days_since_last = round(
            max(0.0, float(latest_day_offset) - float(last_historical_offset)), 2
        )
        last_purchased_at = None
        basis = "order_sequence"
        last_purchase_order_id = historical[0]["order_id"]
    else:  # pragma: no cover - guarded by the empty check above
        days_since_last = None
        last_purchased_at = None
        basis = "none"
        last_purchase_order_id = None

    purchases: list[dict[str, Any]] = []
    for row in storefront:
        purchases.append(
            {
                "order_id": row["order_id"],
                "source": "storefront",
                "ordered_at": row["ordered_at"],
                "order_number": None,
                "quantity": int(row["quantity"]),
                "add_to_cart_order": None,
                "reordered": None,
                "days_since_first_order": None,
            }
        )
    for row in historical:
        purchases.append(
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
        )

    return {
        "times_bought": times_bought,
        "historical_times_bought": historical_times,
        "storefront_times_bought": storefront_times,
        "total_quantity": total_quantity,
        "historical_reorder_count": historical_reorders,
        "storefront_repeat_purchases": storefront_repeats,
        "reorder_count": reorder_count,
        "reorder_rate": (
            round(reorder_count / times_bought, 4) if times_bought else None
        ),
        "historical_reorder_rate": (
            round(historical_reorders / historical_times, 4)
            if historical_times
            else None
        ),
        "average_add_to_cart_order": average_add_to_cart,
        "first_purchase_order_number": min(order_numbers) if order_numbers else None,
        "last_purchase_order_number": max(order_numbers) if order_numbers else None,
        "last_purchase_order_id": last_purchase_order_id,
        "last_purchased_at": last_purchased_at,
        "days_since_last_purchase": days_since_last,
        "days_since_last_purchase_basis": basis,
        "purchases": purchases,
    }
