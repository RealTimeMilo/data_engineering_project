"""Derived customer metrics from historical orders and live storefront activity."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from shared.db import Database
from shared.validation import days_between

ALL_ORDER_PRODUCTS = """
    SELECT order_id, product_id, reordered
    FROM order_products__prior
    UNION ALL
    SELECT order_id, product_id, reordered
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
                OR EXISTS (SELECT 1 FROM storefront_orders WHERE user_id = $2)
                OR EXISTS (SELECT 1 FROM interaction_events WHERE user_id = $2)
            """,
            historical_user_id,
            user_id,
        )
    )


async def load_metrics(
    db: Database, *, user_id: str, historical_user_id: int | None
) -> dict[str, Any] | None:
    if not await user_exists(db, user_id, historical_user_id):
        return None

    historical = await db.fetchrow(
        """
        SELECT
            COUNT(*)::int AS order_count,
            COALESCE(SUM(days_since_prior_order), 0)::double precision
                AS span_days,
            AVG(days_since_prior_order)::double precision
                AS avg_days_between_orders,
            COUNT(*) FILTER (WHERE order_dow IN (0, 6))::int
                AS weekend_orders,
            COUNT(*) FILTER (
                WHERE order_hour_of_day >= 21 OR order_hour_of_day < 4
            )::int AS late_night_orders
        FROM orders
        WHERE $1::bigint IS NOT NULL AND user_id = $1::bigint
        """,
        historical_user_id,
    )
    historical_items = await db.fetchrow(
        f"""
        WITH all_op AS ({ALL_ORDER_PRODUCTS})
        SELECT
            COUNT(*)::int AS line_count,
            COUNT(DISTINCT op.product_id)::int AS distinct_products,
            COUNT(DISTINCT op.order_id)::int AS order_count,
            AVG(op.reordered)::double precision AS reorder_rate,
            COUNT(*) FILTER (WHERE op.reordered = 1)::int AS reorder_count
        FROM all_op op
        JOIN orders o ON o.order_id = op.order_id
        WHERE $1::bigint IS NOT NULL AND o.user_id = $1::bigint
        """,
        historical_user_id,
    )
    storefront = await db.fetchrow(
        """
        SELECT
            COUNT(*)::int AS order_count,
            COALESCE(SUM(total), 0)::double precision AS total_spend,
            COALESCE(SUM(subtotal), 0)::double precision AS subtotal_spend,
            AVG(total)::double precision AS avg_order_value,
            MIN(created_at) AS first_order_at,
            MAX(created_at) AS last_order_at,
            COUNT(*) FILTER (
                WHERE EXTRACT(DOW FROM created_at) IN (0, 6)
            )::int AS weekend_orders,
            COUNT(*) FILTER (
                WHERE EXTRACT(HOUR FROM created_at) >= 21
                   OR EXTRACT(HOUR FROM created_at) < 4
            )::int AS late_night_orders
        FROM storefront_orders
        WHERE user_id = $1
        """,
        user_id,
    )
    storefront_items = await db.fetchrow(
        """
        SELECT
            COUNT(*)::int AS line_count,
            COALESCE(SUM(oi.quantity), 0)::int AS unit_count,
            COUNT(DISTINCT oi.product_id)::int AS distinct_products
        FROM storefront_order_items oi
        JOIN storefront_orders so ON so.order_id = oi.order_id
        WHERE so.user_id = $1
        """,
        user_id,
    )
    combined = await db.fetchrow(
        f"""
        WITH purchases AS (
            SELECT op.product_id
            FROM orders o
            JOIN ({ALL_ORDER_PRODUCTS}) op ON op.order_id = o.order_id
            WHERE $1::bigint IS NOT NULL AND o.user_id = $1::bigint
            UNION ALL
            SELECT oi.product_id
            FROM storefront_orders so
            JOIN storefront_order_items oi ON oi.order_id = so.order_id
            WHERE so.user_id = $2
        )
        SELECT
            COUNT(DISTINCT product_id)::int AS distinct_products,
            (
                SELECT d.department
                FROM purchases p
                JOIN products prod ON prod.product_id = p.product_id
                JOIN departments d ON d.department_id = prod.department_id
                GROUP BY d.department
                ORDER BY COUNT(*) DESC, d.department ASC
                LIMIT 1
            ) AS favorite_department,
            (
                SELECT a.aisle
                FROM purchases p
                JOIN products prod ON prod.product_id = p.product_id
                JOIN aisles a ON a.aisle_id = prod.aisle_id
                GROUP BY a.aisle
                ORDER BY COUNT(*) DESC, a.aisle ASC
                LIMIT 1
            ) AS favorite_aisle
        FROM purchases
        """,
        historical_user_id,
        user_id,
    )

    historical_orders = int(historical["order_count"] or 0)
    storefront_orders = int(storefront["order_count"] or 0)
    total_orders = historical_orders + storefront_orders

    historical_lines = int(historical_items["line_count"] or 0)
    storefront_lines = int(storefront_items["line_count"] or 0)
    storefront_units = int(storefront_items["unit_count"] or 0)
    total_items = historical_lines + storefront_lines
    total_units = historical_lines + storefront_units

    historical_span_days = float(historical["span_days"] or 0.0)
    live_first = storefront["first_order_at"]
    live_last = storefront["last_order_at"]
    live_span_days = days_between(live_last, live_first) or 0.0
    now = datetime.now(timezone.utc)
    live_tenure_days = days_between(now, live_first)

    if storefront_orders and historical_orders:
        tenure_days = round(historical_span_days + (live_tenure_days or 0.0), 2)
        tenure_basis = "observed_history+live"
    elif storefront_orders:
        tenure_days = live_tenure_days
        tenure_basis = "live"
    elif historical_orders:
        tenure_days = round(historical_span_days, 2)
        tenure_basis = "observed_history"
    else:
        tenure_days = None
        tenure_basis = "none"

    days_since_last_order = (
        days_between(now, live_last) if storefront_orders else None
    )
    lifecycle_recency_days = (
        days_since_last_order if storefront_orders else (0.0 if total_orders else None)
    )

    historical_avg_gap = historical["avg_days_between_orders"]
    live_avg_gap = (
        round(live_span_days / (storefront_orders - 1), 2)
        if storefront_orders > 1
        else None
    )
    gap_weights: list[tuple[float, int]] = []
    if historical_avg_gap is not None and historical_orders > 1:
        gap_weights.append(
            (float(historical_avg_gap), historical_orders - 1)
        )
    if live_avg_gap is not None and storefront_orders > 1:
        gap_weights.append((float(live_avg_gap), storefront_orders - 1))
    if gap_weights:
        weighted_total = sum(value * weight for value, weight in gap_weights)
        total_weight = sum(weight for _, weight in gap_weights)
        avg_days_between_orders = round(weighted_total / total_weight, 2)
    else:
        avg_days_between_orders = None

    if total_orders and tenure_days is not None:
        orders_per_month = round(
            total_orders / (max(float(tenure_days), 1.0) / 30.44), 2
        )
    else:
        orders_per_month = None

    avg_basket_size = (
        round(total_units / total_orders, 2) if total_orders else None
    )
    reorder_rate = (
        round(float(historical_items["reorder_rate"]), 4)
        if historical_items["reorder_rate"] is not None
        else None
    )

    weekend_orders = int(historical["weekend_orders"] or 0) + int(
        storefront["weekend_orders"] or 0
    )
    late_night_orders = int(historical["late_night_orders"] or 0) + int(
        storefront["late_night_orders"] or 0
    )
    timed_orders = total_orders

    if historical_orders and storefront_orders:
        source = "hybrid"
    elif historical_orders:
        source = "instacart"
    elif storefront_orders:
        source = "storefront"
    else:
        source = "events"

    return {
        "source": source,
        "historical_orders": historical_orders,
        "storefront_orders": storefront_orders,
        "total_orders": total_orders,
        "historical_lines": historical_lines,
        "storefront_lines": storefront_lines,
        "total_items": total_items,
        "total_units": total_units,
        "distinct_products": int(combined["distinct_products"] or 0),
        "historical_reorder_rate": reorder_rate,
        "reorder_rate": reorder_rate,
        "favorite_department": combined["favorite_department"],
        "favorite_aisle": combined["favorite_aisle"],
        "storefront_spend": round(float(storefront["total_spend"] or 0.0), 2),
        "storefront_subtotal": round(float(storefront["subtotal_spend"] or 0.0), 2),
        "avg_order_value": (
            round(float(storefront["avg_order_value"]), 2)
            if storefront["avg_order_value"] is not None
            else None
        ),
        "first_order_at": live_first,
        "last_order_at": live_last,
        "tenure_days": tenure_days,
        "tenure_basis": tenure_basis,
        "days_since_last_order": days_since_last_order,
        "lifecycle_recency_days": lifecycle_recency_days,
        "orders_per_month": orders_per_month,
        "avg_days_between_orders": avg_days_between_orders,
        "avg_basket_size": avg_basket_size,
        "weekend_orders": weekend_orders,
        "late_night_orders": late_night_orders,
        "timed_orders": timed_orders,
        "generated_at": now,
    }
