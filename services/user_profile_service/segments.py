"""Deterministic, explainable customer segmentation rules."""

from __future__ import annotations

from typing import Any

from .schemas import LifecycleProfile, SegmentMembership


def _clamp(value: float) -> float:
    return round(max(0.0, min(1.0, value)), 4)


def lifecycle_profile(metrics: dict[str, Any]) -> LifecycleProfile:
    total_orders = int(metrics["total_orders"])
    tenure_days = metrics["tenure_days"]
    recency_days = metrics["lifecycle_recency_days"]
    recency = float(recency_days) if recency_days is not None else 0.0
    tenure = float(tenure_days) if tenure_days is not None else 0.0

    if total_orders == 0:
        return LifecycleProfile(
            segment="PROSPECT",
            label="Prospect",
            description="Has interacted with the storefront but has not placed an order yet.",
            recency_days=recency_days,
            tenure_days=tenure_days,
            score=0.0,
        )

    if recency > 90:
        return LifecycleProfile(
            segment="CHURNED",
            label="Churned",
            description="No storefront order in more than 90 days.",
            recency_days=recency_days,
            tenure_days=tenure_days,
            score=_clamp(1.0 - min(recency - 90, 180) / 180),
        )
    if recency > 30:
        return LifecycleProfile(
            segment="AT_RISK",
            label="At risk",
            description="Last storefront order was 31-90 days ago.",
            recency_days=recency_days,
            tenure_days=tenure_days,
            score=_clamp(1.0 - (recency - 30) / 60),
        )
    if total_orders <= 2 and tenure <= 30:
        return LifecycleProfile(
            segment="NEW",
            label="New customer",
            description="One or two orders within the first 30 days of tenure.",
            recency_days=recency_days,
            tenure_days=tenure_days,
            score=0.25,
        )
    if total_orders >= 10 or (
        total_orders >= 5 and tenure >= 90
    ):
        return LifecycleProfile(
            segment="LOYAL",
            label="Loyal customer",
            description="High order frequency and/or long tenure.",
            recency_days=recency_days,
            tenure_days=tenure_days,
            score=_clamp(min(1.0, total_orders / 20)),
        )
    return LifecycleProfile(
        segment="ACTIVE",
        label="Active customer",
        description="Orders regularly and is recently engaged.",
        recency_days=recency_days,
        tenure_days=tenure_days,
        score=_clamp(min(1.0, total_orders / 10)),
    )


def frequency_segment(metrics: dict[str, Any]) -> SegmentMembership:
    total_orders = int(metrics["total_orders"])
    if total_orders == 0:
        return SegmentMembership(
            dimension="frequency",
            code="NO_PURCHASE",
            label="No purchases",
            description="No completed orders on record.",
            score=0.0,
        )
    if total_orders < 4:
        code, label, score = "OCCASIONAL", "Occasional shopper", total_orders / 10
        description = "Fewer than four completed orders."
    elif total_orders < 10:
        code, label, score = "REGULAR", "Regular shopper", total_orders / 20
        description = "Four to nine completed orders."
    else:
        code, label, score = "FREQUENT", "Frequent shopper", 1.0
        description = "Ten or more completed orders."
    return SegmentMembership(
        dimension="frequency",
        code=code,
        label=label,
        description=description,
        score=_clamp(score),
    )


def tenure_segment(metrics: dict[str, Any]) -> SegmentMembership:
    tenure_days = metrics["tenure_days"]
    if tenure_days is None:
        return SegmentMembership(
            dimension="tenure",
            code="UNKNOWN",
            label="Unknown tenure",
            description="Not enough order history to measure tenure.",
            score=None,
        )
    tenure = float(tenure_days)
    if tenure < 30:
        code, label, score = "NEW", "New relationship", tenure / 30
        description = "Less than 30 days of observed history."
    elif tenure < 180:
        code, label, score = "ESTABLISHED", "Established relationship", tenure / 365
        description = "30-179 days of observed history."
    else:
        code, label, score = "VETERAN", "Veteran relationship", 1.0
        description = "At least 180 days of observed history."
    return SegmentMembership(
        dimension="tenure",
        code=code,
        label=label,
        description=description,
        score=_clamp(score),
    )


def value_segment(metrics: dict[str, Any]) -> SegmentMembership:
    storefront_orders = int(metrics["storefront_orders"])
    spend = float(metrics["storefront_spend"])
    avg_order_value = metrics["avg_order_value"]
    if storefront_orders == 0:
        return SegmentMembership(
            dimension="value",
            code="HISTORICAL_ONLY",
            label="Historical customer",
            description="Purchases are known from the historical dataset; no live spend yet.",
            score=None,
        )
    avg = float(avg_order_value or 0.0)
    if spend >= 300 or avg >= 75:
        code, label, score = "HIGH_VALUE", "High value", 1.0
        description = "High lifetime storefront spend or average order value."
    elif spend >= 100 or avg >= 35:
        code, label, score = "CORE", "Core customer", 0.65
        description = "Healthy storefront spend and basket value."
    else:
        code, label, score = "LOW_VALUE", "Low value", 0.25
        description = "Low storefront spend so far."
    return SegmentMembership(
        dimension="value",
        code=code,
        label=label,
        description=description,
        score=score,
    )


def mission_segment(metrics: dict[str, Any]) -> SegmentMembership:
    timed_orders = int(metrics["timed_orders"])
    if timed_orders == 0:
        return SegmentMembership(
            dimension="shopping_mission",
            code="UNKNOWN",
            label="Unknown mission",
            description="No timed orders available.",
            score=None,
        )
    weekend_share = int(metrics["weekend_orders"]) / timed_orders
    late_share = int(metrics["late_night_orders"]) / timed_orders
    if weekend_share >= 0.6 and weekend_share >= late_share:
        code, label, score = (
            "WEEKEND_SHOPPER",
            "Weekend shopper",
            weekend_share,
        )
        description = "Most orders are placed on Saturday or Sunday."
    elif late_share >= 0.5:
        code, label, score = (
            "LATE_NIGHT_SHOPPER",
            "Late-night shopper",
            late_share,
        )
        description = "Most orders are placed between 21:00 and 04:00."
    else:
        code, label, score = (
            "WEEKDAY_SHOPPER",
            "Weekday shopper",
            1.0 - max(weekend_share, late_share),
        )
        description = "Most orders are placed on weekday daytime hours."
    return SegmentMembership(
        dimension="shopping_mission",
        code=code,
        label=label,
        description=description,
        score=_clamp(score),
    )


def all_segments(metrics: dict[str, Any]) -> list[SegmentMembership]:
    lifecycle = lifecycle_profile(metrics)
    return [
        SegmentMembership(
            dimension="lifecycle",
            code=lifecycle.segment,
            label=lifecycle.label,
            description=lifecycle.description,
            score=lifecycle.score,
        ),
        frequency_segment(metrics),
        tenure_segment(metrics),
        value_segment(metrics),
        mission_segment(metrics),
    ]
