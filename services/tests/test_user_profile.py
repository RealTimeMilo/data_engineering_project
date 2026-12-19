"""Integration tests for the user-profile service."""

from __future__ import annotations

import pytest


async def test_health(profile_client):
    response = await profile_client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "user-profile-service"


async def test_historical_profile_exposes_tenure_and_frequency(profile_client):
    response = await profile_client.get("/users/1/profile")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["user_id"] == "1"
    assert body["source"] == "instacart"
    assert body["generated_at"] is not None
    assert body["first_order_at"] is None
    assert body["last_order_at"] is None
    assert body["tenure_days"] == 12.0
    assert body["tenure_basis"] == "observed_history"
    assert body["days_since_last_order"] is None
    assert body["recency_basis"] == "dataset_snapshot"

    assert body["order_frequency"] == {
        "total_orders": 3,
        "historical_orders": 3,
        "storefront_orders": 0,
        "orders_per_month": 7.61,
        "avg_days_between_orders": 6.0,
        "avg_basket_size": 2.0,
    }
    assert body["engagement"] == {
        "total_items": 6,
        "total_units": 6,
        "distinct_products": 3,
        "reorder_rate": 0.5,
        "historical_reorder_rate": 0.5,
        "favorite_department": "produce",
        "favorite_aisle": "fresh vegetables",
    }
    assert body["value"] == {
        "storefront_spend": 0.0,
        "avg_order_value": None,
    }
    assert body["lifecycle"] == {
        "segment": "ACTIVE",
        "label": "Active customer",
        "description": "Orders regularly and is recently engaged.",
        "recency_days": 0.0,
        "tenure_days": 12.0,
        "score": 0.3,
    }


async def test_live_profile_uses_storefront_recency(profile_client):
    response = await profile_client.get("/users/anon-live-1/profile")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["source"] == "storefront"
    assert body["first_order_at"] is not None
    assert body["last_order_at"] is not None
    assert body["tenure_days"] == pytest.approx(20.0, abs=0.1)
    assert body["tenure_basis"] == "live"
    assert body["days_since_last_order"] == pytest.approx(2.0, abs=0.1)
    assert body["recency_basis"] == "live"

    frequency = body["order_frequency"]
    assert frequency["total_orders"] == 2
    assert frequency["historical_orders"] == 0
    assert frequency["storefront_orders"] == 2
    assert frequency["orders_per_month"] == pytest.approx(3.04, abs=0.02)
    assert frequency["avg_days_between_orders"] == pytest.approx(18.0, abs=0.1)
    assert frequency["avg_basket_size"] == 2.0

    assert body["engagement"]["total_items"] == 3
    assert body["engagement"]["total_units"] == 4
    assert body["engagement"]["distinct_products"] == 3
    assert body["engagement"]["reorder_rate"] is None
    assert body["engagement"]["favorite_department"] == "produce"
    assert body["engagement"]["favorite_aisle"] == "fresh vegetables"

    assert body["value"] == {
        "storefront_spend": 52.5,
        "avg_order_value": 26.25,
    }
    assert body["lifecycle"]["segment"] == "NEW"
    assert body["lifecycle"]["recency_days"] == pytest.approx(2.0, abs=0.1)


async def test_hybrid_profile_combines_sources(profile_client):
    response = await profile_client.get("/users/7/profile")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["source"] == "hybrid"
    assert body["tenure_basis"] == "observed_history+live"
    assert body["tenure_days"] == pytest.approx(1.0, abs=0.1)
    assert body["days_since_last_order"] == pytest.approx(1.0, abs=0.1)
    assert body["order_frequency"]["total_orders"] == 2
    assert body["order_frequency"]["historical_orders"] == 1
    assert body["order_frequency"]["storefront_orders"] == 1
    assert body["engagement"]["total_items"] == 2
    assert body["engagement"]["total_units"] == 2
    assert body["engagement"]["distinct_products"] == 1
    assert body["engagement"]["reorder_rate"] == 0.0
    assert body["value"]["storefront_spend"] == 20.0
    assert body["lifecycle"]["segment"] == "NEW"


async def test_prospect_profile_has_no_orders(profile_client):
    response = await profile_client.get("/users/prospect-1/profile")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["source"] == "events"
    assert body["tenure_days"] is None
    assert body["tenure_basis"] == "none"
    assert body["days_since_last_order"] is None
    assert body["order_frequency"]["total_orders"] == 0
    assert body["order_frequency"]["orders_per_month"] is None
    assert body["engagement"]["total_items"] == 0
    assert body["lifecycle"]["segment"] == "PROSPECT"
    assert body["lifecycle"]["score"] == 0.0


async def test_segments_for_historical_user_are_explainable(profile_client):
    response = await profile_client.get("/users/1/segments")
    assert response.status_code == 200, response.text
    body = response.json()

    assert body["user_id"] == "1"
    assert body["generated_at"] is not None
    segments = {segment["dimension"]: segment for segment in body["segments"]}
    assert list(segments) == [
        "lifecycle",
        "frequency",
        "tenure",
        "value",
        "shopping_mission",
    ]

    assert segments["lifecycle"]["code"] == "ACTIVE"
    assert segments["lifecycle"]["score"] == 0.3

    assert segments["frequency"]["code"] == "OCCASIONAL"
    assert segments["frequency"]["label"] == "Occasional shopper"
    assert segments["frequency"]["score"] == 0.3

    assert segments["tenure"]["code"] == "NEW"
    assert segments["tenure"]["score"] == pytest.approx(0.4)

    assert segments["value"]["code"] == "HISTORICAL_ONLY"
    assert segments["value"]["score"] is None

    assert segments["shopping_mission"]["code"] == "WEEKEND_SHOPPER"
    assert segments["shopping_mission"]["score"] == 1.0


async def test_segments_for_low_order_historical_user(profile_client):
    response = await profile_client.get("/users/2/segments")
    assert response.status_code == 200
    segments = {s["dimension"]: s for s in response.json()["segments"]}

    assert segments["lifecycle"]["code"] == "NEW"
    assert segments["lifecycle"]["score"] == 0.25
    assert segments["frequency"]["code"] == "OCCASIONAL"
    assert segments["tenure"]["code"] == "NEW"
    assert segments["shopping_mission"]["code"] == "WEEKDAY_SHOPPER"


async def test_segments_for_prospect(profile_client):
    response = await profile_client.get("/users/prospect-1/segments")
    assert response.status_code == 200
    segments = {s["dimension"]: s for s in response.json()["segments"]}

    assert segments["lifecycle"]["code"] == "PROSPECT"
    assert segments["frequency"]["code"] == "NO_PURCHASE"
    assert segments["tenure"]["code"] == "UNKNOWN"
    assert segments["value"]["code"] == "HISTORICAL_ONLY"
    assert segments["shopping_mission"]["code"] == "UNKNOWN"


async def test_segments_for_live_user_value(profile_client):
    response = await profile_client.get("/users/anon-live-1/segments")
    assert response.status_code == 200
    segments = {s["dimension"]: s for s in response.json()["segments"]}

    assert segments["value"]["code"] == "LOW_VALUE"
    assert segments["value"]["score"] == 0.25
    assert segments["frequency"]["code"] == "OCCASIONAL"
    # The live fixture dates move with the clock, so only assert the dimension
    # is populated rather than a specific mission code.
    assert segments["shopping_mission"]["code"] in {
        "WEEKEND_SHOPPER",
        "WEEKDAY_SHOPPER",
        "LATE_NIGHT_SHOPPER",
    }


async def test_unknown_user_is_404(profile_client):
    profile = await profile_client.get("/users/nope/profile")
    assert profile.status_code == 404
    assert profile.json()["detail"] == "User not found"

    segments = await profile_client.get("/users/nope/segments")
    assert segments.status_code == 404


async def test_malformed_user_id_is_422(profile_client):
    response = await profile_client.get("/users/bad%20id/profile")
    assert response.status_code == 422
