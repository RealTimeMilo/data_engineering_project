"""Integration tests for the order-history service."""

from __future__ import annotations

import uuid

import pytest

HISTORICAL_ORDER = "103"
LIVE_ORDER = str(uuid.UUID("00000000-0000-0000-0000-000000000002"))


async def test_health(order_client):
    response = await order_client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "order-history-service"
    assert body["checks"] == {"postgres": "ok"}
    assert response.headers["X-Request-ID"]


async def test_historical_order_history_is_sorted_and_paginated(order_client):
    response = await order_client.get("/users/1/orders")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["user_id"] == "1"
    assert body["pagination"] == {
        "limit": 20,
        "offset": 0,
        "total": 3,
        "has_more": False,
    }
    assert [order["order_id"] for order in body["orders"]] == ["103", "102", "101"]
    first = body["orders"][0]
    assert first["source"] == "instacart"
    assert first["order_number"] == 3
    assert first["ordered_at"] is None
    assert first["item_count"] == 2
    assert first["unit_count"] == 2
    assert first["reordered_item_count"] == 2
    assert first["subtotal"] is None

    page = await order_client.get("/users/1/orders?limit=1&offset=1")
    assert page.status_code == 200
    page_body = page.json()
    assert page_body["pagination"]["has_more"] is True
    assert [order["order_id"] for order in page_body["orders"]] == ["102"]


async def test_historical_train_orders_are_included(order_client):
    response = await order_client.get("/users/2/orders")
    assert response.status_code == 200
    body = response.json()
    assert body["pagination"]["total"] == 2
    assert [order["order_id"] for order in body["orders"]] == ["202", "201"]
    assert all(order["source"] == "instacart" for order in body["orders"])


async def test_storefront_order_history_uses_quantities_and_totals(order_client):
    response = await order_client.get("/users/anon-live-1/orders?source=storefront")
    assert response.status_code == 200
    body = response.json()
    assert body["pagination"]["total"] == 2
    newest, oldest = body["orders"]
    assert newest["order_id"] == str(
        uuid.UUID("00000000-0000-0000-0000-000000000002")
    )
    assert newest["source"] == "storefront"
    assert newest["item_count"] == 2
    assert newest["unit_count"] == 2
    assert newest["subtotal"] == 40.0
    assert newest["delivery_fee"] == 0.0
    assert newest["total"] == 40.0
    assert newest["ordered_at"] is not None
    assert oldest["unit_count"] == 2

    no_history = await order_client.get(
        "/users/anon-live-1/orders?source=instacart"
    )
    assert no_history.status_code == 200
    assert no_history.json()["pagination"]["total"] == 0
    assert no_history.json()["orders"] == []


async def test_hybrid_user_merges_both_sources(order_client):
    response = await order_client.get("/users/7/orders")
    assert response.status_code == 200
    body = response.json()
    assert body["pagination"]["total"] == 2
    sources = [order["source"] for order in body["orders"]]
    assert sources == ["storefront", "instacart"]
    assert body["orders"][0]["order_id"] == str(
        uuid.UUID("00000000-0000-0000-0000-000000000003")
    )
    assert body["orders"][1]["order_id"] == "701"


async def test_events_only_user_has_empty_order_history(order_client):
    response = await order_client.get("/users/prospect-1/orders")
    assert response.status_code == 200
    assert response.json()["orders"] == []
    assert response.json()["pagination"]["total"] == 0


async def test_unknown_user_is_404(order_client):
    response = await order_client.get("/users/does-not-exist/orders")
    assert response.status_code == 404
    assert response.json()["detail"] == "User not found"

    invalid = await order_client.get("/users/bad%20id/orders")
    assert invalid.status_code == 422


async def test_historical_basket_details(order_client):
    response = await order_client.get(f"/baskets/{HISTORICAL_ORDER}")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["order_id"] == HISTORICAL_ORDER
    assert body["source"] == "instacart"
    assert body["user_id"] == "1"
    assert body["order_number"] == 3
    assert body["item_count"] == 2
    assert body["unit_count"] == 2
    assert body["subtotal"] is None
    assert body["items"] == [
        {
            "product_id": 2,
            "product_name": "Fresh Spinach Bag",
            "aisle": "fresh vegetables",
            "department": "produce",
            "quantity": 1,
            "unit_price": None,
            "line_total": None,
            "add_to_cart_order": 1,
            "reordered": True,
        },
        {
            "product_id": 1,
            "product_name": "Organic Broccoli Crowns",
            "aisle": "fresh vegetables",
            "department": "produce",
            "quantity": 1,
            "unit_price": None,
            "line_total": None,
            "add_to_cart_order": 2,
            "reordered": True,
        },
    ]


async def test_storefront_basket_details(order_client):
    response = await order_client.get(f"/baskets/{LIVE_ORDER}")
    assert response.status_code == 200
    body = response.json()
    assert body["source"] == "storefront"
    assert body["user_id"] == "anon-live-1"
    assert body["session_id"] == "session-b"
    assert body["item_count"] == 2
    assert body["unit_count"] == 2
    assert body["subtotal"] == 40.0
    assert body["total"] == 40.0
    assert [item["product_id"] for item in body["items"]] == [2, 3]
    assert body["items"][0]["quantity"] == 1
    assert body["items"][0]["unit_price"] == 20.0
    assert body["items"][0]["line_total"] == 20.0


@pytest.mark.parametrize("order_id", ["999999", "00000000-0000-0000-0000-000000009999"])
async def test_missing_basket_is_404(order_client, order_id):
    response = await order_client.get(f"/baskets/{order_id}")
    assert response.status_code == 404


async def test_malformed_basket_id_is_422(order_client):
    response = await order_client.get("/baskets/not-a-basket")
    assert response.status_code == 422


async def test_product_history_matches_model_features(order_client):
    response = await order_client.get("/users/1/products/1/history")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["user_id"] == "1"
    assert body["product"] == {
        "product_id": 1,
        "product_name": "Organic Broccoli Crowns",
        "aisle_id": 1,
        "aisle": "fresh vegetables",
        "department_id": 1,
        "department": "produce",
        "total_orders": 4,
        "reorder_rate": 0.5,
    }
    assert body["times_bought"] == 3
    assert body["historical_times_bought"] == 3
    assert body["storefront_times_bought"] == 0
    assert body["total_quantity"] == 3
    assert body["historical_reorder_count"] == 2
    assert body["storefront_repeat_purchases"] == 0
    assert body["reorder_count"] == 2
    assert body["reorder_rate"] == pytest.approx(0.6667)
    assert body["historical_reorder_rate"] == pytest.approx(0.6667)
    assert body["average_add_to_cart_order"] == pytest.approx(1.33)
    assert body["first_purchase_order_number"] == 1
    assert body["last_purchase_order_number"] == 3
    assert body["last_purchase_order_id"] == "103"
    assert body["last_purchased_at"] is None
    assert body["days_since_last_purchase"] == 0
    assert body["days_since_last_purchase_basis"] == "order_sequence"
    assert [event["order_number"] for event in body["purchases"]] == [3, 2, 1]
    assert [event["days_since_first_order"] for event in body["purchases"]] == [
        12.0,
        7.0,
        0.0,
    ]


async def test_product_history_recency_for_older_purchase(order_client):
    response = await order_client.get("/users/1/products/3/history")
    assert response.status_code == 200
    body = response.json()
    assert body["times_bought"] == 1
    assert body["days_since_last_purchase"] == 5
    assert body["days_since_last_purchase_basis"] == "order_sequence"


async def test_product_history_includes_train_split(order_client):
    response = await order_client.get("/users/2/products/4/history")
    assert response.status_code == 200
    body = response.json()
    assert body["historical_times_bought"] == 2
    assert body["historical_reorder_count"] == 1
    assert body["historical_reorder_rate"] == 0.5
    assert body["days_since_last_purchase"] == 0


async def test_product_history_uses_live_recency(order_client):
    response = await order_client.get("/users/anon-live-1/products/1/history")
    assert response.status_code == 200
    body = response.json()
    assert body["times_bought"] == 1
    assert body["historical_times_bought"] == 0
    assert body["storefront_times_bought"] == 1
    assert body["total_quantity"] == 2
    assert body["days_since_last_purchase"] == pytest.approx(20.0, abs=0.1)
    assert body["days_since_last_purchase_basis"] == "storefront"
    assert body["last_purchased_at"] is not None
    assert body["purchases"][0]["source"] == "storefront"
    assert body["purchases"][0]["quantity"] == 2


async def test_product_history_merges_historical_and_live(order_client):
    response = await order_client.get("/users/7/products/1/history")
    assert response.status_code == 200
    body = response.json()
    assert body["historical_times_bought"] == 1
    assert body["storefront_times_bought"] == 1
    assert body["times_bought"] == 2
    assert body["total_quantity"] == 2
    assert body["days_since_last_purchase"] == pytest.approx(1.0, abs=0.1)
    assert body["days_since_last_purchase_basis"] == "storefront"


async def test_product_history_404s(order_client):
    no_purchase = await order_client.get("/users/1/products/4/history")
    assert no_purchase.status_code == 404
    assert "No purchase history" in no_purchase.json()["detail"]

    no_product = await order_client.get("/users/1/products/999/history")
    assert no_product.status_code == 404
    assert no_product.json()["detail"] == "Product not found"

    no_user = await order_client.get("/users/nope/products/1/history")
    assert no_user.status_code == 404
    assert no_user.json()["detail"] == "User not found"
