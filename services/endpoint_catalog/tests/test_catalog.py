"""Tests for the read-only ML inference endpoint catalog.

These tests do not touch PostgreSQL; the catalog is a checked-in JSON file.
They are collected by ``make services-test`` and by ``make catalog-test``.
"""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import urlparse

import httpx
import pytest

SERVICES_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SERVICES_ROOT))

from endpoint_catalog.main import (  # noqa: E402
    REQUIRED_FIELDS,
    _load_catalog,
    _validate,
    app,
)


@pytest.fixture
async def client():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://catalog.test"
    ) as http_client:
        yield http_client


def test_catalog_has_required_fields_and_unique_ids() -> None:
    catalog = _load_catalog()
    endpoints = catalog["endpoints"]

    assert endpoints, "catalog should list at least one endpoint"
    assert _validate(catalog) == []

    ids = [endpoint["id"] for endpoint in endpoints]
    assert len(ids) == len(set(ids))

    for endpoint in endpoints:
        for field in REQUIRED_FIELDS:
            assert endpoint.get(field), f"{endpoint['id']} is missing {field}"


def test_catalog_dependencies_resolve() -> None:
    catalog = _load_catalog()
    ids = {endpoint["id"] for endpoint in catalog["endpoints"]}

    for endpoint in catalog["endpoints"]:
        for dependency in endpoint.get("depends_on", []):
            assert dependency in ids, (
                f"{endpoint['id']} depends on unknown endpoint {dependency}"
            )


def test_catalog_urls_are_absolute() -> None:
    catalog = _load_catalog()
    for endpoint in catalog["endpoints"]:
        parsed = urlparse(endpoint["url"])
        assert parsed.scheme, f"{endpoint['id']} url has no scheme"
        for link in endpoint.get("links", {}).values():
            assert urlparse(link).scheme in {"http", "https"}


async def test_health_reports_a_valid_catalog(client: httpx.AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200

    payload = response.json()
    assert payload["status"] == "ok"
    assert payload["service"] == "endpoint-catalog"
    assert payload["endpoints"] == len(_load_catalog()["endpoints"])
    assert payload["problems"] == []


async def test_index_serves_the_page(client: httpx.AsyncClient) -> None:
    response = await client.get("/")
    assert response.status_code == 200
    assert "text/html" in response.headers["content-type"]
    assert "ML Inference Catalog" in response.text


async def test_list_endpoints_returns_metadata(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/endpoints")
    assert response.status_code == 200

    payload = response.json()
    assert payload["count"] == len(payload["endpoints"])
    assert payload["environment"] == "dev"
    assert payload["region"] == "us-east-2"
    assert payload["generated_at"]


async def test_filters_by_type_status_and_visibility(
    client: httpx.AsyncClient,
) -> None:
    rest = (await client.get("/api/endpoints", params={"type": "REST"})).json()
    assert rest["count"] == 1
    assert rest["endpoints"][0]["id"] == "instacart-reorder-rest"

    edge = (await client.get("/api/endpoints", params={"visibility": "edge"})).json()
    assert edge["count"] == 1
    assert edge["endpoints"][0]["visibility"] == "edge"

    canary = (await client.get("/api/endpoints", params={"status": "canary"})).json()
    assert canary["count"] == 1
    assert canary["endpoints"][0]["id"] == "instacart-reorder-worker-candidate"


async def test_search_matches_versions_and_consumers(
    client: httpx.AsyncClient,
) -> None:
    by_version = (await client.get("/api/endpoints", params={"q": "manual__"})).json()
    version_ids = {endpoint["id"] for endpoint in by_version["endpoints"]}
    assert version_ids == {
        "instacart-reorder-rest",
        "instacart-reorder-worker-candidate",
    }

    by_consumer = (await client.get("/api/endpoints", params={"q": "storefront"})).json()
    assert by_consumer["count"] >= 1
    assert any(
        endpoint["id"] == "instacart-reorder-rest"
        for endpoint in by_consumer["endpoints"]
    )


async def test_get_single_endpoint_and_404(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/endpoints/instacart-reorder-grpc")
    assert response.status_code == 200
    assert response.json()["type"] == "gRPC"

    missing = await client.get("/api/endpoints/does-not-exist")
    assert missing.status_code == 404


def test_validation_flags_missing_fields_and_duplicates() -> None:
    catalog = {
        "endpoints": [
            {"id": "one", "name": "One"},
            {"id": "one", "name": "Duplicate"},
        ]
    }
    problems = _validate(catalog)
    assert any("missing 'type'" in problem for problem in problems)
    assert any("duplicate id" in problem for problem in problems)
