"""Small read-only catalog for internal ML inference endpoints.

The catalog is a checked-in JSON file so it is easy to review in the same pull
request as the service it describes. The page and the JSON API are intentionally
dependency-light: FastAPI plus a single static HTML file.

Design notes:
  * The JSON file is the source of truth for humans and code review.
  * The API never mutates it. Regeneration belongs to a separate job.
  * ``/health`` validates required fields so a malformed edit fails loudly.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse

SERVICE_NAME = "endpoint-catalog"
SERVICE_VERSION = "1.0.0"

CATALOG_PATH = Path(
    os.getenv("CATALOG_PATH", str(Path(__file__).with_name("catalog.json")))
).expanduser()
INDEX_PATH = Path(__file__).with_name("templates") / "index.html"

REQUIRED_FIELDS = (
    "id",
    "name",
    "type",
    "visibility",
    "status",
    "url",
    "protocol",
    "owner",
    "model",
    "feature_view",
)

app = FastAPI(
    title="ML Inference Catalog",
    version=SERVICE_VERSION,
    description=(
        "A small internal inventory of ML inference endpoints: owner, model, "
        "version, contract, SLO, and health surfaces."
    ),
)


def _load_catalog() -> dict[str, Any]:
    try:
        catalog = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise HTTPException(
            status_code=500, detail=f"Catalog not found: {CATALOG_PATH}"
        ) from exc
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=500, detail=f"Catalog is not valid JSON: {exc}"
        ) from exc

    if not isinstance(catalog, dict) or not isinstance(
        catalog.get("endpoints"), list
    ):
        raise HTTPException(
            status_code=500, detail="Catalog must contain an 'endpoints' list"
        )
    return catalog


def _validate(catalog: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()

    for index, endpoint in enumerate(catalog.get("endpoints", [])):
        if not isinstance(endpoint, dict):
            problems.append(f"endpoints[{index}] is not an object")
            continue

        endpoint_id = endpoint.get("id") or f"endpoints[{index}]"
        for field in REQUIRED_FIELDS:
            if not endpoint.get(field):
                problems.append(f"{endpoint_id}: missing '{field}'")

        if endpoint_id in seen:
            problems.append(f"{endpoint_id}: duplicate id")
        seen.add(str(endpoint_id))

        if not isinstance(endpoint.get("versions", []), list):
            problems.append(f"{endpoint_id}: 'versions' must be a list")
        if not isinstance(endpoint.get("docs", []), list):
            problems.append(f"{endpoint_id}: 'docs' must be a list")
        if not isinstance(endpoint.get("links", {}), dict):
            problems.append(f"{endpoint_id}: 'links' must be an object")

    return problems


def _matches(endpoint: dict[str, Any], query: str) -> bool:
    values: list[str] = []
    for key in (
        "id",
        "name",
        "type",
        "visibility",
        "status",
        "url",
        "protocol",
        "owner",
        "oncall",
        "model",
        "framework",
        "feature_view",
        "auth",
        "notes",
    ):
        value = endpoint.get(key)
        if value is not None:
            values.append(str(value))
    for key in ("versions", "docs", "consumers", "depends_on"):
        values.extend(str(value) for value in endpoint.get(key, []) or [])
    return query in " ".join(values).casefold()


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(INDEX_PATH)


@app.get("/health", tags=["system"])
def health() -> JSONResponse:
    try:
        catalog = _load_catalog()
    except HTTPException as exc:
        return JSONResponse(
            status_code=503,
            content={
                "status": "degraded",
                "service": SERVICE_NAME,
                "detail": exc.detail,
            },
        )

    problems = _validate(catalog)
    endpoints = catalog.get("endpoints", [])
    return JSONResponse(
        status_code=200 if not problems else 503,
        content={
            "status": "ok" if not problems else "degraded",
            "service": SERVICE_NAME,
            "endpoints": len(endpoints),
            "generated_at": catalog.get("generated_at"),
            "environment": catalog.get("environment"),
            "problems": problems,
        },
    )


@app.get("/api/endpoints", tags=["catalog"])
def list_endpoints(
    q: str | None = Query(None, description="Case-insensitive text search"),
    endpoint_type: str | None = Query(None, alias="type"),
    status: str | None = Query(None),
    visibility: str | None = Query(None),
    owner: str | None = Query(None),
    model: str | None = Query(None),
) -> dict[str, Any]:
    catalog = _load_catalog()
    endpoints = catalog.get("endpoints", [])
    query = (q or "").strip().casefold()

    filtered = []
    for endpoint in endpoints:
        if endpoint_type and str(endpoint.get("type", "")).casefold() != endpoint_type.casefold():
            continue
        if status and str(endpoint.get("status", "")).casefold() != status.casefold():
            continue
        if visibility and str(endpoint.get("visibility", "")).casefold() != visibility.casefold():
            continue
        if owner and str(endpoint.get("owner", "")).casefold() != owner.casefold():
            continue
        if model and str(endpoint.get("model", "")).casefold() != model.casefold():
            continue
        if query and not _matches(endpoint, query):
            continue
        filtered.append(endpoint)

    return {
        "schema_version": catalog.get("schema_version"),
        "catalog_version": catalog.get("catalog_version"),
        "generated_at": catalog.get("generated_at"),
        "environment": catalog.get("environment"),
        "region": catalog.get("region"),
        "count": len(filtered),
        "endpoints": filtered,
    }


@app.get("/api/endpoints/{endpoint_id}", tags=["catalog"])
def get_endpoint(endpoint_id: str) -> dict[str, Any]:
    catalog = _load_catalog()
    for endpoint in catalog.get("endpoints", []):
        if endpoint.get("id") == endpoint_id:
            return endpoint
    raise HTTPException(status_code=404, detail=f"Unknown endpoint: {endpoint_id}")
