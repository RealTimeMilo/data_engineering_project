"""Pytest fixtures for the standalone Instacart read-model services.

Creates a dedicated PostgreSQL database, optionally applies a schema provided
through ``TEST_SERVICES_SCHEMA``, and inserts a small deterministic dataset.
"""

from __future__ import annotations

import os
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote_plus

import asyncpg
import httpx
import pytest_asyncio

SERVICES_ROOT = Path(__file__).resolve().parent.parent
PROJECT_ROOT = SERVICES_ROOT.parent
sys.path.insert(0, str(SERVICES_ROOT))

TEST_DB = os.getenv("TEST_SERVICES_DB", "instacart_services_test")
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_USER = os.getenv("POSTGRES_USER", "instacart")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "instacart")


def _dsn(database: str) -> str:
    user = quote_plus(PG_USER)
    password = quote_plus(PG_PASSWORD)
    return f"postgresql://{user}:{password}@{PG_HOST}:{PG_PORT}/{database}"


# Configure service settings before importing the FastAPI modules.
os.environ.pop("DATABASE_URL", None)
os.environ["POSTGRES_HOST"] = PG_HOST
os.environ["POSTGRES_PORT"] = str(PG_PORT)
os.environ["POSTGRES_USER"] = PG_USER
os.environ["POSTGRES_PASSWORD"] = PG_PASSWORD
os.environ["POSTGRES_DB"] = TEST_DB
os.environ["SERVICE_DB_READ_ONLY"] = "true"

from order_history_service.main import app as order_app  # noqa: E402
from product_catalog_service.main import app as product_catalog_app  # noqa: E402
from rfm_service.main import app as rfm_app  # noqa: E402
from tenure_service.main import app as tenure_app  # noqa: E402

_state = {"prepared": False}


async def _prepare_database() -> None:
    admin = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database="postgres",
    )
    try:
        exists = await admin.fetchval(
            "SELECT 1 FROM pg_database WHERE datname = $1", TEST_DB
        )
        if not exists:
            await admin.execute(f'CREATE DATABASE "{TEST_DB}"')
    finally:
        await admin.close()

    conn = await asyncpg.connect(_dsn(TEST_DB))
    try:
        schema_path = os.getenv("TEST_SERVICES_SCHEMA", "")
        if schema_path:
            await conn.execute("DROP SCHEMA IF EXISTS public CASCADE")
            await conn.execute("CREATE SCHEMA public")
            await conn.execute(Path(schema_path).read_text(encoding="utf-8"))
        else:
            exists = await conn.fetchval(
                "SELECT to_regclass('public.orders') IS NOT NULL"
            )
            if not exists:
                raise RuntimeError(
                    "Test database has no Instacart schema; set TEST_SERVICES_SCHEMA "
                    "to a schema.sql path or apply the schema before running tests."
                )
        await _seed_fixture(conn)
    finally:
        await conn.close()


async def _seed_fixture(conn: asyncpg.Connection) -> None:
    now = datetime.now(timezone.utc)
    live_a = now - timedelta(days=20)
    live_b = now - timedelta(days=2)
    live_c = now - timedelta(days=1)

    await conn.executemany(
        "INSERT INTO departments (department_id, department) VALUES ($1, $2)",
        [(1, "produce"), (2, "dairy eggs")],
    )
    await conn.executemany(
        "INSERT INTO aisles (aisle_id, aisle) VALUES ($1, $2)",
        [(1, "fresh vegetables"), (2, "milk")],
    )
    await conn.executemany(
        """
        INSERT INTO products (product_id, product_name, aisle_id, department_id)
        VALUES ($1, $2, $3, $4)
        """,
        [
            (1, "Organic Broccoli Crowns", 1, 1),
            (2, "Fresh Spinach Bag", 1, 1),
            (3, "Roma Tomatoes", 2, 2),
            (4, "Whole Milk 1 Gallon", 2, 2),
        ],
    )

    await conn.executemany(
        """
        INSERT INTO orders
            (order_id, user_id, eval_set, order_number, order_dow,
             order_hour_of_day, days_since_prior_order)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        """,
        [
            (101, 1, "prior", 1, 6, 10, None),
            (102, 1, "prior", 2, 0, 11, 7.0),
            (103, 1, "prior", 3, 6, 22, 5.0),
            (201, 2, "prior", 1, 3, 14, None),
            (202, 2, "train", 2, 4, 15, 4.0),
            (701, 7, "prior", 1, 2, 9, None),
        ],
    )
    await conn.executemany(
        """
        INSERT INTO order_products__prior
            (order_id, product_id, add_to_cart_order, reordered)
        VALUES ($1, $2, $3, $4)
        """,
        [
            (101, 1, 1, 0),
            (101, 2, 2, 0),
            (102, 1, 1, 1),
            (102, 3, 2, 0),
            (103, 1, 2, 1),
            (103, 2, 1, 1),
            (201, 4, 1, 0),
            (701, 1, 1, 0),
        ],
    )
    await conn.executemany(
        """
        INSERT INTO order_products__train
            (order_id, product_id, add_to_cart_order, reordered)
        VALUES ($1, $2, $3, $4)
        """,
        [(202, 4, 1, 1)],
    )

    live_order_a = uuid.UUID("00000000-0000-0000-0000-000000000001")
    live_order_b = uuid.UUID("00000000-0000-0000-0000-000000000002")
    live_order_c = uuid.UUID("00000000-0000-0000-0000-000000000003")
    await conn.executemany(
        """
        INSERT INTO storefront_orders
            (order_id, user_id, session_id, subtotal, delivery_fee, total,
             created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        """,
        [
            (live_order_a, "anon-live-1", "session-a", 12.50, 0.00, 12.50, live_a),
            (live_order_b, "anon-live-1", "session-b", 40.00, 0.00, 40.00, live_b),
            (live_order_c, "7", "session-c", 20.00, 0.00, 20.00, live_c),
        ],
    )
    await conn.executemany(
        """
        INSERT INTO storefront_order_items
            (order_id, product_id, quantity, unit_price)
        VALUES ($1, $2, $3, $4)
        """,
        [
            (live_order_a, 1, 2, 6.25),
            (live_order_b, 2, 1, 20.00),
            (live_order_b, 3, 1, 20.00),
            (live_order_c, 1, 1, 20.00),
        ],
    )
    await conn.execute(
        """
        INSERT INTO interaction_events
            (user_id, session_id, event_type, search_term)
        VALUES ('prospect-1', 'session-prospect', 'search', 'milk')
        """
    )
    await conn.execute("REFRESH MATERIALIZED VIEW product_analytics")
    await conn.execute("REFRESH MATERIALIZED VIEW product_relations")


@pytest_asyncio.fixture
async def prepared_database():
    if not _state["prepared"]:
        await _prepare_database()
        _state["prepared"] = True
    return _dsn(TEST_DB)


async def _client_for(application):
    async with application.router.lifespan_context(application):
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            yield client


@pytest_asyncio.fixture
async def order_client(prepared_database):
    async for client in _client_for(order_app):
        yield client


@pytest_asyncio.fixture
async def rfm_client(prepared_database):
    async for client in _client_for(rfm_app):
        yield client


@pytest_asyncio.fixture
async def tenure_client(prepared_database):
    async for client in _client_for(tenure_app):
        yield client
