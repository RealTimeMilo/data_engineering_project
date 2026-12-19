"""Shared FastAPI factory: lifespan, request logging, health and metadata."""

from __future__ import annotations

import contextlib
import json
import logging
import time
import uuid
from typing import AsyncIterator

from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse

from .config import ServiceSettings
from .db import Database

ACCESS_LOGGER_NAME = "instacart_services.access"


def configure_logging(service_name: str, level: str = "INFO") -> logging.Logger:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    return logging.getLogger(service_name)


def build_service_app(
    *,
    service_name: str,
    title: str,
    description: str,
    version: str,
    database: Database,
    settings: ServiceSettings,
    routers: list[APIRouter] | None = None,
) -> FastAPI:
    """Create a service app with a DB lifespan, request IDs and health check."""
    logger = configure_logging(service_name, settings.log_level)
    access_logger = logging.getLogger(ACCESS_LOGGER_NAME)

    @contextlib.asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        await database.connect()
        application.state.db = database
        application.state.settings = settings
        logger.info(
            json.dumps(
                {
                    "event": "startup",
                    "service": service_name,
                    "database_read_only": settings.read_only,
                }
            )
        )
        try:
            yield
        finally:
            await database.close()
            logger.info(json.dumps({"event": "shutdown", "service": service_name}))

    app = FastAPI(
        title=title,
        description=description,
        version=version,
        lifespan=lifespan,
    )
    app.state.db = database
    app.state.settings = settings
    app.state.service_name = service_name

    @app.middleware("http")
    async def request_logging(request: Request, call_next):
        request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        started = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            duration_ms = round((time.perf_counter() - started) * 1000, 2)
            access_logger.exception(
                json.dumps(
                    {
                        "event": "http_request",
                        "request_id": request_id,
                        "service": service_name,
                        "method": request.method,
                        "path": request.url.path,
                        "status_code": 500,
                        "duration_ms": duration_ms,
                    }
                )
            )
            raise
        duration_ms = round((time.perf_counter() - started) * 1000, 2)
        response.headers["X-Request-ID"] = request_id
        access_logger.info(
            json.dumps(
                {
                    "event": "http_request",
                    "request_id": request_id,
                    "service": service_name,
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": response.status_code,
                    "duration_ms": duration_ms,
                }
            )
        )
        return response

    @app.get("/", include_in_schema=False)
    async def index() -> dict:
        return {
            "service": service_name,
            "version": version,
            "docs": "/docs",
            "openapi": "/openapi.json",
            "health": "/health",
        }

    @app.get("/health", tags=["system"])
    async def health() -> JSONResponse:
        healthy = await database.ping()
        body = {
            "status": "ok" if healthy else "degraded",
            "service": service_name,
            "checks": {"postgres": "ok" if healthy else "error"},
        }
        return JSONResponse(body, status_code=200 if healthy else 503)

    for router in routers or []:
        app.include_router(router)

    return app
