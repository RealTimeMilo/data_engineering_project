"""Small asyncpg wrapper used by the read-only service processes."""

from __future__ import annotations

from typing import Any, Sequence

import asyncpg

from .config import ServiceSettings


class Database:
    """A read-only PostgreSQL pool with a tiny fetch interface."""

    def __init__(self, settings: ServiceSettings) -> None:
        self.settings = settings
        self.pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        if self.pool is not None:
            return
        server_settings: dict[str, str] = {
            "application_name": self.settings.service_name,
            "statement_timeout": str(
                int(self.settings.command_timeout_seconds * 1000)
            ),
        }
        if self.settings.read_only:
            server_settings["default_transaction_read_only"] = "on"
        self.pool = await asyncpg.create_pool(
            dsn=self.settings.database_url,
            min_size=self.settings.pool_min_size,
            max_size=self.settings.pool_max_size,
            command_timeout=self.settings.command_timeout_seconds,
            server_settings=server_settings,
        )

    async def close(self) -> None:
        if self.pool is not None:
            await self.pool.close()
            self.pool = None

    def _pool(self) -> asyncpg.Pool:
        if self.pool is None:
            raise RuntimeError("Database pool has not been initialized")
        return self.pool

    async def fetch(self, query: str, *args: Any) -> list[asyncpg.Record]:
        return await self._pool().fetch(query, *args)

    async def fetchrow(self, query: str, *args: Any) -> asyncpg.Record | None:
        return await self._pool().fetchrow(query, *args)

    async def fetchval(self, query: str, *args: Any) -> Any:
        return await self._pool().fetchval(query, *args)

    async def fetchmany(
        self, query: str, args: Sequence[Any], *, limit: int | None = None
    ) -> list[asyncpg.Record]:
        async with self._pool().acquire() as connection:
            if limit is None:
                return await connection.fetch(query, *args)
            return await connection.fetch(query, *args, limit=limit)

    async def ping(self) -> bool:
        try:
            return await self.fetchval("SELECT 1") == 1
        except Exception:
            return False
