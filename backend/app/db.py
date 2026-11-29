"""Database clients: PostgreSQL (asyncpg), ClickHouse, Redis."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Optional

import asyncpg
import clickhouse_connect
import redis.asyncio as aioredis

from .config import get_settings

settings = get_settings()

_pg_pool: Optional[asyncpg.Pool] = None
_redis: Optional[aioredis.Redis] = None
_clickhouse = None


async def get_pg_pool() -> asyncpg.Pool:
    global _pg_pool
    if _pg_pool is None:
        _pg_pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=2, max_size=10)
    return _pg_pool


async def close_pg_pool() -> None:
    global _pg_pool
    if _pg_pool is not None:
        await _pg_pool.close()
        _pg_pool = None


@asynccontextmanager
async def tenant_conn(tenant_id: str) -> AsyncIterator[asyncpg.Connection]:
    """Connection scoped to one tenant.

    Sets app.current_tenant inside a transaction so PostgreSQL row-level
    security policies only expose that tenant's rows.
    """
    pool = await get_pg_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT set_config('app.current_tenant', $1, true)", str(tenant_id)
            )
            yield conn


def get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis


def get_clickhouse():
    global _clickhouse
    if _clickhouse is None:
        _clickhouse = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_db,
        )
    return _clickhouse


async def clickhouse_query(sql: str, parameters: Optional[dict[str, Any]] = None):
    """Run a ClickHouse query without blocking the event loop."""
    client = get_clickhouse()
    return await asyncio.to_thread(client.query, sql, parameters=parameters or {})
