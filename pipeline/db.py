from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg
from asyncpg import Pool


_pool: Pool | None = None


async def init_pool(dsn: str | None = None, **kwargs) -> Pool:
    """
    Create (or return the existing) connection pool.

    Args:
        dsn:    Full PostgreSQL DSN, e.g.
                  "postgresql://user:pass@localhost:5432/mydb"
                Defaults to the DATABASE_URL environment variable.
        kwargs: Extra arguments forwarded to asyncpg.create_pool()
                (min_size, max_size, command_timeout, …)
    """
    global _pool
    if _pool is not None:
        return _pool

    dsn = dsn or os.environ["DATABASE_URL"]
    _pool = await asyncpg.create_pool(
        dsn,
        min_size=kwargs.pop("min_size", 2),
        max_size=kwargs.pop("max_size", 10),
        command_timeout=kwargs.pop("command_timeout", 60),
        **kwargs,
    )
    return _pool


async def close_pool() -> None:
    """Gracefully close all connections in the pool."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def get_pool() -> Pool:
    """Return the active pool; raises if init_pool() was never called."""
    if _pool is None:
        raise RuntimeError("Database pool is not initialised. Call init_pool() first.")
    return _pool


@asynccontextmanager
async def acquire() -> AsyncIterator[asyncpg.Connection]:
    """Context manager that checks out one connection from the pool."""
    async with get_pool().acquire() as conn:
        yield conn
