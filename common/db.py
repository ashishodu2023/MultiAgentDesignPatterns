"""Connection pool with production limits and schema bootstrap."""
from __future__ import annotations

import json
import os
from pathlib import Path

import asyncpg


async def _init(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", schema="pg_catalog",
                              encoder=json.dumps, decoder=json.loads)


async def create_pool(dsn: str | None = None) -> asyncpg.Pool:
    # Use ?sslmode=verify-full in DATABASE_URL outside local testing.
    return await asyncpg.create_pool(
        dsn or os.environ["DATABASE_URL"],
        min_size=1,
        max_size=int(os.getenv("DB_POOL_MAX", "5")),
        command_timeout=30,
        init=_init,
        server_settings={
            "application_name": "agentpatterns",
            "statement_timeout": "30000",
            "lock_timeout": "5000",
            "idle_in_transaction_session_timeout": "60000",
        },
    )


async def apply_schema(pool: asyncpg.Pool) -> None:
    """Idempotent bootstrap. Use a migration tool once the schema evolves."""
    sql = (Path(__file__).with_name("schema.sql")).read_text()
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(727001)")
        await conn.execute(sql)
