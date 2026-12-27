"""Connection pool with production limits and schema bootstrap."""
from __future__ import annotations

import json
import os

import asyncpg

from common.sql import load_sql, quote_identifier, render_sql


def _database_schema() -> str:
    schema = os.getenv("DATABASE_SCHEMA", "public")
    if not schema:
        raise ValueError("DATABASE_SCHEMA must not be empty")
    return schema


async def _init(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", schema="pg_catalog",
                              encoder=json.dumps, decoder=json.loads)


async def create_pool(dsn: str | None = None) -> asyncpg.Pool:
    # Use ?sslmode=verify-full in DATABASE_URL outside local testing.
    database_url = dsn or os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("Set DATABASE_URL to your PostgreSQL connection string")
    return await asyncpg.create_pool(
        database_url,
        min_size=1,
        max_size=int(os.getenv("DB_POOL_MAX", "5")),
        command_timeout=30,
        init=_init,
        server_settings={
            "application_name": "agentpatterns",
            "search_path": quote_identifier(_database_schema()),
            "statement_timeout": "30000",
            "lock_timeout": "5000",
            "idle_in_transaction_session_timeout": "60000",
        },
    )


async def apply_schema(pool: asyncpg.Pool) -> None:
    """Idempotent bootstrap. Use a migration tool once the schema evolves."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(load_sql("common/queries/bootstrap_lock.sql"))
        await conn.execute(render_sql(
            "common/queries/create_schema.sql", schema=_database_schema()))
        await conn.execute(load_sql("common/schema.sql"))
