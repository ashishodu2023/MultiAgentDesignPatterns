"""python -m p04_external_state_store.demo   (needs DATABASE_URL)"""
import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.db import apply_schema, create_pool
from p04_external_state_store import pattern as store


async def main() -> None:
    pool = await create_pool()
    try:
        await apply_schema(pool)
        async with pool.acquire() as conn, conn.transaction():
            paper = await store.upsert(
                conn, "paper", store.entity_key("10.1000/XYZ"), {"title": "Example"}, "a1")
            same = await store.upsert(
                conn, "paper", store.entity_key(" 10.1000/xyz "), {"year": 2026}, "a2")
            claim = await store.upsert(
                conn, "claim", store.entity_key("X improves Y"), {"text": "X improves Y"}, "a1")
            await store.link(conn, paper, claim, "states")
        print("deduplicated:", paper == same)
        for row in await store.neighbors(pool, paper):
            print(row["relationship_type"], row["data"])
    finally:
        await pool.close()


asyncio.run(main())
