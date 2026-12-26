"""python -m p07_episodic_memory.demo   (needs DATABASE_URL)"""
import asyncio

from common.db import apply_schema, create_pool
from p07_episodic_memory import pattern as memory


async def main() -> None:
    pool = await create_pool()
    try:
        await apply_schema(pool)
        for _ in range(2):  # the repeat is counted, not duplicated
            await memory.record(pool, "fetch_docs", "page number pagination", "failure",
                                "API rejected the parameter", "use the cursor field")
        for lesson in await memory.recall(pool, "fetch_docs"):
            print(lesson)
    finally:
        await pool.close()


asyncio.run(main())
