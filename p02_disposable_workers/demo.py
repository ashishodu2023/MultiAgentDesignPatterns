"""python -m p02_disposable_workers.demo   (needs DATABASE_URL)

With a RUN_ID argument the same module acts as one disposable worker.
"""
import asyncio
import os
import sys
import uuid

from common.db import apply_schema, create_pool
from p02_disposable_workers import pattern as queue


async def worker(run_id: uuid.UUID) -> None:
    pool = await create_pool()

    async def handle(task) -> dict:
        return {"paper": task["input_data"]["paper"], "pid": os.getpid()}

    try:
        await queue.run_one(pool, run_id, handle)
    finally:
        await pool.close()


async def main() -> None:
    run_id = uuid.uuid4()
    pool = await create_pool()
    try:
        await apply_schema(pool)
        async with pool.acquire() as conn:
            for paper in ("A", "B", "C"):
                await queue.enqueue(conn, run_id, "extract", paper, {"paper": paper})
        await queue.supervise(pool, run_id, worker_module="p02_disposable_workers.demo")
        for row in await pool.fetch(
                "SELECT status, output_data FROM agent_tasks WHERE run_id = $1", run_id):
            print(row["status"], row["output_data"])
    finally:
        await pool.close()


asyncio.run(worker(uuid.UUID(sys.argv[1])) if len(sys.argv) > 1 else main())
