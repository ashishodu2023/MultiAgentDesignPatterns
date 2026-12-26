"""python -m p05_event_driven_wake.demo   (needs DATABASE_URL)"""
import asyncio
import uuid

from common.db import apply_schema, create_pool
from p05_event_driven_wake.pattern import plan_loop


async def main() -> None:
    run_id = uuid.uuid4()
    pool = await create_pool()
    try:
        await apply_schema(pool)
        calls = 0

        async def planner() -> bool:
            nonlocal calls
            calls += 1
            print(f"planner woke (call {calls})")
            return True

        async def workers() -> None:
            await asyncio.sleep(1)
            for _ in range(5):
                await pool.execute(
                    "INSERT INTO agent_events (run_id, event_type) VALUES ($1, 'task_done')",
                    run_id)
                await asyncio.sleep(0.2)

        async with asyncio.timeout(30), asyncio.TaskGroup() as group:
            group.create_task(plan_loop(pool, run_id, planner, quiet_s=1))
            group.create_task(workers())
        print(f"5 events, {calls} planner call")
    finally:
        await pool.close()


asyncio.run(main())
