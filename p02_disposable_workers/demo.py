"""Demonstrate disposable workers locally, or use --postgres for the DB queue."""
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):
    sys.path.insert(0, str(REPO_ROOT))

from common.db import apply_schema, create_pool
from common.sql import load_sql
from p02_disposable_workers import pattern as queue


async def worker(run_id: uuid.UUID) -> None:
    pool = await create_pool()

    async def handle(task) -> dict:
        return {"paper": task["input_data"]["paper"], "pid": os.getpid()}

    try:
        await queue.run_one(pool, run_id, handle)
    finally:
        await pool.close()


async def postgres_demo() -> None:
    run_id = uuid.uuid4()
    pool = await create_pool()
    try:
        await apply_schema(pool)
        async with pool.acquire() as conn:
            for paper in ("A", "B", "C"):
                await queue.enqueue(conn, run_id, "extract", paper, {"paper": paper})
        await queue.supervise(
            pool,
            run_id,
            worker_module="p02_disposable_workers.demo",
            worker_cwd=str(REPO_ROOT),
        )
        for row in await pool.fetch(
                load_sql("p02_disposable_workers/queries/select_run_tasks.sql"), run_id):
            print(row["status"], row["output_data"])
    finally:
        await pool.close()


async def local_demo() -> None:
    """Run one short-lived process per task without a database."""
    print("Local demo only: workers are separate processes; no Postgres queue.")

    async def run_worker(paper: str) -> dict[str, int | str]:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            str(Path(__file__).resolve()),
            "--local-worker",
            paper,
            cwd=str(REPO_ROOT),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode != 0:
            raise RuntimeError(
                f"worker for {paper} exited with {process.returncode}: "
                f"{stderr.decode(errors='replace')}")
        return json.loads(stdout)

    results = await asyncio.gather(*(run_worker(paper) for paper in ("A", "B", "C")))
    for result in results:
        print(f"processed {result['paper']} in process {result['pid']}")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--local-worker":
        if len(sys.argv) != 3:
            raise SystemExit("usage: demo.py --local-worker PAPER")
        print(json.dumps({"paper": sys.argv[2], "pid": os.getpid()}))
    elif len(sys.argv) > 1 and sys.argv[1] == "--postgres":
        asyncio.run(postgres_demo())
    elif len(sys.argv) > 1:
        asyncio.run(worker(uuid.UUID(sys.argv[1])))
    else:
        asyncio.run(local_demo())
