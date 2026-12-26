"""Pattern 2 - Disposable Workers: one process, one task, then exit.

The queue uses leases, so a crashed worker's task is reclaimed, and fencing,
so a stale worker cannot overwrite a newer attempt.
"""
from __future__ import annotations

import asyncio
import os
import socket
import sys
import uuid
from typing import Any, Awaitable, Callable, TypedDict

import asyncpg
from langgraph.graph import END, START, StateGraph

from common.sql import load_sql

Handler = Callable[[asyncpg.Record], Awaitable[dict[str, Any]]]
LEASE_S = int(os.getenv("LEASE_SECONDS", "60"))


class RunOneState(TypedDict, total=False):
    pool: asyncpg.Pool
    run_id: uuid.UUID
    handler: Handler
    timeout_s: float
    worker: str
    task: asyncpg.Record | None
    output: dict[str, Any] | None
    error: str | None


async def enqueue(conn, run_id: uuid.UUID, task_type: str, key: str,
                  data: dict[str, Any], depends_on: list[uuid.UUID] | None = None) -> uuid.UUID:
    """Idempotent: the same key always returns the same task."""
    dependencies = depends_on or []
    if dependencies:
        missing = await conn.fetchval(
            load_sql("p02_disposable_workers/queries/validate_dependencies.sql"),
            run_id, dependencies)
        if missing:
            raise ValueError("dependencies must reference existing tasks in the same run")
    return await conn.fetchval(
        load_sql("p02_disposable_workers/queries/enqueue_task.sql"),
        run_id, task_type, f"{run_id}:{key}", data, dependencies)


async def reap(pool: asyncpg.Pool, run_id: uuid.UUID) -> None:
    """Fail tasks that can never run again, and emit events for them."""
    async with pool.acquire() as conn, conn.transaction():
        dead = await conn.fetch(
            load_sql("p02_disposable_workers/queries/reap_tasks.sql"), run_id)
        for _ in dead:
            await conn.execute(
                load_sql("common/queries/insert_event.sql"), run_id, "task_failed")


async def claim(pool: asyncpg.Pool, run_id: uuid.UUID, worker: str) -> asyncpg.Record | None:
    """Select and mark in ONE statement, only when dependencies are done."""
    return await pool.fetchrow(
        load_sql("p02_disposable_workers/queries/claim_task.sql"),
        run_id, worker, LEASE_S)


async def _heartbeat(pool, task, worker: str) -> None:
    while True:
        await asyncio.sleep(LEASE_S / 3)
        await pool.execute(
            load_sql("p02_disposable_workers/queries/heartbeat_task.sql"),
            task["task_id"], worker, task["attempts"], LEASE_S)


async def _finish(pool, task, worker: str, output: dict | None, error: str | None) -> None:
    """Persist result and event atomically, only if we still own the lease."""
    if error is None:
        status = "done"
    else:
        status = "failed" if task["attempts"] >= task["max_attempts"] else "pending"
    async with pool.acquire() as conn, conn.transaction():
        updated = await conn.execute(
            load_sql("p02_disposable_workers/queries/finish_task.sql"),
            task["task_id"], worker, task["attempts"], status, output, error)
        if updated == "UPDATE 1":
            await conn.execute(
                load_sql("common/queries/insert_event.sql"),
                task["run_id"], f"task_{status}")


async def run_one(pool: asyncpg.Pool, run_id: uuid.UUID, handler: Handler,
                  timeout_s: float = 300.0) -> bool:
    """Run the claim/execute/persist lifecycle as a LangGraph workflow."""
    result = await run_one_graph.ainvoke({
        "pool": pool,
        "run_id": run_id,
        "handler": handler,
        "timeout_s": timeout_s,
    })
    return result.get("task") is not None


async def _claim_node(state: RunOneState) -> dict[str, Any]:
    worker = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
    task = await claim(state["pool"], state["run_id"], worker)
    return {"worker": worker, "task": task}


def _route_claim(state: RunOneState) -> str:
    return "execute" if state.get("task") is not None else END


async def _execute_node(state: RunOneState) -> dict[str, Any]:
    task = state["task"]
    worker = state["worker"]
    beat = asyncio.create_task(_heartbeat(state["pool"], task, worker))
    try:
        async with asyncio.timeout(state["timeout_s"]):
            output = await state["handler"](task)
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"[:2000]}
    finally:
        beat.cancel()
        try:
            await beat
        except asyncio.CancelledError:
            pass
    return {"output": output}


async def _persist_node(state: RunOneState) -> dict[str, Any]:
    await _finish(
        state["pool"], state["task"], state["worker"],
        state.get("output"), state.get("error"))
    return {}


def _build_run_one_graph():
    builder = StateGraph(RunOneState)
    builder.add_node("claim", _claim_node)
    builder.add_node("execute", _execute_node)
    builder.add_node("persist", _persist_node)
    builder.add_edge(START, "claim")
    builder.add_conditional_edges("claim", _route_claim, {
        "execute": "execute",
        END: END,
    })
    builder.add_edge("execute", "persist")
    builder.add_edge("persist", END)
    return builder.compile()


run_one_graph = _build_run_one_graph()


async def ready_count(pool: asyncpg.Pool, run_id: uuid.UUID) -> int:
    return await pool.fetchval(
        load_sql("p02_disposable_workers/queries/count_ready_tasks.sql"), run_id)


async def supervise(pool: asyncpg.Pool, run_id: uuid.UUID, max_workers: int = 4,
                    worker_module: str = "pipeline.worker",
                    worker_cwd: str | None = None) -> None:
    """Drain ready tasks, giving each a brand-new interpreter and context."""
    async def slot() -> None:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", worker_module, str(run_id), cwd=worker_cwd)
        try:
            code = await asyncio.wait_for(process.wait(), timeout=330)
        except TimeoutError:
            process.kill()
            await process.wait()
            return
        if code != 0:
            raise RuntimeError(f"worker exited with {code}")

    async with asyncio.TaskGroup() as group:
        for _ in range(min(max_workers, await ready_count(pool, run_id))):
            group.create_task(slot())
