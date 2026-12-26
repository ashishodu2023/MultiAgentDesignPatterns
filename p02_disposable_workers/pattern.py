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
    return await conn.fetchval(
        """INSERT INTO agent_tasks
               (run_id, task_type, idempotency_key, input_data, depends_on)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (idempotency_key)
           DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
           RETURNING task_id""",
        run_id, task_type, f"{run_id}:{key}", data, depends_on or [])


async def reap(pool: asyncpg.Pool, run_id: uuid.UUID) -> None:
    """Fail tasks that can never run again, and emit events for them."""
    async with pool.acquire() as conn, conn.transaction():
        dead = await conn.fetch(
            """UPDATE agent_tasks t SET status = 'failed', completed_at = now(),
                      last_error = coalesce(last_error, 'lease or dependency failed')
                WHERE run_id = $1 AND (
                  (status = 'running' AND lease_expires_at < now()
                   AND attempts >= max_attempts)
                  OR (status = 'pending' AND EXISTS (
                      SELECT 1 FROM agent_tasks d
                       WHERE d.task_id = ANY(t.depends_on) AND d.status = 'failed')))
            RETURNING task_id""", run_id)
        for _ in dead:
            await conn.execute(
                "INSERT INTO agent_events (run_id, event_type) VALUES ($1, 'task_failed')",
                run_id)


async def claim(pool: asyncpg.Pool, run_id: uuid.UUID, worker: str) -> asyncpg.Record | None:
    """Select and mark in ONE statement, only when dependencies are done."""
    return await pool.fetchrow(
        """UPDATE agent_tasks SET status = 'running', lease_owner = $2,
                  attempts = attempts + 1,
                  lease_expires_at = now() + make_interval(secs => $3)
            WHERE task_id = (
                SELECT t.task_id FROM agent_tasks t
                 WHERE t.run_id = $1 AND t.attempts < t.max_attempts
                   AND (t.status = 'pending'
                        OR (t.status = 'running' AND t.lease_expires_at < now()))
                   AND NOT EXISTS (SELECT 1 FROM agent_tasks d
                                    WHERE d.task_id = ANY(t.depends_on)
                                      AND d.status <> 'done')
                 ORDER BY t.created_at
                 FOR UPDATE SKIP LOCKED LIMIT 1)
        RETURNING *""", run_id, worker, LEASE_S)


async def _heartbeat(pool, task, worker: str) -> None:
    while True:
        await asyncio.sleep(LEASE_S / 3)
        await pool.execute(
            """UPDATE agent_tasks SET lease_expires_at = now() + make_interval(secs => $4)
                WHERE task_id = $1 AND lease_owner = $2 AND attempts = $3""",
            task["task_id"], worker, task["attempts"], LEASE_S)


async def _finish(pool, task, worker: str, output: dict | None, error: str | None) -> None:
    """Persist result and event atomically, only if we still own the lease."""
    if error is None:
        status = "done"
    else:
        status = "failed" if task["attempts"] >= task["max_attempts"] else "pending"
    async with pool.acquire() as conn, conn.transaction():
        updated = await conn.execute(
            """UPDATE agent_tasks SET status = $4, output_data = $5, last_error = $6,
                      lease_owner = NULL, lease_expires_at = NULL,
                      completed_at = CASE WHEN $4 IN ('done','failed') THEN now() END
                WHERE task_id = $1 AND lease_owner = $2 AND attempts = $3""",
            task["task_id"], worker, task["attempts"], status, output, error)
        if updated == "UPDATE 1":
            await conn.execute(
                "INSERT INTO agent_events (run_id, event_type) VALUES ($1, $2)",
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
        """SELECT count(*) FROM agent_tasks t
            WHERE t.run_id = $1 AND t.attempts < t.max_attempts
              AND (t.status = 'pending'
                   OR (t.status = 'running' AND t.lease_expires_at < now()))
              AND NOT EXISTS (SELECT 1 FROM agent_tasks d
                               WHERE d.task_id = ANY(t.depends_on)
                                 AND d.status <> 'done')""", run_id)


async def supervise(pool: asyncpg.Pool, run_id: uuid.UUID, max_workers: int = 4,
                    worker_module: str = "pipeline.worker") -> None:
    """Drain ready tasks, giving each a brand-new interpreter and context."""
    async def slot() -> None:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", worker_module, str(run_id))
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
