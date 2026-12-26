"""All seven patterns together: python -m pipeline.pipeline "objective" """
from __future__ import annotations

import asyncio
import sys
import uuid
from typing import Any, TypedDict

from common.db import apply_schema, create_pool
from common.llm import LLMClient
from langgraph.graph import END, START, StateGraph
from p01_fan_out.pattern import STRATEGIES
from p02_disposable_workers import pattern as queue
from p05_event_driven_wake.pattern import plan_loop
from p06_difficulty_aware_switching.pattern import Signals, select_strategy, smoothed_success


class PipelineState(TypedDict, total=False):
    pool: Any
    objective: str
    run_id: uuid.UUID
    strategy: str
    results: list[dict[str, Any]]


async def _prepare_run(state: PipelineState) -> dict[str, str]:
    pool = state["pool"]
    run_id = state["run_id"]
    await apply_schema(pool)
    row = await pool.fetchrow(
        """SELECT count(*) FILTER (WHERE status = 'done')   AS ok,
                  count(*) FILTER (WHERE status = 'failed') AS bad
             FROM agent_tasks WHERE task_type = 'explore'""")
    async with LLMClient() as llm:
        strategy = await select_strategy(llm, Signals(
            horizon=0.6, evidence_confidence=0.2, context_utilization=0.1,
            historical_success=smoothed_success(row["ok"], row["bad"])))

    # Fan-Out: the durable queue preserves each branch across restarts.
    chosen = STRATEGIES if strategy == "breadth_first" else STRATEGIES[:1]
    async with pool.acquire() as conn, conn.transaction():
        if not await conn.fetchval(
                "SELECT 1 FROM agent_tasks WHERE run_id = $1", run_id):
            for name in chosen:
                await queue.enqueue(conn, run_id, "explore", f"explore:{name}",
                                    {"task": state["objective"], "strategy": name})
        await conn.execute(
            "INSERT INTO agent_events (run_id, event_type) VALUES ($1, 'run_started')",
            run_id)
    return {"strategy": strategy}


async def _execute_run(state: PipelineState) -> dict[str, Any]:
    pool, run_id = state["pool"], state["run_id"]

    async def planner() -> bool:
        await queue.reap(pool, run_id)
        async with pool.acquire() as conn, conn.transaction():
            done = await conn.fetch(
                """SELECT task_id, output_data FROM agent_tasks
                    WHERE run_id = $1 AND task_type = 'explore'
                      AND status = 'done'""", run_id)
            for task in done:  # idempotency key makes replays harmless
                await queue.enqueue(
                    conn, run_id, "verify", f"verify:{task['task_id']}",
                    {"claim": task["output_data"]["claim"],
                     "evidence": task["output_data"]["evidence"]},
                    depends_on=[task["task_id"]])
            return not await conn.fetchval(
                """SELECT 1 FROM agent_tasks WHERE run_id = $1
                      AND status IN ('pending','running') LIMIT 1""", run_id)

    finished = asyncio.Event()

    async def dispatch() -> None:
        while not finished.is_set():
            await queue.supervise(pool, run_id)
            try:
                await asyncio.wait_for(finished.wait(), 0.5)
            except TimeoutError:
                pass

    async def plan() -> None:
        await plan_loop(pool, run_id, planner, quiet_s=0.5, max_wait_s=5,
                        on_tick=lambda: queue.reap(pool, run_id))
        finished.set()

    async with asyncio.timeout(900):
        async with asyncio.TaskGroup() as group:
            group.create_task(dispatch())
            group.create_task(plan())
    return {}


async def _collect_results(state: PipelineState) -> dict[str, list[dict[str, Any]]]:
    rows = await state["pool"].fetch(
        """SELECT task_type, status, input_data, output_data, last_error
             FROM agent_tasks WHERE run_id = $1 ORDER BY created_at""",
        state["run_id"])
    print(f"strategy={state['strategy']}")
    return {"results": [dict(row) for row in rows]}


def _build_pipeline_graph():
    builder = StateGraph(PipelineState)
    builder.add_node("prepare", _prepare_run)
    builder.add_node("execute", _execute_run)
    builder.add_node("collect", _collect_results)
    builder.add_edge(START, "prepare")
    builder.add_edge("prepare", "execute")
    builder.add_edge("execute", "collect")
    builder.add_edge("collect", END)
    return builder.compile()


pipeline_graph = _build_pipeline_graph()


async def run(objective: str, run_id: uuid.UUID | None = None) -> list[dict]:
    """Run or resume the LangGraph workflow using a durable run_id."""
    run_id = run_id or uuid.uuid4()
    print(f"run_id={run_id}", flush=True)
    pool = await create_pool()
    try:
        result = await pipeline_graph.ainvoke({
            "pool": pool,
            "objective": objective,
            "run_id": run_id,
        })
        return result["results"]
    finally:
        await pool.close()


if __name__ == "__main__":
    goal = sys.argv[1] if len(sys.argv) > 1 else "Reduce nightly ETL latency"
    resume = uuid.UUID(sys.argv[2]) if len(sys.argv) > 2 else None
    for result in asyncio.run(run(goal, resume)):
        if result["task_type"] == "verify":
            print(result["status"], result["input_data"]["claim"], result["output_data"])
