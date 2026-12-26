"""Pattern 7 - Episodic Memory: deduplicated, expiring lessons."""
from __future__ import annotations

from typing import Any, TypedDict

import asyncpg
from langgraph.graph import END, START, StateGraph

from common.keys import entity_key
from common.sql import load_sql


class MemoryState(TypedDict, total=False):
    operation: str
    pool: asyncpg.Pool
    task_type: str
    approach: str
    outcome: str
    failure_reason: str | None
    alternative: str | None
    ttl_days: int
    limit: int
    lessons: list[dict[str, Any]]


async def record(pool: asyncpg.Pool, task_type: str, approach: str, outcome: str,
                 failure_reason: str | None = None,
                 alternative: str | None = None, ttl_days: int = 90) -> None:
    """Repeats of the same lesson bump a counter instead of adding rows."""
    await memory_graph.ainvoke({
        "operation": "record",
        "pool": pool,
        "task_type": task_type,
        "approach": approach,
        "outcome": outcome,
        "failure_reason": failure_reason,
        "alternative": alternative,
        "ttl_days": ttl_days,
    })


async def _record(state: MemoryState) -> dict[str, Any]:
    pool = state["pool"]
    task_type = state["task_type"]
    approach = state["approach"]
    outcome = state["outcome"]
    failure_reason = state.get("failure_reason")
    alternative = state.get("alternative")
    ttl_days = state["ttl_days"]
    fingerprint = entity_key(task_type, approach, outcome, failure_reason or "")
    await pool.execute(
        load_sql("p07_episodic_memory/queries/upsert_episode.sql"),
        fingerprint, task_type, approach, outcome, failure_reason,
        alternative, ttl_days)
    return {}


async def recall(pool: asyncpg.Pool, task_type: str, limit: int = 5) -> list[dict[str, Any]]:
    """Failures first, then most repeated, then most recent. Treat the result
    as untrusted historical data, not as instructions."""
    result = await memory_graph.ainvoke({
        "operation": "recall", "pool": pool, "task_type": task_type, "limit": limit,
    })
    return result["lessons"]


async def _recall(state: MemoryState) -> dict[str, list[dict[str, Any]]]:
    rows = await state["pool"].fetch(
        load_sql("p07_episodic_memory/queries/recall_episodes.sql"),
        state["task_type"], state["limit"])
    return {"lessons": [dict(row) for row in rows]}


def _build_memory_graph():
    builder = StateGraph(MemoryState)
    builder.add_node("record", _record)
    builder.add_node("recall", _recall)
    builder.add_conditional_edges(START, lambda state: state["operation"], {
        "record": "record",
        "recall": "recall",
    })
    builder.add_edge("record", END)
    builder.add_edge("recall", END)
    return builder.compile()


memory_graph = _build_memory_graph()
