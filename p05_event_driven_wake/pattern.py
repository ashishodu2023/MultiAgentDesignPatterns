"""Pattern 5 - Event-Driven Wake: durable outbox, LISTEN hint, debounce."""
from __future__ import annotations

import asyncio
import uuid
from typing import Any, Awaitable, Callable, TypedDict

import asyncpg
from langgraph.graph import END, START, StateGraph

from common.sql import load_sql

Planner = Callable[[], Awaitable[bool]]  # returns True when the run is finished
Tick = Callable[[], Awaitable[None]]


class PlanCycleState(TypedDict, total=False):
    pool: asyncpg.Pool
    run_id: uuid.UUID
    planner: Planner
    on_tick: Tick | None
    last_event_id: int | None
    finished: bool


async def debounce(wake: asyncio.Event, quiet_s: float, max_wait_s: float) -> None:
    """Wait for a quiet period, but never longer than max_wait_s, so a steady
    stream of events cannot starve the planner."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max_wait_s
    while (left := deadline - loop.time()) > 0:
        wake.clear()
        try:
            await asyncio.wait_for(wake.wait(), min(quiet_s, left))
        except TimeoutError:
            return


async def plan_loop(pool: asyncpg.Pool, run_id: uuid.UUID, planner: Planner,
                    on_tick: Tick | None = None,
                    quiet_s: float = 2.0, max_wait_s: float = 10.0,
                    poll_s: float = 15.0) -> None:
    wake = asyncio.Event()

    def on_notify(_conn, _pid, _channel, payload) -> None:
        del _conn, _pid, _channel
        if payload == str(run_id):
            wake.set()

    async with pool.acquire() as listener:
        # Session lock: a single planner per run.
        if not await listener.fetchval(
                load_sql("p05_event_driven_wake/queries/acquire_planner_lock.sql"),
                str(run_id)):
            raise RuntimeError("another planner owns this run")
        await listener.add_listener("agent_events", on_notify)
        try:
            while True:
                state = await plan_cycle_graph.ainvoke({
                    "pool": pool,
                    "run_id": run_id,
                    "planner": planner,
                    "on_tick": on_tick,
                })
                if state.get("finished"):
                    return
                try:  # polling covers lost notifications and expired leases
                    await asyncio.wait_for(wake.wait(), poll_s)
                except TimeoutError:
                    continue
                await debounce(wake, quiet_s, max_wait_s)
        finally:
            await listener.remove_listener("agent_events", on_notify)
            await listener.execute(
                load_sql("p05_event_driven_wake/queries/release_planner_locks.sql"))


async def _read_events(state: PlanCycleState) -> dict[str, int | None]:
    last_event_id = await state["pool"].fetchval(
        load_sql("p05_event_driven_wake/queries/select_pending_event.sql"),
        state["run_id"])
    return {"last_event_id": last_event_id}


def _route_events(state: PlanCycleState) -> str:
    return "plan" if state.get("last_event_id") is not None else "tick"


async def _plan(state: PlanCycleState) -> dict[str, bool]:
    finished = await state["planner"]()  # must be idempotent
    return {"finished": finished}


async def _ack_events(state: PlanCycleState) -> dict[str, Any]:
    # A crash before this node leaves the durable events available for redelivery.
    await state["pool"].execute(
        load_sql("p05_event_driven_wake/queries/acknowledge_events.sql"),
        state["run_id"], state["last_event_id"])
    return {}


async def _tick(state: PlanCycleState) -> dict[str, Any]:
    if not state.get("finished") and state.get("on_tick"):
        await state["on_tick"]()
    return {}


def _build_plan_cycle_graph():
    builder = StateGraph(PlanCycleState)
    builder.add_node("read_events", _read_events)
    builder.add_node("plan", _plan)
    builder.add_node("ack_events", _ack_events)
    builder.add_node("tick", _tick)
    builder.add_edge(START, "read_events")
    builder.add_conditional_edges("read_events", _route_events, {
        "plan": "plan",
        "tick": "tick",
    })
    builder.add_edge("plan", "ack_events")
    builder.add_edge("ack_events", "tick")
    builder.add_edge("tick", END)
    return builder.compile()


plan_cycle_graph = _build_plan_cycle_graph()
