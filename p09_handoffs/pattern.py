"""Pattern 9 - agents hand control to one another and reply to the user."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable, Mapping, TypedDict

from langgraph.graph import END, START, StateGraph


@dataclass(frozen=True)
class Turn:
    agent: str
    message: str


@dataclass(frozen=True)
class AgentReply:
    message: str
    handoff_to: str | None = None
    handoff_summary: str | None = None


Agent = Callable[[str, tuple[Turn, ...], str | None], Awaitable[AgentReply]]


@dataclass(frozen=True)
class SwarmResult:
    answer: str
    turns: tuple[Turn, ...]
    handoffs: int


class HandoffState(TypedDict, total=False):
    request: str
    agents: Mapping[str, Agent]
    start_agent: str
    current_agent: str
    history: list[Turn]
    handoff_context: str | None
    handoff_count: int
    max_handoffs: int
    route_to: str
    answer: str


def _agent_node(name: str):
    async def run(state: HandoffState) -> dict[str, object]:
        reply = await state["agents"][name](
            state["request"], tuple(state.get("history", ())),
            state.get("handoff_context"))
        if not reply.message.strip():
            raise ValueError(f"{name} returned an empty user-facing message")
        history = [*state.get("history", []), Turn(name, reply.message)]
        if reply.handoff_to is None:
            return {"history": history, "answer": reply.message, "route_to": "done"}
        if reply.handoff_to not in state["agents"]:
            raise ValueError(f"{name} handed off to unknown agent {reply.handoff_to}")
        if state["handoff_count"] >= state["max_handoffs"]:
            raise RuntimeError("maximum handoff count exceeded")
        return {
            "history": history,
            "current_agent": reply.handoff_to,
            "handoff_context": reply.handoff_summary or reply.message,
            "handoff_count": state["handoff_count"] + 1,
            "route_to": reply.handoff_to,
        }
    return run


def _build_graph(agents: Mapping[str, Agent]):
    names = tuple(agents)
    builder = StateGraph(HandoffState)
    for name in names:
        builder.add_node(name, _agent_node(name))
    builder.add_conditional_edges(
        START, lambda state: state["start_agent"],
        {name: name for name in names})
    destinations = {name: name for name in names}
    destinations["done"] = END
    for name in names:
        builder.add_conditional_edges(
            name, lambda state: state["route_to"], destinations)
    return builder.compile()


async def run_swarm(
    request: str,
    agents: Mapping[str, Agent],
    start_agent: str | None = None,
    max_handoffs: int = 5,
) -> SwarmResult:
    """Run a sequential handoff chain; every agent turn is user-visible."""
    if not request.strip():
        raise ValueError("request must not be empty")
    if not agents:
        raise ValueError("at least one agent is required")
    if max_handoffs < 0:
        raise ValueError("max_handoffs must not be negative")
    first = start_agent or next(iter(agents))
    if first not in agents:
        raise ValueError(f"unknown starting agent: {first}")
    result = await _build_graph(agents).ainvoke({
        "request": request,
        "agents": agents,
        "start_agent": first,
        "current_agent": first,
        "history": [],
        "handoff_context": None,
        "handoff_count": 0,
        "max_handoffs": max_handoffs,
    })
    return SwarmResult(
        answer=result["answer"],
        turns=tuple(result["history"]),
        handoffs=result["handoff_count"],
    )
