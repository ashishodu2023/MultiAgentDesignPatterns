"""Pattern 8 - a supervisor delegates isolated tasks to specialist tools."""
from __future__ import annotations

import asyncio
import operator
from dataclasses import dataclass
from typing import Annotated, Awaitable, Callable, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

SpecialistFn = Callable[[str], Awaitable[str]]


@dataclass(frozen=True)
class Specialist:
    name: str
    invoke: SpecialistFn


@dataclass(frozen=True)
class Assignment:
    specialist: str
    task: str


@dataclass(frozen=True)
class Finding:
    specialist: str
    task: str
    result: str


@dataclass(frozen=True)
class Supervision:
    findings: tuple[Finding, ...]
    answer: str


class SupervisorState(TypedDict, total=False):
    task: str
    specialists: dict[str, Specialist]
    assignments: tuple[Assignment, ...]
    slots: asyncio.Semaphore
    assignment: Assignment
    specialist: Specialist
    outcomes: Annotated[list[Finding], operator.add]
    answer: str


def _dispatch(state: SupervisorState) -> list[Send]:
    if not state["assignments"]:
        raise ValueError("the supervisor needs at least one assignment")
    sends = []
    for assignment in state["assignments"]:
        specialist = state["specialists"].get(assignment.specialist)
        if specialist is None:
            raise ValueError(f"unknown specialist: {assignment.specialist}")
        if not assignment.task.strip():
            raise ValueError(f"task for {assignment.specialist} must not be empty")
        sends.append(Send("specialist", {
            "assignment": assignment,
            "specialist": specialist,
            "slots": state["slots"],
        }))
    return sends


async def _run_specialist(state: SupervisorState) -> dict[str, list[Finding]]:
    assignment = state["assignment"]
    specialist = state["specialist"]
    async with state["slots"]:
        result = await specialist.invoke(assignment.task)
    return {"outcomes": [Finding(specialist.name, assignment.task, result)]}


def _synthesize(state: SupervisorState) -> dict[str, str]:
    findings = sorted(state.get("outcomes", []), key=lambda item: item.specialist)
    answer = "\n".join(
        f"{finding.specialist}: {finding.result}" for finding in findings)
    return {"answer": answer}


def _build_graph():
    builder = StateGraph(SupervisorState)
    builder.add_node("specialist", _run_specialist)
    builder.add_node("synthesize", _synthesize)
    builder.add_conditional_edges(START, _dispatch)
    builder.add_edge("specialist", "synthesize")
    builder.add_edge("synthesize", END)
    return builder.compile()


supervisor_graph = _build_graph()


async def ask_supervisor(
    task: str,
    specialists: tuple[Specialist, ...],
    assignments: tuple[Assignment, ...] | None = None,
    max_parallel: int = 4,
) -> Supervision:
    """Delegate narrow task inputs to isolated specialists, then synthesize."""
    if not task.strip():
        raise ValueError("task must not be empty")
    if max_parallel < 1:
        raise ValueError("max_parallel must be at least one")
    specialist_map = {specialist.name: specialist for specialist in specialists}
    if len(specialist_map) != len(specialists):
        raise ValueError("specialist names must be unique")
    if not specialist_map:
        raise ValueError("at least one specialist is required")
    work = assignments or tuple(
        Assignment(specialist.name, task) for specialist in specialists)
    result = await supervisor_graph.ainvoke({
        "task": task,
        "specialists": specialist_map,
        "assignments": work,
        "slots": asyncio.Semaphore(max_parallel),
        "outcomes": [],
    })
    findings = tuple(sorted(result["outcomes"], key=lambda item: item.specialist))
    return Supervision(findings, result["answer"])
