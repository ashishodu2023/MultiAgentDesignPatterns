"""Pattern 11 - supervisors delegate through a hierarchy of teams."""
from __future__ import annotations

import asyncio
import operator
from dataclasses import dataclass
from typing import Annotated, Awaitable, Callable, Mapping, Sequence, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

SpecialistFn = Callable[[str], Awaitable[str]]
Planner = Callable[[str], Sequence["Assignment"]]


@dataclass(frozen=True)
class Assignment:
    member: str
    task: str


@dataclass(frozen=True)
class Specialist:
    name: str
    invoke: SpecialistFn


@dataclass(frozen=True)
class Team:
    name: str
    members: Mapping[str, "Team | Specialist"]
    plan: Planner


@dataclass(frozen=True)
class Finding:
    path: tuple[str, ...]
    result: str


@dataclass(frozen=True)
class TeamReport:
    summary: str
    findings: tuple[Finding, ...]


class TeamState(TypedDict, total=False):
    team: Team
    task: str
    path: tuple[str, ...]
    depth: int
    max_depth: int
    slots: asyncio.Semaphore
    assignment: Assignment
    member: Team | Specialist
    findings: Annotated[list[Finding], operator.add]
    summary: str


def _dispatch(state: TeamState) -> list[Send]:
    team = state["team"]
    assignments = tuple(team.plan(state["task"]))
    if not assignments:
        raise ValueError(f"team {team.name} produced no assignments")
    if state["depth"] >= state["max_depth"] and any(
        isinstance(team.members.get(item.member), Team) for item in assignments
    ):
        raise RuntimeError(
            f"team hierarchy exceeds max_depth={state['max_depth']} at {team.name}")

    sends = []
    for assignment in assignments:
        member = team.members.get(assignment.member)
        if member is None:
            raise ValueError(f"team {team.name} has no member {assignment.member}")
        if not assignment.task.strip():
            raise ValueError(f"task for {assignment.member} must not be empty")
        sends.append(Send("delegate", {
            "assignment": assignment,
            "member": member,
            "path": (*state["path"], assignment.member),
            "depth": state["depth"],
            "max_depth": state["max_depth"],
            "slots": state["slots"],
        }))
    return sends


async def _delegate(state: TeamState) -> dict[str, list[Finding]]:
    assignment = state["assignment"]
    member = state["member"]
    path = state["path"]
    if isinstance(member, Team):
        child = await _team_graph.ainvoke({
            "team": member,
            "task": assignment.task,
            "path": path,
            "depth": state["depth"] + 1,
            "max_depth": state["max_depth"],
            "slots": state["slots"],
            "findings": [],
        })
        return {"findings": child["findings"]}

    async with state["slots"]:
        result = await member.invoke(assignment.task)
    return {"findings": [Finding(path, result)]}


def _summarize(state: TeamState) -> dict[str, str]:
    findings = sorted(state.get("findings", []), key=lambda item: item.path)
    summary = "\n".join(
        f"{' > '.join(finding.path)}: {finding.result}" for finding in findings)
    return {"summary": summary}


def _build_graph():
    builder = StateGraph(TeamState)
    builder.add_node("delegate", _delegate)
    builder.add_node("summarize", _summarize)
    builder.add_conditional_edges(START, _dispatch)
    builder.add_edge("delegate", "summarize")
    builder.add_edge("summarize", END)
    return builder.compile()


_team_graph = _build_graph()


async def run_team(
    team: Team,
    task: str,
    max_parallel: int = 4,
    max_depth: int = 4,
) -> TeamReport:
    """Run nested team supervisors and return the leaf findings with paths."""
    if not task.strip():
        raise ValueError("task must not be empty")
    if max_parallel < 1:
        raise ValueError("max_parallel must be at least one")
    if max_depth < 0:
        raise ValueError("max_depth must not be negative")
    if not team.name:
        raise ValueError("team name must not be empty")
    result = await _team_graph.ainvoke({
        "team": team,
        "task": task,
        "path": (team.name,),
        "depth": 0,
        "max_depth": max_depth,
        "slots": asyncio.Semaphore(max_parallel),
        "findings": [],
    })
    findings = tuple(sorted(result["findings"], key=lambda item: item.path))
    return TeamReport(result["summary"], findings)
