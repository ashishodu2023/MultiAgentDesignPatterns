"""Pattern 10 - one agent loads relevant skill instructions on demand."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable, TypedDict

from langgraph.graph import END, START, StateGraph

Responder = Callable[[str, str, tuple[str, ...]], Awaitable[str]]


@dataclass(frozen=True)
class Skill:
    name: str
    description: str
    triggers: tuple[str, ...]
    instructions: str


@dataclass(frozen=True)
class SkillExchange:
    request: str
    response: str
    loaded_now: tuple[str, ...]


@dataclass(frozen=True)
class SkillSession:
    loaded_skills: tuple[str, ...] = ()
    instruction_context: str = ""
    history: tuple[SkillExchange, ...] = ()


@dataclass(frozen=True)
class SkillTurn:
    response: str
    loaded_now: tuple[str, ...]
    session: SkillSession


class SkillState(TypedDict, total=False):
    request: str
    skills: tuple[Skill, ...]
    selected: tuple[Skill, ...]
    loaded_skills: tuple[str, ...]
    newly_loaded: tuple[str, ...]
    instruction_context: str
    history: tuple[SkillExchange, ...]
    responder: Responder
    response: str


def _select(state: SkillState) -> dict[str, tuple[Skill, ...]]:
    request = state["request"].casefold()
    selected = tuple(
        skill for skill in state["skills"]
        if any(trigger.casefold() in request for trigger in skill.triggers)
    )
    return {"selected": selected}


def _load(state: SkillState) -> dict[str, object]:
    loaded = list(state.get("loaded_skills", ()))
    instructions = state.get("instruction_context", "")
    newly_loaded = []
    for skill in state["selected"]:
        if skill.name in loaded:
            continue
        loaded.append(skill.name)
        newly_loaded.append(skill.name)
        instructions += f"\n\n## {skill.name}\n{skill.instructions}"
    return {
        "loaded_skills": tuple(loaded),
        "newly_loaded": tuple(newly_loaded),
        "instruction_context": instructions,
    }


async def _respond(state: SkillState) -> dict[str, object]:
    response = await state["responder"](
        state["request"], state.get("instruction_context", ""),
        state.get("loaded_skills", ()))
    if not response.strip():
        raise ValueError("responder returned an empty response")
    exchange = SkillExchange(
        state["request"], response, state.get("newly_loaded", ()))
    return {
        "response": response,
        "history": (*state.get("history", ()), exchange),
    }


def _build_graph():
    builder = StateGraph(SkillState)
    builder.add_node("select", _select)
    builder.add_node("load", _load)
    builder.add_node("respond", _respond)
    builder.add_edge(START, "select")
    builder.add_edge("select", "load")
    builder.add_edge("load", "respond")
    builder.add_edge("respond", END)
    return builder.compile()


skill_graph = _build_graph()


async def run_turn(
    request: str,
    skills: tuple[Skill, ...],
    responder: Responder,
    session: SkillSession = SkillSession(),
) -> SkillTurn:
    """Load matching instructions once and carry them into the next turn."""
    if not request.strip():
        raise ValueError("request must not be empty")
    names = [skill.name for skill in skills]
    if len(set(names)) != len(names):
        raise ValueError("skill names must be unique")
    unknown = set(session.loaded_skills) - set(names)
    if unknown:
        raise ValueError(f"session contains unknown skills: {sorted(unknown)}")
    result = await skill_graph.ainvoke({
        "request": request,
        "skills": skills,
        "loaded_skills": session.loaded_skills,
        "instruction_context": session.instruction_context,
        "history": session.history,
        "responder": responder,
    })
    next_session = SkillSession(
        loaded_skills=result["loaded_skills"],
        instruction_context=result["instruction_context"],
        history=result["history"],
    )
    return SkillTurn(result["response"], result["newly_loaded"], next_session)
