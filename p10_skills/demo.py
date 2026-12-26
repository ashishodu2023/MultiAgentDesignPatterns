"""Demonstrate on-demand skill loading and accumulating session context."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from p10_skills.pattern import Skill, SkillSession, run_turn

SKILLS = (
    Skill(
        "incident_triage",
        "Structure incident diagnosis and user impact.",
        ("incident", "outage", "production"),
        "Separate observed facts from hypotheses; state impact and next checks.",
    ),
    Skill(
        "release_notes",
        "Write concise release notes.",
        ("release notes", "changelog", "release"),
        "Group changes by user impact and avoid claiming unverified behavior.",
    ),
)


async def responder(request: str, context: str, loaded: tuple[str, ...]) -> str:
    _ = context
    return f"Applied {', '.join(loaded) or 'general guidance'} to: {request}"


async def main() -> None:
    session = SkillSession()
    for request in (
        "Triage this production incident and summarize user impact.",
        "Draft release notes for the updated deployment workflow.",
    ):
        turn = await run_turn(request, SKILLS, responder, session)
        session = turn.session
        print(f"loaded now: {turn.loaded_now or 'none'}")
        print(f"instructions in context: {len(session.instruction_context)} characters")
        print(turn.response)


if __name__ == "__main__":
    asyncio.run(main())
