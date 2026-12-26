"""Demonstrate isolated specialist tools under a supervisor."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from p08_supervisor_subagents.pattern import Assignment, Specialist, ask_supervisor


async def research(task: str) -> str:
    return f"Evidence gathered for: {task}"


async def risk_review(task: str) -> str:
    return f"Risks identified for: {task}"


async def main() -> None:
    result = await ask_supervisor(
        "Plan a safe database migration",
        (
            Specialist("research", research),
            Specialist("risk_review", risk_review),
        ),
        (
            Assignment("research", "Find a low-downtime migration sequence"),
            Assignment("risk_review", "Identify rollback and data-loss risks"),
        ),
    )
    print(result.answer)


if __name__ == "__main__":
    asyncio.run(main())
