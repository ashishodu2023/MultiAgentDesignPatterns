"""Demonstrate nested supervisors and specialist teams."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from p11_hierarchical_teams.pattern import Assignment, Specialist, Team, run_team


async def inspect_logs(task: str) -> str:
    return f"Log review complete: {task}"


async def inspect_metrics(task: str) -> str:
    return f"Metrics review complete: {task}"


async def prepare_rollback(task: str) -> str:
    return f"Rollback plan ready: {task}"


async def draft_update(task: str) -> str:
    return f"Status update drafted: {task}"


def analysis_plan(_task: str) -> tuple[Assignment, ...]:
    return (
        Assignment("logs", "Find the first failing service and timestamp"),
        Assignment("metrics", "Check error rate and affected traffic"),
    )


def operations_plan(_task: str) -> tuple[Assignment, ...]:
    return (
        Assignment("rollback", "Define a safe rollback trigger and sequence"),
        Assignment("communications", "Prepare a concise customer update"),
    )


def command_plan(_task: str) -> tuple[Assignment, ...]:
    return (
        Assignment("analysis", "Determine incident scope and likely cause"),
        Assignment("operations", "Prepare mitigation and communications"),
    )


async def main() -> None:
    analysis = Team(
        "analysis",
        {
            "logs": Specialist("logs", inspect_logs),
            "metrics": Specialist("metrics", inspect_metrics),
        },
        analysis_plan,
    )
    operations = Team(
        "operations",
        {
            "rollback": Specialist("rollback", prepare_rollback),
            "communications": Specialist("communications", draft_update),
        },
        operations_plan,
    )
    command = Team(
        "incident_command",
        {"analysis": analysis, "operations": operations},
        command_plan,
    )
    report = await run_team(command, "Production API latency spike")
    print(report.summary)


if __name__ == "__main__":
    asyncio.run(main())
