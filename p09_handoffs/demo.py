"""Demonstrate sequential, user-visible agent handoffs."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from p09_handoffs.pattern import AgentReply, Turn, run_swarm


async def support(
    request: str, history: tuple[Turn, ...], handoff_context: str | None,
) -> AgentReply:
    if any(turn.agent == "billing" for turn in history):
        return AgentReply(
            "Your duplicate payment refund is underway. Support confirmed your "
            "package is delayed and will send tracking updates.")
    return AgentReply(
        "I'll check the delivery and ask Billing to review the duplicate charge.",
        handoff_to="billing",
        handoff_summary=f"Customer request: {request}; delivery is delayed.",
    )


async def billing(
    _request: str, _history: tuple[Turn, ...], handoff_context: str | None,
) -> AgentReply:
    return AgentReply(
        "I confirmed the duplicate payment and started a refund. I'm returning "
        "this to Support for the delivery update.",
        handoff_to="support",
        handoff_summary=handoff_context or "Refund started; delivery update needed.",
    )


async def main() -> None:
    result = await run_swarm(
        "My package is late and I was charged twice.",
        {"support": support, "billing": billing},
        start_agent="support",
    )
    for turn in result.turns:
        print(f"{turn.agent} to user: {turn.message}")


if __name__ == "__main__":
    asyncio.run(main())
