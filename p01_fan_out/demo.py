"""Simple local demo of LangGraph fan-out."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from p01_fan_out.pattern import STRATEGIES, fan_out


async def explore(task: str, strategy: str) -> dict[str, Any]:
    """Simulate an independent agent; no model gateway is needed."""
    await asyncio.sleep(0.2)
    return {"proposal": f"Explore {strategy} ideas for: {task}"}


async def main() -> None:
    task = "Speed up the nightly ETL"
    print(f"Task: {task}")
    print(f"Dispatching {len(STRATEGIES)} strategies through LangGraph...")

    outcomes = await fan_out(task, explore)

    print("\nResults:")
    for outcome in outcomes:
        if outcome.ok:
            print(f"- {outcome.strategy}: {outcome.result['proposal']}")
        else:
            print(f"- {outcome.strategy}: failed ({outcome.error})")


if __name__ == "__main__":
    asyncio.run(main())
