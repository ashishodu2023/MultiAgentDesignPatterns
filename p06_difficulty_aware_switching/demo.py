"""Run difficulty-aware switching with a configured real model provider."""
import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.llm import create_model_client
from p06_difficulty_aware_switching.pattern import Signals, select_strategy, tdi

CASES = {
    "easy": Signals(0.1, 0.9, 0.1, 0.9),
    "ambiguous": Signals(0.5, 0.5, 0.5, 0.5),
    "hard": Signals(0.9, 0.1, 0.8, 0.2),
}


async def run_demo() -> None:
    async with create_model_client() as llm:
        for name, signals in CASES.items():
            print(name, tdi(signals), await select_strategy(llm, signals))


async def main() -> None:
    await run_demo()


if __name__ == "__main__":
    asyncio.run(main())
