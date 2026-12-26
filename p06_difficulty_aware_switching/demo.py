"""python -m p06_difficulty_aware_switching.demo   (needs LLM_TARGET)"""
import asyncio

from common.llm import LLMClient
from p06_difficulty_aware_switching.pattern import Signals, select_strategy, tdi

CASES = {
    "easy": Signals(0.1, 0.9, 0.1, 0.9),
    "ambiguous": Signals(0.5, 0.5, 0.5, 0.5),
    "hard": Signals(0.9, 0.1, 0.8, 0.2),
}


async def main() -> None:
    async with LLMClient() as llm:
        for name, signals in CASES.items():
            print(name, tdi(signals), await select_strategy(llm, signals))


asyncio.run(main())
