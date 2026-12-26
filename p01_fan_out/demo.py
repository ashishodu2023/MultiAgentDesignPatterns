"""python -m p01_fan_out.demo   (needs LLM_TARGET)"""
import asyncio

from common.llm import LLMClient
from p01_fan_out.pattern import fan_out


async def main() -> None:
    async with LLMClient() as llm:
        async def explore(task: str, strategy: str) -> dict:
            return await llm.complete("explore", {"task": task, "strategy": strategy})

        for outcome in await fan_out("Speed up the nightly ETL", explore):
            print(outcome.strategy, outcome.ok, outcome.result or outcome.error)


asyncio.run(main())
