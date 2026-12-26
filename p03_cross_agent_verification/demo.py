"""python -m p03_cross_agent_verification.demo   (needs LLM_TARGET)"""
import asyncio
import sys

from common.llm import LLMClient
from p03_cross_agent_verification.pattern import sha256, verify


async def main() -> None:
    code = "def add(a, b): return a + b"
    artifact = {"content": code, "sha256": sha256(code)}
    failing_test = [sys.executable, "-c", "raise SystemExit(1)"]
    async with LLMClient() as llm:
        print(await verify(llm, "add() sums two numbers", ["unit test log"], [artifact]))
        print(await verify(llm, "add() sums two numbers", []))
        print(await verify(llm, "tests pass", ["agent says so"], checks=[failing_test]))


asyncio.run(main())
