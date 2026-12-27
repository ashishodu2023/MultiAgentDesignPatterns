"""Run verification with a configured real model provider."""
import asyncio
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.llm import create_model_client
from p03_cross_agent_verification.pattern import sha256, verify


async def run_demo() -> None:
    code = "def add(a, b): return a + b"
    artifact = {"content": code, "sha256": sha256(code)}
    passing_test = [
        sys.executable,
        "-c",
        "\n".join((
            code,
            "assert add(2, 3) == 5",
            "assert add(-1, 1) == 0",
            "assert add(0, 0) == 0",
        )),
    ]
    evidence = [
        "Executed Python assertions passed: add(2, 3) == 5, "
        "add(-1, 1) == 0, and add(0, 0) == 0."
    ]
    failing_test = [sys.executable, "-c", "raise SystemExit(1)"]
    async with create_model_client() as llm:
        print(await verify(
            llm,
            "add() sums two numbers",
            evidence,
            [artifact],
            checks=[passing_test],
            question="What does add(a, b) return?",
            expected_output="The sum of its two numeric inputs.",
        ))
        print(await verify(llm, "add() sums two numbers", []))
        print(await verify(llm, "tests pass", ["agent says so"], checks=[failing_test]))


async def main() -> None:
    await run_demo()


if __name__ == "__main__":
    asyncio.run(main())
