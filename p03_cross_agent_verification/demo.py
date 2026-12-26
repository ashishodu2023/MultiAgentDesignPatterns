"""Run with python -m p03_cross_agent_verification.demo or python demo.py."""
import asyncio
import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.llm import LLMClient
from p03_cross_agent_verification.pattern import sha256, verify


async def run_demo() -> None:
    code = "def add(a, b): return a + b"
    artifact = {"content": code, "sha256": sha256(code)}
    failing_test = [sys.executable, "-c", "raise SystemExit(1)"]
    async with LLMClient() as llm:
        print(await verify(llm, "add() sums two numbers", ["unit test log"], [artifact]))
        print(await verify(llm, "add() sums two numbers", []))
        print(await verify(llm, "tests pass", ["agent says so"], checks=[failing_test]))


async def main() -> None:
    if "--mock" not in sys.argv[1:]:
        await run_demo()
        return

    from unittest.mock import patch

    import grpc

    from common import agent_pb2_grpc
    from common.mock_server import Mock

    server = grpc.aio.server(maximum_concurrent_rpcs=64)
    agent_pb2_grpc.add_AgentRuntimeServicer_to_server(Mock(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    if port == 0:
        raise RuntimeError("could not start the local mock gateway")

    await server.start()
    print("using local mock gateway (not a real LLM)", flush=True)
    try:
        with patch.dict(os.environ, {
            "LLM_TARGET": f"127.0.0.1:{port}",
            "LLM_INSECURE": "1",
        }):
            await run_demo()
    finally:
        await server.stop(grace=0)


if __name__ == "__main__":
    asyncio.run(main())
