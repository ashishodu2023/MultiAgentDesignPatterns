"""Run the local mock demo, or pass --gateway to use LLM_TARGET."""
import asyncio
import os
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.llm import LLMClient
from p06_difficulty_aware_switching.pattern import Signals, select_strategy, tdi

CASES = {
    "easy": Signals(0.1, 0.9, 0.1, 0.9),
    "ambiguous": Signals(0.5, 0.5, 0.5, 0.5),
    "hard": Signals(0.9, 0.1, 0.8, 0.2),
}


async def run_demo() -> None:
    async with LLMClient() as llm:
        for name, signals in CASES.items():
            print(name, tdi(signals), await select_strategy(llm, signals))


async def main() -> None:
    if "--gateway" in sys.argv[1:]:
        await run_demo()
        return

    import grpc

    from common import agent_pb2_grpc
    from common.mock_server import Mock

    server = grpc.aio.server(maximum_concurrent_rpcs=64)
    agent_pb2_grpc.add_AgentRuntimeServicer_to_server(Mock(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    if port == 0:
        raise RuntimeError("could not start the local mock gateway")

    await server.start()
    print("using embedded mock gateway (not a real LLM)", flush=True)
    try:
        from unittest.mock import patch

        with patch.dict(os.environ, {
            "LLM_TARGET": f"127.0.0.1:{port}",
            "LLM_INSECURE": "1",
        }):
            await run_demo()
    finally:
        await server.stop(grace=0)


if __name__ == "__main__":
    asyncio.run(main())
