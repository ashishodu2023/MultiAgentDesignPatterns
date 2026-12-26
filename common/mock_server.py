"""Deterministic stand-in for a model gateway. NOT a real LLM.

Replace Mock.Complete with calls to your provider.
"""
from __future__ import annotations

import asyncio
import json
import os

import grpc

from . import agent_pb2, agent_pb2_grpc


class Mock(agent_pb2_grpc.AgentRuntimeServicer):
    async def Complete(self, request, context):
        data = json.loads(request.prompt)
        if request.role == "explore":
            strategy = data["strategy"]
            reply = {"claim": f"{strategy}: candidate approach found",
                     "evidence": [f"log for {strategy}"]}
        elif request.role == "verify":
            supported = bool(data.get("evidence"))
            reply = {"supported": supported,
                     "issues": [] if supported else ["no evidence"]}
        elif request.role == "strategy":
            reply = {"strategy": "breadth_first"}
        elif request.role == "reflect":
            reply = {"failure_reason": data["error"],
                     "suggested_alternative": "check the input schema first"}
        else:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "unknown role")
        return agent_pb2.CompleteResponse(text=json.dumps(reply))


async def main() -> None:
    server = grpc.aio.server(maximum_concurrent_rpcs=64)
    agent_pb2_grpc.add_AgentRuntimeServicer_to_server(Mock(), server)
    address = os.getenv("MOCK_BIND", "127.0.0.1:50051")
    server.add_insecure_port(address)  # loopback, testing only
    await server.start()
    print(f"mock AgentRuntime on {address}", flush=True)
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(main())
