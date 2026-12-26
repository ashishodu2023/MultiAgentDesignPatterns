"""Production-configured gRPC client for the AgentRuntime service."""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

import grpc

from . import agent_pb2, agent_pb2_grpc

SERVICE_CONFIG = json.dumps({
    "methodConfig": [{
        "name": [{"service": "agentpatterns.v1.AgentRuntime"}],
        "retryPolicy": {
            "maxAttempts": 4,
            "initialBackoff": "0.5s",
            "maxBackoff": "8s",
            "backoffMultiplier": 2,
            "retryableStatusCodes": ["UNAVAILABLE", "RESOURCE_EXHAUSTED"],
        },
    }]
})

OPTIONS = [
    ("grpc.service_config", SERVICE_CONFIG),
    ("grpc.enable_retries", 1),
    ("grpc.keepalive_time_ms", 60_000),
    ("grpc.keepalive_timeout_ms", 10_000),
    ("grpc.max_send_message_length", 8 * 1024 * 1024),
    ("grpc.max_receive_message_length", 8 * 1024 * 1024),
]


class LLMClient:
    """One channel per process, bounded concurrency, deadline on every call."""

    def __init__(self, target: str | None = None, max_in_flight: int = 8,
                 deadline_s: float = 60.0) -> None:
        target = target or os.environ["LLM_TARGET"]
        if os.getenv("LLM_INSECURE") == "1":  # local testing only
            self._channel = grpc.aio.insecure_channel(target, options=OPTIONS)
        else:
            ca = os.getenv("LLM_CA_FILE")
            creds = grpc.ssl_channel_credentials(
                Path(ca).read_bytes() if ca else None)
            self._channel = grpc.aio.secure_channel(target, creds, options=OPTIONS)
        self._stub = agent_pb2_grpc.AgentRuntimeStub(self._channel)
        self._slots = asyncio.Semaphore(max_in_flight)
        self._deadline_s = deadline_s

    async def complete(self, role: str, payload: dict[str, Any],
                       request_id: str | None = None) -> dict[str, Any]:
        request = agent_pb2.CompleteRequest(
            role=role,
            prompt=json.dumps(payload),
            request_id=request_id or str(uuid.uuid4()),
        )
        async with self._slots:
            reply = await self._stub.Complete(request, timeout=self._deadline_s)
        result = json.loads(reply.text)
        if not isinstance(result, dict):
            raise ValueError("model reply must be a JSON object")
        return result

    async def close(self) -> None:
        await self._channel.close(grace=5)

    async def __aenter__(self) -> "LLMClient":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()
