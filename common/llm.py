"""Production-configured gRPC client for the AgentRuntime service."""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

import grpc
import httpx

from common import agent_pb2, agent_pb2_grpc
from common.observability import metric, trace_span

ROLE_INSTRUCTIONS = {
    "explore": (
        "Return JSON with string 'claim' and string-array 'evidence'."
    ),
    "verify": (
        "Return JSON with boolean 'supported' and string-array 'issues'. "
        "Set supported true only when the evidence supports the claim."
    ),
    "strategy": (
        "Return JSON with 'strategy' set to exactly 'depth_first' "
        "or 'breadth_first'."
    ),
    "revise": (
        "Return JSON with a revised non-empty string field named 'claim'. "
        "Address every supplied issue using the available evidence."
    ),
    "reflect": (
        "Return JSON with string fields 'failure_reason' and "
        "'suggested_alternative'."
    ),
}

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
        ca = os.getenv("LLM_CA_FILE")
        creds = grpc.ssl_channel_credentials(
            Path(ca).read_bytes() if ca else None)
        self._channel = grpc.aio.secure_channel(target, creds, options=OPTIONS)
        self._stub = agent_pb2_grpc.AgentRuntimeStub(self._channel)
        self._slots = asyncio.Semaphore(max_in_flight)
        self._deadline_s = deadline_s

    async def complete(self, role: str, payload: dict[str, Any],
                       request_id: str | None = None) -> dict[str, Any]:
        request_id = request_id or str(uuid.uuid4())
        metadata = []
        api_key = os.getenv("LLM_API_KEY")
        if api_key:
            metadata.append(("authorization", f"Bearer {api_key}"))
        for name in ("LLM_TENANT_ID", "LLM_PROJECT_ID"):
            value = os.getenv(name)
            if value:
                metadata.append((name.lower().replace("_", "-"), value))

        request = agent_pb2.CompleteRequest(
            role=role,
            prompt=json.dumps(payload),
            request_id=request_id,
        )
        with trace_span("llm.complete", {"role": role, "gateway": "grpc"}) as run:
            async with self._slots:
                reply = await self._stub.Complete(
                    request, timeout=self._deadline_s, metadata=metadata)
            result = json.loads(reply.text)
            if not isinstance(result, dict):
                raise ValueError("model reply must be a JSON object")
            metric("llm.input_tokens", reply.input_tokens)
            metric("llm.output_tokens", reply.output_tokens)
            metric("llm.complete.success", 1, {"role": role})
            run.end(outputs={
                "response_fields": sorted(result),
                "input_tokens": reply.input_tokens,
                "output_tokens": reply.output_tokens,
            })
            return result

    async def close(self) -> None:
        await self._channel.close(grace=5)

    async def __aenter__(self) -> "LLMClient":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class OpenAIClient:
    """OpenAI-compatible HTTP adapter for providers behind a real model API."""

    def __init__(self, base_url: str | None = None, api_key: str | None = None,
                 model: str | None = None, timeout_s: float = 60.0) -> None:
        self.base_url = (base_url or os.getenv(
            "OPENAI_BASE_URL", "https://api.openai.com/v1")).rstrip("/")
        self.api_key = api_key or os.environ["OPENAI_API_KEY"]
        self.model = model or os.getenv("OPENAI_MODEL", "gpt-4o-mini")
        self.timeout_s = timeout_s
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s),
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
        )

    async def complete(self, role: str, payload: dict[str, Any],
                       request_id: str | None = None) -> dict[str, Any]:
        request_id = request_id or str(uuid.uuid4())
        body = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": (
                    f"You are the '{role}' agent. "
                    f"{ROLE_INSTRUCTIONS.get(role, 'Return only a valid JSON object.')}"
                    " Return only that JSON object; do not add markdown or prose."
                )},
                {"role": "user", "content": json.dumps(payload)},
            ],
            "response_format": {"type": "json_object"},
        }
        with trace_span("llm.complete", {
            "role": role, "gateway": "openai-compatible",
            "request_id": request_id,
        }) as run:
            response = await self._http.post(
                f"{self.base_url}/chat/completions",
                json=body,
                headers={"X-Request-ID": request_id},
            )
            response.raise_for_status()
            data = response.json()
            content = data["choices"][0]["message"]["content"]
            result = json.loads(content)
            if not isinstance(result, dict):
                raise ValueError("model reply must be a JSON object")
            usage = data.get("usage") or {}
            metric("llm.input_tokens", int(usage.get("prompt_tokens", 0)))
            metric("llm.output_tokens", int(usage.get("completion_tokens", 0)))
            metric("llm.complete.success", 1, {"role": role})
            run.end(outputs={
                "response_fields": sorted(result),
                "input_tokens": int(usage.get("prompt_tokens", 0)),
                "output_tokens": int(usage.get("completion_tokens", 0)),
            })
            return result

    async def close(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> "OpenAIClient":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


def create_model_client() -> LLMClient | OpenAIClient:
    """Select a real model provider from environment configuration."""
    provider = os.getenv("LLM_PROVIDER", "").lower()
    if provider in ("openai", "openai-compatible"):
        return OpenAIClient()
    if os.getenv("OPENAI_API_KEY") and not os.getenv("LLM_TARGET"):
        return OpenAIClient()
    return LLMClient()
