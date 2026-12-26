"""Pattern 3 - Cross-Agent Verification: deterministic checks first, then a judge.

The verifier gets the claim and evidence only, never the producer's reasoning.
It fails closed: anything unclear becomes 'needs_review'.
"""
from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass, field
from typing import Any, TypedDict

from common.llm import LLMClient
from langgraph.graph import END, START, StateGraph


@dataclass(frozen=True)
class Verdict:
    status: str                      # verified | rejected | needs_review
    issues: list[str] = field(default_factory=list)


class VerificationState(TypedDict, total=False):
    llm: LLMClient
    claim: str
    evidence: list[str]
    artifacts: list[dict[str, str]]
    checks: list[list[str]]
    verdict: Verdict


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def check_artifacts(artifacts: list[dict[str, str]]) -> list[str]:
    """Each artifact is {'content': ..., 'sha256': ...} recorded at creation."""
    return [f"artifact {i} changed after it was recorded"
            for i, a in enumerate(artifacts) if sha256(a["content"]) != a["sha256"]]


async def run_check(argv: list[str], timeout_s: float = 120.0) -> str | None:
    """Run an allow-listed test command (no shell). This is NOT a sandbox:
    run untrusted generated code inside an isolated container."""
    process = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    try:
        code = await asyncio.wait_for(process.wait(), timeout_s)
    except TimeoutError:
        process.kill()
        await process.wait()
        return "check timed out"
    return None if code == 0 else f"check exited with {code}"


async def verify(llm: LLMClient, claim: str, evidence: list[str],
                 artifacts: list[dict[str, str]] | None = None,
                 checks: list[list[str]] | None = None) -> Verdict:
    result = await verification_graph.ainvoke({
        "llm": llm,
        "claim": claim,
        "evidence": evidence,
        "artifacts": artifacts or [],
        "checks": checks or [],
    })
    return result["verdict"]


async def _check_node(state: VerificationState) -> dict[str, Any]:
    if not state["claim"].strip() or not state["evidence"]:
        return {"verdict": Verdict("rejected", ["claim and evidence are both required"])}
    issues = check_artifacts(state["artifacts"])
    for argv in state["checks"]:
        if problem := await run_check(argv):
            issues.append(problem)
    if issues:
        return {"verdict": Verdict("rejected", issues)}
    return {}


def _route_check(state: VerificationState) -> str:
    return END if "verdict" in state else "judge"


async def _judge_node(state: VerificationState) -> dict[str, Verdict]:
    reply: dict[str, Any] = await state["llm"].complete("verify", {
        "claim": state["claim"],
        "evidence": state["evidence"],
        "artifacts": state["artifacts"],
    })
    if reply.get("supported") is True and not reply.get("issues"):
        verdict = Verdict("verified")
    else:
        verdict = Verdict(
            "needs_review", [str(i) for i in reply.get("issues") or ["unclear reply"]])
    return {"verdict": verdict}


def _build_verification_graph():
    builder = StateGraph(VerificationState)
    builder.add_node("check", _check_node)
    builder.add_node("judge", _judge_node)
    builder.add_edge(START, "check")
    builder.add_conditional_edges("check", _route_check, {
        "judge": "judge",
        END: END,
    })
    builder.add_edge("judge", END)
    return builder.compile()


verification_graph = _build_verification_graph()
