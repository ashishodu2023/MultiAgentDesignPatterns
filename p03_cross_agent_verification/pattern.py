"""Pattern 3 - Cross-Agent Verification: deterministic checks first, then a judge.

The verifier gets the claim and evidence only, never the producer's reasoning.
It fails closed: anything unclear becomes 'needs_review'.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, TypedDict

from common.llm import LLMClient
from common.observability import metric, trace_span
from common.sandbox import execute_python
from langgraph.graph import END, START, StateGraph


@dataclass(frozen=True)
class Verdict:
    status: str                      # verified | rejected | needs_review
    issues: list[str] = field(default_factory=list)
    metrics: dict[str, float] = field(default_factory=dict)


ClaimProducer = Callable[[str, Verdict], Awaitable[str]]


@dataclass(frozen=True)
class RevisionResult:
    claim: str
    verdict: Verdict
    revisions: tuple[str, ...]


class VerificationState(TypedDict, total=False):
    llm: LLMClient
    claim: str
    evidence: list[str]
    question: str
    expected_output: str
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
    """Run an allow-listed test command without a shell."""
    if not argv:
        return "empty test command"
    process = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    try:
        code = await asyncio.wait_for(process.wait(), timeout_s)
    except TimeoutError:
        process.kill()
        await process.wait()
        return "check timed out"
    return None if code == 0 else f"check exited with {code}"


async def run_python_check(source: str, timeout_s: float = 30.0) -> str | None:
    """Execute generated Python in the common sandbox; return a failure issue."""
    result = await execute_python(source, timeout_s)
    if result.timed_out:
        return "sandbox check timed out"
    if not result.ok:
        detail = result.stderr.strip() or f"exit code {result.exit_code}"
        return f"sandbox check failed: {detail}"[:500]
    return None


async def verify(llm: LLMClient, claim: str, evidence: list[str],
                 artifacts: list[dict[str, str]] | None = None,
                 checks: list[list[str]] | None = None,
                 question: str | None = None,
                 expected_output: str | None = None) -> Verdict:
    with trace_span("verification.verify", {
        "claim_length": len(claim),
        "evidence_count": len(evidence),
    }) as run:
        result = await verification_graph.ainvoke({
            "llm": llm,
            "claim": claim,
            "evidence": evidence,
            "question": question or "",
            "expected_output": expected_output or "",
            "artifacts": artifacts or [],
            "checks": checks or [],
        })
        verdict = result["verdict"]
        metric("verification.verdict", 1, {"status": verdict.status})
        run.end(outputs={
            "status": verdict.status,
            "metrics": verdict.metrics,
        })
        return verdict


async def revise_and_verify(
    llm: LLMClient,
    claim: str,
    evidence: list[str],
    producer: ClaimProducer,
    max_revisions: int = 2,
    artifacts: list[dict[str, str]] | None = None,
    checks: list[list[str]] | None = None,
    question: str | None = None,
    expected_output: str | None = None,
) -> RevisionResult:
    """Ask the producer to revise rejected or unclear claims, then verify again."""
    if max_revisions < 0:
        raise ValueError("max_revisions must not be negative")
    with trace_span("verification.revise", {"max_revisions": max_revisions}) as run:
        revisions: list[str] = []
        current_claim = claim
        verdict = await verify(
            llm, current_claim, evidence, artifacts, checks,
            question, expected_output)
        revision = 0
        while verdict.status in ("rejected", "needs_review") and revision < max_revisions:
            revised = await producer(current_claim, verdict)
            if not revised.strip():
                raise ValueError("producer returned an empty revised claim")
            revisions.append(revised)
            current_claim = revised
            revision += 1
            verdict = await verify(
                llm, current_claim, evidence, artifacts, checks,
                question, expected_output)
        metric("verification.revisions", len(revisions))
        run.end(outputs={
            "status": verdict.status,
            "revision_count": len(revisions),
            "metrics": verdict.metrics,
        })
        return RevisionResult(current_claim, verdict, tuple(revisions))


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
    if os.getenv("DEEPEVAL_ENABLED") == "1" and verdict.status == "verified":
        try:
            from deepeval.metrics import (
                AnswerRelevancyMetric,
                FaithfulnessMetric,
                GEval,
                HallucinationMetric,
            )
            from deepeval.test_case import LLMTestCase, SingleTurnParams

            threshold = float(os.getenv("DEEPEVAL_THRESHOLD", "0.7"))
            if not 0 <= threshold <= 1:
                raise ValueError("DEEPEVAL_THRESHOLD must be between 0 and 1")
            test_case = LLMTestCase(
                input=state.get("question") or state["claim"],
                actual_output=state["claim"],
                expected_output=state.get("expected_output") or None,
                context=state["evidence"],
                retrieval_context=state["evidence"],
            )
            evaluators = [
                ("faithfulness", FaithfulnessMetric(
                    threshold=threshold, async_mode=False, include_reason=True)),
                ("hallucination", HallucinationMetric(
                    threshold=threshold, async_mode=False, include_reason=True)),
            ]
            if state.get("question"):
                evaluators.append(("answer_relevancy", AnswerRelevancyMetric(
                    threshold=threshold, async_mode=False, include_reason=True)))
            if state.get("expected_output"):
                evaluators.append(("answer_correctness", GEval(
                    name="Answer Correctness",
                    criteria=(
                        "Determine whether the actual output is factually correct "
                        "and consistent with the expected output for the input."
                    ),
                    evaluation_params=[
                        SingleTurnParams.INPUT,
                        SingleTurnParams.ACTUAL_OUTPUT,
                        SingleTurnParams.EXPECTED_OUTPUT,
                    ],
                    threshold=threshold,
                    async_mode=False,
                    verbose_mode=False,
                )))

            scores: dict[str, float] = {}
            issues: list[str] = []
            for name, evaluator in evaluators:
                await asyncio.to_thread(evaluator.measure, test_case)
                score = float(evaluator.score)
                scores[name] = score
                metric(f"deepeval.{name}.score", score)
                if not evaluator.success:
                    reason = getattr(evaluator, "reason", None)
                    issues.append(
                        f"DeepEval {name} below threshold: "
                        f"{reason or f'score={score:.3f}, threshold={threshold:.3f}'}")
            if issues:
                verdict = Verdict("needs_review", issues, scores)
            else:
                verdict = Verdict(verdict.status, verdict.issues, scores)
        except Exception as exc:
            verdict = Verdict(
                "needs_review",
                [f"DeepEval evaluation unavailable: {type(exc).__name__}: {exc}"],
            )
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
