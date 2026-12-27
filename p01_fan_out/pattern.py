"""Pattern 1 - Fan-Out: independent strategies, bounded and time-limited."""
from __future__ import annotations

import asyncio
import operator
from dataclasses import dataclass
from typing import Annotated, Any, Awaitable, Callable, TypedDict

from common.observability import metric, trace_span

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

Explorer = Callable[[str, str], Awaitable[dict[str, Any]]]

STRATEGIES = (
    "optimization-based",
    "alternative-algorithm",
    "literature-based",
    "counterexample-analysis",
    "incremental-processing",
    "data-reduction",
    "parallelism-and-skew",
    "io-optimization",
    "caching-and-materialization",
    "reliability-and-recovery",
    "cost-aware-redesign",
)


@dataclass(frozen=True)
class Outcome:
    strategy: str
    ok: bool
    result: dict[str, Any] | None = None
    error: str | None = None


Ranker = Callable[[Outcome], Awaitable[float | tuple[float, str]]]


@dataclass(frozen=True)
class RankedOutcome:
    outcome: Outcome
    score: float
    reason: str = ""


class FanOutState(TypedDict, total=False):
    task: str
    explore: Explorer
    strategies: tuple[str, ...]
    strategy: str
    max_parallel: int
    timeout_s: float
    min_success: int
    slots: asyncio.Semaphore
    outcomes: Annotated[list[Outcome], operator.add]


def _dispatch(state: FanOutState) -> list[Send]:
    if not state["strategies"]:
        return [Send("collect", {})]
    return [
        Send("explore", {
            "task": state["task"],
            "explore": state["explore"],
            "strategy": strategy,
            "timeout_s": state["timeout_s"],
            "slots": state["slots"],
        })
        for strategy in state["strategies"]
    ]


async def _explore(state: FanOutState) -> dict[str, list[Outcome]]:
    async with state["slots"]:
        try:
            async with asyncio.timeout(state["timeout_s"]):
                result = await state["explore"](state["task"], state["strategy"])
            outcome = Outcome(state["strategy"], True, result)
        except Exception as exc:  # failures are data: keep them
            outcome = Outcome(
                state["strategy"], False, error=f"{type(exc).__name__}: {exc}")
    return {"outcomes": [outcome]}


def _collect(state: FanOutState) -> dict[str, list[Outcome]]:
    outcomes = state.get("outcomes", [])
    if sum(outcome.ok for outcome in outcomes) < state["min_success"]:
        raise RuntimeError(f"quorum not met: {[o.error for o in outcomes]}")
    return {}


def _build_graph():
    builder = StateGraph(FanOutState)
    builder.add_node("explore", _explore)
    builder.add_node("collect", _collect)
    builder.add_conditional_edges(START, _dispatch)
    builder.add_edge("explore", "collect")
    builder.add_edge("collect", END)
    return builder.compile()


fan_out_graph = _build_graph()


async def fan_out(task: str, explore: Explorer,
                  strategies: tuple[str, ...] = STRATEGIES,
                  max_parallel: int = 4, timeout_s: float = 90.0,
                  min_success: int = 1) -> list[Outcome]:
    """Run strategies as parallel LangGraph branches with bounded concurrency."""
    if len(set(strategies)) != len(strategies):
        raise ValueError("duplicate strategies add cost, not diversity")
    with trace_span("fan_out.run", {
        "strategy_count": len(strategies),
        "max_parallel": max_parallel,
    }) as run:
        result = await fan_out_graph.ainvoke({
            "task": task,
            "explore": explore,
            "strategies": strategies,
            "max_parallel": max_parallel,
            "timeout_s": timeout_s,
            "min_success": min_success,
            "slots": asyncio.Semaphore(max_parallel),
            "outcomes": [],
        })
        metric("fan_out.outcomes", len(result["outcomes"]))
        metric("fan_out.successes",
               sum(outcome.ok for outcome in result["outcomes"]))
        run.end(outputs={
            "outcome_count": len(result["outcomes"]),
            "success_count": sum(outcome.ok for outcome in result["outcomes"]),
        })
        return result["outcomes"]


async def rank_outcomes(
    outcomes: list[Outcome],
    ranker: Ranker | None = None,
) -> list[RankedOutcome]:
    """Rank successful fan-out branches by evidence; failures remain last."""
    with trace_span("fan_out.rank", {"outcome_count": len(outcomes)}) as run:
        ranked: list[RankedOutcome] = []
        for outcome in outcomes:
            if ranker is None:
                evidence = outcome.result or {}
                score = float(bool(outcome.ok))
                evidence_size = sum(len(str(value)) for value in evidence.values())
                score += min(evidence_size, 100) / 100
                reason = "successful result with returned evidence" if outcome.ok \
                    else "failed or timed out"
            else:
                ranking = await ranker(outcome)
                if isinstance(ranking, tuple):
                    score, reason = ranking
                else:
                    score, reason = float(ranking), "ranked by custom evaluator"
            ranked.append(RankedOutcome(outcome, score, reason))
        ranked.sort(
            key=lambda item: (item.outcome.ok, item.score),
            reverse=True,
        )
        metric("fan_out.ranked", len(ranked))
        run.end(outputs={
            "ranking": [
                {
                    "strategy": item.outcome.strategy,
                    "score": item.score,
                    "success": item.outcome.ok,
                }
                for item in ranked
            ],
        })
        return ranked
