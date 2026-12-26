"""Pattern 6 - Difficulty-Aware Switching (Task Difficulty Index)."""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TypedDict

from common.llm import LLMClient
from langgraph.graph import END, START, StateGraph


@dataclass(frozen=True)
class Signals:
    horizon: float              # remaining steps / step budget
    evidence_confidence: float
    context_utilization: float  # tokens used / window
    historical_success: float

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if not (math.isfinite(value) and 0.0 <= value <= 1.0):
                raise ValueError(f"{name} must be between 0 and 1")


@dataclass(frozen=True)
class Policy:
    """Illustrative starting values from the article; calibrate on your data."""
    weights: tuple[float, float, float, float] = (0.25, 0.35, 0.15, 0.25)
    low: float = 0.3
    high: float = 0.7


class StrategyState(TypedDict, total=False):
    llm: LLMClient
    signals: Signals
    policy: Policy
    score: float
    strategy: str


def smoothed_success(successes: int, failures: int) -> float:
    """Laplace smoothing: no history means 0.5, not 0 or 1."""
    return (successes + 1) / (successes + failures + 2)


def tdi(s: Signals, p: Policy = Policy()) -> float:
    w1, w2, w3, w4 = p.weights
    return round(w1 * s.horizon + w2 * (1 - s.evidence_confidence)
                 + w3 * s.context_utilization + w4 * (1 - s.historical_success), 4)


async def select_strategy(llm: LLMClient, s: Signals, p: Policy = Policy()) -> str:
    result = await strategy_graph.ainvoke({"llm": llm, "signals": s, "policy": p})
    return result["strategy"]


def _score(state: StrategyState) -> dict[str, float | str]:
    score = tdi(state["signals"], state["policy"])
    policy = state["policy"]
    strategy = (
        "depth_first" if score < policy.low else
        "breadth_first" if score > policy.high else "")
    return {"score": score, "strategy": strategy}


def _route_score(state: StrategyState) -> str:
    if state["score"] < state["policy"].low:
        return "depth_first"
    if state["score"] > state["policy"].high:
        return "breadth_first"
    return "model"


def _depth_first(_state: StrategyState) -> dict[str, str]:
    return {"strategy": _state["strategy"]}


def _breadth_first(_state: StrategyState) -> dict[str, str]:
    return {"strategy": _state["strategy"]}


async def _model_choice(state: StrategyState) -> dict[str, str]:
    reply = await state["llm"].complete(
        "strategy", {"tdi": state["score"], "signals": vars(state["signals"])})
    choice = reply.get("strategy")
    # Unrecognised answers take the cheaper path.
    strategy = choice if choice in ("depth_first", "breadth_first") else "depth_first"
    return {"strategy": strategy}


def _build_strategy_graph():
    builder = StateGraph(StrategyState)
    builder.add_node("score", _score)
    builder.add_node("depth_first", _depth_first)
    builder.add_node("breadth_first", _breadth_first)
    builder.add_node("model", _model_choice)
    builder.add_edge(START, "score")
    builder.add_conditional_edges("score", _route_score, {
        "depth_first": "depth_first",
        "breadth_first": "breadth_first",
        "model": "model",
    })
    for node in ("depth_first", "breadth_first", "model"):
        builder.add_edge(node, END)
    return builder.compile()


strategy_graph = _build_strategy_graph()
