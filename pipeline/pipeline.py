"""All eleven patterns together: python -m pipeline.pipeline "objective" """
from __future__ import annotations

import asyncio
import json
import sys
import uuid
from dataclasses import dataclass
from typing import Any, TypedDict

from common.db import apply_schema, create_pool
from common.llm import LLMClient, create_model_client
from common.sql import load_sql
from langgraph.graph import END, START, StateGraph
from p01_fan_out.pattern import Outcome, STRATEGIES, rank_outcomes
from p02_disposable_workers import pattern as queue
from p08_supervisor_subagents.pattern import (
    Assignment as SpecialistAssignment,
    Specialist,
    ask_supervisor,
)
from p09_handoffs.pattern import AgentReply, SwarmResult, Turn, run_swarm
from p10_skills.pattern import Skill, SkillSession, run_turn
from p11_hierarchical_teams.pattern import (
    Assignment as TeamAssignment,
    Specialist as TeamSpecialist,
    Team,
    run_team,
)
from p05_event_driven_wake.pattern import plan_loop
from p06_difficulty_aware_switching.pattern import Signals, select_strategy, smoothed_success

PIPELINE_SKILLS = (
    Skill(
        "performance_tuning",
        "Focus on measurable runtime and throughput improvements.",
        ("latency", "slow", "throughput", "performance"),
        "Prefer measurable latency or throughput improvements; state the baseline "
        "and avoid trading away correctness.",
    ),
    Skill(
        "reliability_review",
        "Look for failure handling, recovery and correctness risks.",
        ("reliability", "failure", "recovery", "incident", "availability"),
        "Identify failure modes, recovery behavior and evidence needed to verify "
        "correctness.",
    ),
    Skill(
        "migration_safety",
        "Plan reversible, low-risk data and service migrations.",
        ("migration", "schema", "database"),
        "Use backward-compatible steps, define rollback conditions and protect "
        "data integrity.",
    ),
)


@dataclass(frozen=True)
class PlannedExplore:
    strategy: str
    brief: str
    team_path: tuple[str, ...]


@dataclass(frozen=True)
class RunPlan:
    loaded_skills: tuple[str, ...]
    skill_instructions: str
    supervisor_context: str
    explorations: tuple[PlannedExplore, ...]


class PipelineState(TypedDict, total=False):
    pool: Any
    objective: str
    run_id: uuid.UUID
    strategy: str
    results: list[dict[str, Any]]


async def _skill_acknowledgement(
    _request: str, _context: str, loaded: tuple[str, ...],
) -> str:
    return ", ".join(loaded) if loaded else "No specialized skill selected."


def _exploration_team(objective: str, strategies: tuple[str, ...]) -> Team:
    async def create_brief(task: str) -> str:
        return task

    specialists = {
        strategy: TeamSpecialist(strategy, create_brief)
        for strategy in strategies
    }

    def plan_strategy_work(task: str) -> tuple[TeamAssignment, ...]:
        return tuple(
            TeamAssignment(strategy, f"{task}\nFocus: {strategy}")
            for strategy in strategies
        )

    exploration = Team("exploration_team", specialists, plan_strategy_work)
    return Team(
        "pipeline_supervisor",
        {"exploration": exploration},
        lambda _task: (TeamAssignment("exploration", objective),),
    )


async def _build_run_plan(
    objective: str, strategy: str, llm: LLMClient,
) -> RunPlan:
    skill_turn = await run_turn(
        objective, PIPELINE_SKILLS, _skill_acknowledgement, SkillSession())
    skill_context = skill_turn.session.instruction_context

    def planner_tool(name: str):
        async def invoke(task: str) -> str:
            reply = await llm.complete("explore", {
                "task": task,
                "strategy": f"planning-{name}",
                "skill_instructions": skill_context,
            })
            return json.dumps(reply, sort_keys=True)
        return invoke

    supervisor = await ask_supervisor(
        objective,
        (
            Specialist("requirements", planner_tool("requirements")),
            Specialist("risk_review", planner_tool("risk_review")),
        ),
        (
            SpecialistAssignment(
                "requirements",
                f"Objective: {objective}\nIdentify requirements and success criteria.",
            ),
            SpecialistAssignment(
                "risk_review",
                f"Objective: {objective}\nIdentify failure modes and verification evidence.",
            ),
        ),
    )
    chosen = STRATEGIES if strategy == "breadth_first" else STRATEGIES[:1]
    team_report = await run_team(_exploration_team(objective, chosen), objective)
    explorations = tuple(
        PlannedExplore(
            strategy=finding.path[-1],
            brief=finding.result,
            team_path=finding.path,
        )
        for finding in team_report.findings
    )
    return RunPlan(
        loaded_skills=skill_turn.session.loaded_skills,
        skill_instructions=skill_context,
        supervisor_context=supervisor.answer,
        explorations=explorations,
    )


async def _handoff_user_summary(
    objective: str, results: list[dict[str, Any]],
) -> SwarmResult:
    verified_claims = [
        row["input_data"]["claim"]
        for row in results
        if row["task_type"] == "verify"
        and row["status"] == "done"
        and row["output_data"].get("verdict") == "verified"
    ]
    review_count = sum(
        row["output_data"].get("verdict") == "needs_review"
        for row in results
        if row["task_type"] == "verify" and row["status"] == "done"
    )

    async def verifier(
        _request: str, _history: tuple[Turn, ...], _context: str | None,
    ) -> AgentReply:
        message = (
            f"Verification found {len(verified_claims)} supported finding(s) "
            f"and {review_count} item(s) needing review."
        )
        context = json.dumps({
            "verified_claims": verified_claims,
            "review_count": review_count,
        })
        return AgentReply(
            message, handoff_to="response_writer", handoff_summary=context)

    async def response_writer(
        request: str, _history: tuple[Turn, ...], context: str | None,
    ) -> AgentReply:
        handoff = json.loads(context or "{}")
        claims = handoff.get("verified_claims", [])
        details = "; ".join(claims) if claims else "no findings were verified"
        review_count = handoff.get("review_count", 0)
        review_note = (
            f" {review_count} item(s) still need review." if review_count else "")
        return AgentReply(f"Completed '{request}': {details}.{review_note}")

    return await run_swarm(
        objective,
        {"verifier": verifier, "response_writer": response_writer},
        start_agent="verifier",
    )


async def _prepare_run(state: PipelineState) -> dict[str, Any]:
    pool = state["pool"]
    run_id = state["run_id"]
    await apply_schema(pool)
    row = await pool.fetchrow(load_sql("pipeline/queries/strategy_history.sql"))
    async with create_model_client() as llm:
        strategy = await select_strategy(llm, Signals(
            horizon=0.6, evidence_confidence=0.2, context_utilization=0.1,
            historical_success=smoothed_success(row["ok"], row["bad"])))
        plan = await _build_run_plan(state["objective"], strategy, llm)

    # The hierarchy plans branches; the durable queue preserves them across restarts.
    async with pool.acquire() as conn, conn.transaction():
        if not await conn.fetchval(
                load_sql("pipeline/queries/run_has_tasks.sql"), run_id):
            for item in plan.explorations:
                await queue.enqueue(
                    conn, run_id, "explore", f"explore:{item.strategy}", {
                        "task": state["objective"],
                        "strategy": item.strategy,
                        "task_brief": item.brief,
                        "team_path": list(item.team_path),
                        "loaded_skills": list(plan.loaded_skills),
                        "skill_instructions": plan.skill_instructions,
                        "supervisor_context": plan.supervisor_context,
                    })
        await conn.execute(
            load_sql("common/queries/insert_event.sql"), run_id, "run_started")
    return {"strategy": strategy}


async def _execute_run(state: PipelineState) -> dict[str, Any]:
    pool, run_id = state["pool"], state["run_id"]

    async def planner() -> bool:
        await queue.reap(pool, run_id)
        async with pool.acquire() as conn, conn.transaction():
            done = await conn.fetch(
                load_sql("pipeline/queries/completed_explores.sql"), run_id)
            for task in done:  # idempotency key makes replays harmless
                await queue.enqueue(
                    conn, run_id, "verify", f"verify:{task['task_id']}",
                    {"claim": task["output_data"]["claim"],
                     "evidence": task["output_data"]["evidence"],
                     "question": state["objective"]},
                    depends_on=[task["task_id"]])
            return not await conn.fetchval(
                load_sql("pipeline/queries/run_has_active_tasks.sql"), run_id)

    finished = asyncio.Event()

    async def dispatch() -> None:
        while not finished.is_set():
            await queue.supervise(pool, run_id)
            try:
                await asyncio.wait_for(finished.wait(), 0.5)
            except TimeoutError:
                pass

    async def plan() -> None:
        await plan_loop(pool, run_id, planner, quiet_s=0.5, max_wait_s=5,
                        on_tick=lambda: queue.reap(pool, run_id))
        finished.set()

    async with asyncio.timeout(900):
        async with asyncio.TaskGroup() as group:
            group.create_task(dispatch())
            group.create_task(plan())
    return {}


async def _collect_results(state: PipelineState) -> dict[str, list[dict[str, Any]]]:
    rows = await state["pool"].fetch(
        load_sql("pipeline/queries/select_run_results.sql"), state["run_id"])
    print(f"strategy={state['strategy']}")
    results = [dict(row) for row in rows]
    exploration_outcomes = [
        Outcome(
            strategy=str(row["input_data"].get("strategy", "unknown")),
            ok=row["status"] == "done",
            result=row["output_data"] if row["status"] == "done" else None,
            error=row["output_data"].get("error")
            if row["status"] != "done" else None,
        )
        for row in results
        if row["task_type"] == "explore"
    ]
    ranked_explorations = await rank_outcomes(exploration_outcomes)
    if ranked_explorations:
        print("ranked_explorations=" + ", ".join(
            f"{item.outcome.strategy}:{item.score:.2f}"
            for item in ranked_explorations))
    handoff = await _handoff_user_summary(state["objective"], results)
    for turn in handoff.turns:
        print(f"{turn.agent} to user: {turn.message}")
    return {"results": results}


def _build_pipeline_graph():
    builder = StateGraph(PipelineState)
    builder.add_node("prepare", _prepare_run)
    builder.add_node("execute", _execute_run)
    builder.add_node("collect", _collect_results)
    builder.add_edge(START, "prepare")
    builder.add_edge("prepare", "execute")
    builder.add_edge("execute", "collect")
    builder.add_edge("collect", END)
    return builder.compile()


pipeline_graph = _build_pipeline_graph()


async def run(objective: str, run_id: uuid.UUID | None = None) -> list[dict]:
    """Run or resume the LangGraph workflow using a durable run_id."""
    run_id = run_id or uuid.uuid4()
    print(f"run_id={run_id}", flush=True)
    pool = await create_pool()
    try:
        result = await pipeline_graph.ainvoke({
            "pool": pool,
            "objective": objective,
            "run_id": run_id,
        })
        return result["results"]
    finally:
        await pool.close()


if __name__ == "__main__":
    goal = sys.argv[1] if len(sys.argv) > 1 else "Reduce nightly ETL latency"
    resume = uuid.UUID(sys.argv[2]) if len(sys.argv) > 2 else None
    for result in asyncio.run(run(goal, resume)):
        if result["task_type"] == "verify":
            print(result["status"], result["input_data"]["claim"], result["output_data"])
