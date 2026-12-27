"""Entry point of a disposable worker: python -m pipeline.worker RUN_ID"""
from __future__ import annotations

import asyncio
import sys
import uuid
from typing import Any

from common.db import create_pool
from common.llm import create_model_client
from p02_disposable_workers import pattern as queue
from p03_cross_agent_verification import pattern as verification
from p04_external_state_store import pattern as store
from p07_episodic_memory import pattern as memory


def _exploration_prompt(
    data: dict[str, Any], lessons: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "objective": data["task"],
        "task": data.get("task_brief", data["task"]),
        "strategy": data["strategy"],
        "team_path": data.get("team_path", []),
        "loaded_skills": data.get("loaded_skills", []),
        "skill_instructions": data.get("skill_instructions", ""),
        "supervisor_context": data.get("supervisor_context", ""),
        "lessons": lessons,
    }


async def main(run_id: uuid.UUID) -> None:
    pool = await create_pool()
    try:
        async with create_model_client() as llm:
            async def handle(task) -> dict[str, Any]:
                data, agent = task["input_data"], str(task["task_id"])
                try:
                    if task["task_type"] == "explore":
                        found = await llm.complete("explore", {
                            **_exploration_prompt(
                                data, await memory.recall(pool, "explore")),
                        }, request_id=f"{agent}:{task['attempts']}")
                        await memory.record(
                            pool, "explore", data["strategy"], "success")
                        return found

                    async def revise_claim(claim, verdict):
                        reply = await llm.complete("revise", {
                            "claim": claim,
                            "issues": verdict.issues,
                            "evidence": data["evidence"],
                        })
                        revised = reply.get("claim")
                        if not isinstance(revised, str) or not revised.strip():
                            raise ValueError("model returned no revised claim")
                        return revised

                    revision = await verification.revise_and_verify(
                        llm, data["claim"], data["evidence"],
                        revise_claim, max_revisions=2,
                        question=data.get("question"),
                        expected_output=data.get("expected_output"))
                    verdict = revision.verdict
                    async with pool.acquire() as conn, conn.transaction():
                        claim = await store.upsert(
                            conn, "claim", store.entity_key(data["claim"]),
                            {"text": data["claim"], "verdict": verdict.status}, agent)
                        for item in data["evidence"]:
                            evidence = await store.upsert(
                                conn, "evidence", store.entity_key(item),
                                {"text": item}, agent)
                            await store.link(conn, claim, evidence, "supported_by")
                    return {
                        "verdict": verdict.status,
                        "issues": verdict.issues,
                        "metrics": verdict.metrics,
                    }
                except Exception as exc:
                    reason = f"{type(exc).__name__}: {exc}"[:500]
                    try:
                        lesson = await llm.complete("reflect", {"error": reason})
                    except Exception:
                        lesson = {}
                    await memory.record(
                        pool, task["task_type"], str(data.get("strategy", "verify")),
                        "failure", reason, lesson.get("suggested_alternative"))
                    raise

            await queue.run_one(pool, run_id, handle)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main(uuid.UUID(sys.argv[1])))
