"""Needs DATABASE_URL, LLM_TARGET and a running mock server. python -m tests.test_patterns"""
import asyncio
import uuid

from common.db import apply_schema, create_pool
from common.llm import LLMClient
from p01_fan_out import pattern as p1_fan_out
from p02_disposable_workers import pattern as q
from p03_cross_agent_verification import pattern as v
from p04_external_state_store import pattern as s
from p05_event_driven_wake import pattern as w
from p06_difficulty_aware_switching import pattern as d
from p07_episodic_memory import pattern as m
from pipeline.pipeline import run


async def main() -> None:
    pool = await create_pool()
    await apply_schema(pool)
    await apply_schema(pool)  # idempotent

    async def explore(task, strategy):
        if strategy == "b":
            raise ValueError("boom")
        if strategy == "c":
            await asyncio.sleep(1)
        return {}
    out = await p1_fan_out.fan_out("t", explore, ("a", "b", "c"), timeout_s=0.1)
    assert [o.ok for o in out] == [True, False, False]
    print("ok 1 fan-out")

    rid = uuid.uuid4()
    async with pool.acquire() as c:
        first = await q.enqueue(c, rid, "x", "k", {})
        assert first == await q.enqueue(c, rid, "x", "k", {})
        await q.enqueue(c, rid, "x", "child", {}, [first])
    a = await q.claim(pool, rid, "w1")
    assert a["task_id"] == first and await q.claim(pool, rid, "w2") is None
    await pool.execute("UPDATE agent_tasks SET lease_expires_at = now() - interval '1s' "
                       "WHERE task_id = $1", first)
    b = await q.claim(pool, rid, "w2")
    await q._finish(pool, a, "w1", {"stale": True}, None)  # fenced off
    await q._finish(pool, b, "w2", {"ok": True}, None)
    assert await pool.fetchval("SELECT output_data FROM agent_tasks WHERE task_id=$1",
                               first) == {"ok": True}
    assert (await q.claim(pool, rid, "w3"))["idempotency_key"].endswith("child")
    print("ok 2 queue: idempotency, dependencies, lease reclaim, fencing")

    async with LLMClient() as llm:
        assert (await v.verify(llm, "c", ["e"])).status == "verified"
        assert (await v.verify(llm, "c", [])).status == "rejected"
        bad = [{"content": "x", "sha256": "0"}]
        assert (await v.verify(llm, "c", ["e"], bad)).status == "rejected"
        assert (await v.verify(llm, "c", ["e"], checks=[["false"]])).status == "rejected"
        print("ok 3 verification")

        async with pool.acquire() as c:
            x = await s.upsert(c, "paper", s.entity_key("DOI:1 "), {"a": 1}, "t")
            y = await s.upsert(c, "paper", s.entity_key("doi:1"), {"b": 2}, "t")
            assert x == y
            await s.link(c, x, y, "self")
            await s.link(c, x, y, "self")
        rows = await s.neighbors(pool, x)
        assert len(rows) == 1 and rows[0]["data"] == {"a": 1, "b": 2}
        print("ok 4 state store")

        rid, calls = uuid.uuid4(), []
        async def planner():
            calls.append(1)
            return True
        for _ in range(5):
            await pool.execute("INSERT INTO agent_events (run_id,event_type) VALUES ($1,'e')", rid)
        await asyncio.wait_for(w.plan_loop(pool, rid, planner), 5)
        assert len(calls) == 1
        print("ok 5 event wake: five events, one planner call")

        easy, hard = d.Signals(0, 1, 0, 1), d.Signals(1, 0, 1, 0)
        assert await d.select_strategy(llm, easy) == "depth_first"
        assert await d.select_strategy(llm, hard) == "breadth_first"
        assert d.tdi(hard) == 1.0
        print("ok 6 difficulty switching")

    kind = f"test-{uuid.uuid4()}"
    await m.record(pool, kind, "page=2", "failure", "bad param", "use cursor")
    await m.record(pool, kind, "page=2", "failure", "bad param", "use cursor")
    lessons = await m.recall(pool, kind)
    assert len(lessons) == 1 and lessons[0]["seen_count"] == 2
    print("ok 7 episodic memory")

    result = await run("test objective")
    assert result and all(r["status"] == "done" for r in result), result
    assert sum(r["task_type"] == "verify" for r in result) == \
        sum(r["task_type"] == "explore" for r in result)
    print(f"ok pipeline: {len(result)} tasks done")
    await pool.close()


asyncio.run(main())
