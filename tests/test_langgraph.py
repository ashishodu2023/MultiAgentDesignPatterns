import unittest
import uuid
from unittest.mock import AsyncMock, patch

from common.db import create_pool
from p02_disposable_workers.pattern import enqueue, run_one
from p01_fan_out.pattern import fan_out
from p03_cross_agent_verification.pattern import sha256, verify
from p04_external_state_store.pattern import link, neighbors, upsert
from p05_event_driven_wake.pattern import plan_cycle_graph
from p06_difficulty_aware_switching.pattern import Signals, select_strategy
from p07_episodic_memory.pattern import recall, record


class FakeLLM:
    def __init__(self, reply):
        self.reply = reply
        self.calls = 0
        self.last_request = None

    async def complete(self, role, payload):
        self.calls += 1
        self.last_request = (role, payload)
        return self.reply


class FakePool:
    def __init__(self):
        self.calls = []

    async def fetchrow(self, *args):
        self.calls.append(("fetchrow", args))
        return None

    async def fetchval(self, *args):
        self.calls.append(("fetchval", args))
        return None

    async def fetch(self, *args):
        self.calls.append(("fetch", args))
        return []

    async def execute(self, *args):
        self.calls.append(("execute", args))


class FakeConnection:
    def __init__(self):
        self.calls = []

    async def fetchval(self, *args):
        self.calls.append(("fetchval", args))
        return uuid.UUID(int=1)

    async def execute(self, *args):
        self.calls.append(("execute", args))


class FakeTaskConnection:
    def __init__(self, missing_dependencies):
        self.missing_dependencies = missing_dependencies
        self.calls = []

    async def fetchval(self, query, *args):
        self.calls.append((query, args))
        if len(self.calls) == 1:
            return self.missing_dependencies
        return uuid.UUID(int=7)


class LangGraphPatternTests(unittest.IsolatedAsyncioTestCase):
    async def test_pool_uses_configured_database_schema(self):
        with patch.dict("os.environ", {
            "DATABASE_URL": "postgresql://user:password@localhost/langgraph_memory",
            "DATABASE_SCHEMA": "multiagentdesignpatterns",
        }):
            with patch("common.db.asyncpg.create_pool", new_callable=AsyncMock) as create:
                await create_pool()

        self.assertEqual(
            create.await_args.kwargs["server_settings"]["search_path"],
            '"multiagentdesignpatterns"',
        )

    async def test_fan_out_keeps_failures_as_branch_results(self):
        requests = []

        async def explore(task, strategy):
            requests.append((task, strategy))
            if strategy == "failing":
                raise ValueError("unavailable")
            return {"task": task}

        outcomes = await fan_out("goal", explore, ("ok", "failing"))

        self.assertEqual([outcome.ok for outcome in outcomes], [True, False])
        self.assertEqual(requests, [("goal", "ok"), ("goal", "failing")])
        self.assertEqual(outcomes[0].result, {"task": "goal"})
        self.assertIn("ValueError", outcomes[1].error)

    async def test_fan_out_enforces_success_quorum(self):
        async def explore(task, strategy):
            raise RuntimeError(f"no result for {task} via {strategy}")

        with self.assertRaisesRegex(RuntimeError, "quorum not met"):
            await fan_out("goal", explore, ("one",), min_success=1)

    async def test_verification_rejects_bad_artifact_before_model_call(self):
        llm = FakeLLM({"supported": True, "issues": []})
        artifact = {"content": "changed", "sha256": sha256("original")}

        verdict = await verify(llm, "claim", ["evidence"], [artifact])

        self.assertEqual(verdict.status, "rejected")
        self.assertEqual(llm.calls, 0)

    async def test_strategy_graph_routes_easy_and_ambiguous_tasks(self):
        llm = FakeLLM({"strategy": "breadth_first"})

        easy = await select_strategy(llm, Signals(0.1, 0.9, 0.1, 0.9))
        ambiguous = await select_strategy(llm, Signals(0.5, 0.5, 0.5, 0.5))

        self.assertEqual(easy, "depth_first")
        self.assertEqual(ambiguous, "breadth_first")
        self.assertEqual(llm.calls, 1)

    async def test_worker_graph_stops_when_no_queue_task_is_ready(self):
        async def handler(task):
            self.fail(f"handler must not run without a claimed task: {task}")

        self.assertFalse(await run_one(FakePool(), uuid.uuid4(), handler))

    async def test_enqueue_rejects_missing_or_cross_run_dependencies(self):
        connection = FakeTaskConnection(missing_dependencies=1)

        with self.assertRaisesRegex(ValueError, "same run"):
            await enqueue(connection, uuid.uuid4(), "child", "key", {},
                           depends_on=[uuid.uuid4()])

        self.assertEqual(len(connection.calls), 1)

    async def test_enqueue_accepts_an_existing_same_run_dependency(self):
        connection = FakeTaskConnection(missing_dependencies=0)
        run_id = uuid.uuid4()
        dependency = uuid.uuid4()

        task_id = await enqueue(
            connection, run_id, "child", "key", {}, depends_on=[dependency])

        self.assertEqual(task_id, uuid.UUID(int=7))
        self.assertEqual(len(connection.calls), 2)
        self.assertEqual(connection.calls[0][1], (run_id, [dependency]))
        self.assertEqual(connection.calls[1][1][-1], [dependency])

    async def test_external_store_graph_routes_operations(self):
        connection = FakeConnection()
        entity_id = await upsert(connection, "claim", "key", {"value": 1}, "agent")
        await link(connection, entity_id, entity_id, "related")
        rows = await neighbors(FakePool(), entity_id)

        self.assertEqual(entity_id, uuid.UUID(int=1))
        self.assertEqual(len(connection.calls), 2)
        self.assertEqual(rows, [])

    async def test_event_cycle_graph_ticks_when_no_events_are_pending(self):
        ticks = []

        async def planner():
            self.fail("planner must wait for an event")

        async def on_tick():
            ticks.append(True)

        state = await plan_cycle_graph.ainvoke({
            "pool": FakePool(),
            "run_id": uuid.uuid4(),
            "planner": planner,
            "on_tick": on_tick,
        })

        self.assertEqual(ticks, [True])
        self.assertFalse(state.get("finished", False))

    async def test_memory_graph_routes_record_and_recall(self):
        pool = FakePool()
        await record(pool, "extract", "approach", "failure")
        lessons = await recall(pool, "extract")

        self.assertEqual([call[0] for call in pool.calls], ["execute", "fetch"])
        self.assertEqual(lessons, [])


if __name__ == "__main__":
    unittest.main()
