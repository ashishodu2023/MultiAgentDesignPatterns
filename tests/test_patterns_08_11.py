"""Focused tests for patterns 8 through 11."""
from __future__ import annotations

import unittest

from p08_supervisor_subagents.pattern import (
    Assignment as SubagentAssignment,
    Specialist as Subagent,
    ask_supervisor,
)
from p09_handoffs.pattern import AgentReply, Turn, run_swarm
from p10_skills.pattern import Skill, SkillSession, run_turn
from p11_hierarchical_teams.pattern import (
    Assignment as TeamAssignment,
    Specialist,
    Team,
    run_team,
)


class Pattern08Tests(unittest.IsolatedAsyncioTestCase):
    async def test_supervisor_dispatches_narrow_tasks_and_synthesizes(self) -> None:
        async def summarize(task: str) -> str:
            return f"summary for {task}"

        async def risks(task: str) -> str:
            return f"risks for {task}"

        result = await ask_supervisor(
            "release plan",
            (Subagent("summary", summarize), Subagent("risks", risks)),
            (
                SubagentAssignment("summary", "summarize changes"),
                SubagentAssignment("risks", "find rollback risks"),
            ),
        )
        self.assertEqual(len(result.findings), 2)
        self.assertIn("risks for find rollback risks", result.answer)


class Pattern09Tests(unittest.IsolatedAsyncioTestCase):
    async def test_handoffs_are_sequential_and_user_visible(self) -> None:
        async def first(
            _request: str, _history: tuple[Turn, ...], _context: str | None,
        ) -> AgentReply:
            return AgentReply("I am checking with the specialist.", "second", "issue")

        async def second(
            _request: str, history: tuple[Turn, ...], context: str | None,
        ) -> AgentReply:
            self.assertEqual(context, "issue")
            self.assertEqual(history[0].agent, "first")
            return AgentReply("Here is the answer.")

        result = await run_swarm(
            "question", {"first": first, "second": second}, start_agent="first")
        self.assertEqual([turn.agent for turn in result.turns], ["first", "second"])
        self.assertEqual(result.answer, "Here is the answer.")
        self.assertEqual(result.handoffs, 1)


class Pattern10Tests(unittest.IsolatedAsyncioTestCase):
    async def test_skills_load_on_demand_and_remain_in_session(self) -> None:
        skills = (
            Skill("incident", "Incident workflow", ("incident",), "verify impact"),
            Skill("release", "Release workflow", ("release",), "group changes"),
        )

        async def respond(_request: str, _context: str, loaded: tuple[str, ...]) -> str:
            return ",".join(loaded)

        first = await run_turn("triage incident", skills, respond)
        self.assertEqual(first.loaded_now, ("incident",))
        second = await run_turn(
            "draft release notes", skills, respond, first.session)
        self.assertEqual(second.loaded_now, ("release",))
        self.assertEqual(second.session.loaded_skills, ("incident", "release"))
        self.assertGreater(
            len(second.session.instruction_context),
            len(first.session.instruction_context),
        )


class Pattern11Tests(unittest.IsolatedAsyncioTestCase):
    async def test_nested_teams_preserve_leaf_paths(self) -> None:
        async def leaf(task: str) -> str:
            return f"done: {task}"

        child = Team(
            "child",
            {"worker": Specialist("worker", leaf)},
            lambda _task: (TeamAssignment("worker", "inspect logs"),),
        )
        root = Team(
            "root",
            {"child": child},
            lambda _task: (TeamAssignment("child", "investigate"),),
        )
        report = await run_team(root, "incident")
        self.assertEqual(len(report.findings), 1)
        self.assertEqual(report.findings[0].path, ("root", "child", "worker"))

    async def test_hierarchy_depth_is_bounded(self) -> None:
        async def leaf(_task: str) -> str:
            return "done"

        child = Team(
            "child",
            {"worker": Specialist("worker", leaf)},
            lambda _task: (TeamAssignment("worker", "inspect"),),
        )
        root = Team(
            "root",
            {"child": child},
            lambda _task: (TeamAssignment("child", "delegate"),),
        )
        with self.assertRaisesRegex(RuntimeError, "max_depth"):
            await run_team(root, "incident", max_depth=0)


if __name__ == "__main__":
    unittest.main()
