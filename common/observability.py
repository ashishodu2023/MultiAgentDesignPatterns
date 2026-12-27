"""LangSmith tracing and metric metadata helpers."""
from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator, Mapping

from langsmith import agent_address, trace as langsmith_trace
from langsmith.run_helpers import get_current_run_tree
from langsmith.run_trees import RunTree


def _destination() -> dict[str, object]:
    agent_id = os.getenv("LANGSMITH_AGENT_ID")
    environment = os.getenv("LANGSMITH_AGENT_ENVIRONMENT")
    if agent_id or environment:
        if not agent_id or not environment:
            raise ValueError(
                "LANGSMITH_AGENT_ID and LANGSMITH_AGENT_ENVIRONMENT must be set together")
        conflicts = [
            name for name in (
                "LANGSMITH_PROJECT",
                "LANGCHAIN_PROJECT",
                "LANGCHAIN_SESSION",
            )
            if os.getenv(name)
        ]
        if conflicts:
            raise ValueError(
                f"Remove project-based LangSmith settings when using agent addressing: {conflicts}")
        return {"address": agent_address(agent_id, environment)}

    project = os.getenv("LANGSMITH_PROJECT")
    return {"project_name": project} if project else {}


@contextmanager
def trace_span(
    name: str,
    attributes: Mapping[str, object] | None = None,
) -> Iterator[RunTree]:
    """Record an operation as a nested LangSmith run when tracing is enabled."""
    run: RunTree | None = None
    try:
        with langsmith_trace(
            name,
            run_type="chain",
            inputs=dict(attributes or {}),
            **_destination(),
        ) as active_run:
            run = active_run
            yield run
            if run.outputs is None:
                run.end(outputs={"success": True})
    finally:
        if (
            run is not None
            and run.parent_run_id is None
            and run.ls_client is not None
        ):
            run.client.flush()


def metric(
    name: str,
    value: float,
    labels: Mapping[str, object] | None = None,
) -> None:
    """Attach a numeric metric to the active LangSmith run's metadata."""
    run = get_current_run_tree()
    if run is None:
        return
    metric_name = name
    if labels:
        metric_name += "{" + ",".join(
            f"{key}={value}" for key, value in sorted(labels.items())
        ) + "}"
    run.add_metadata({f"metric.{metric_name}": float(value)})
