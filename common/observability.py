"""LangSmith tracing and metric metadata helpers."""
from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator, Mapping

from langsmith import trace as langsmith_trace
from langsmith.run_helpers import get_current_run_tree


@contextmanager
def trace_span(
    name: str,
    attributes: Mapping[str, object] | None = None,
) -> Iterator[str]:
    """Record an operation as a nested LangSmith run when tracing is enabled."""
    with langsmith_trace(
        name,
        run_type="chain",
        inputs=dict(attributes or {}),
        project_name=os.getenv("LANGSMITH_PROJECT"),
    ) as run:
        yield str(run.id)
        run.end(outputs={"success": True})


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
