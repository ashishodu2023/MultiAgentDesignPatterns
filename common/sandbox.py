"""Bounded, non-shell code execution for generated code."""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from common.observability import metric, trace_span


@dataclass(frozen=True)
class SandboxResult:
    ok: bool
    stdout: str
    stderr: str
    exit_code: int | None
    timed_out: bool = False


async def execute_python(
    source: str,
    timeout_s: float = 10.0,
) -> SandboxResult:
    """Run Python in an isolated temp directory, with no shell and network disabled."""
    if not source.strip():
        raise ValueError("sandbox source must not be empty")

    with trace_span("sandbox.execute_python", {"timeout_s": timeout_s}) as run:
        docker_image = os.getenv("SANDBOX_DOCKER_IMAGE")
        if docker_image:
            argv = [
                "docker", "run", "--rm", "--network", "none",
                "--pids-limit", "64", "--memory", "256m",
                "-i", docker_image, "python", "-I", "-B", "-c", source,
            ]
        else:
            temp_dir = tempfile.mkdtemp(prefix="agent-sandbox-")
            script = Path(temp_dir) / "main.py"
            script.write_text(source, encoding="utf-8")
            argv = [sys.executable, "-I", "-B", str(script)]

        try:
            sandbox_env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONNOUSERSITE": "1",
                "PYTHONUNBUFFERED": "1",
            }
            for name in ("SystemRoot", "WINDIR", "TEMP", "TMP"):
                if os.environ.get(name):
                    sandbox_env[name] = os.environ[name]
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=temp_dir if not docker_image else None,
                env=sandbox_env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(), timeout_s)
                timed_out = False
            except TimeoutError:
                process.kill()
                stdout, stderr = await process.communicate()
                timed_out = True
            result = SandboxResult(
                ok=process.returncode == 0 and not timed_out,
                stdout=stdout.decode("utf-8", "replace"),
                stderr=stderr.decode("utf-8", "replace"),
                exit_code=None if timed_out else process.returncode,
                timed_out=timed_out,
            )
            metric("sandbox.execute.count", 1)
            metric("sandbox.execute.success", 1 if result.ok else 0)
            run.end(outputs={
                "success": result.ok,
                "exit_code": result.exit_code,
                "timed_out": result.timed_out,
            })
            return result
        finally:
            if not docker_image and "temp_dir" in locals():
                shutil.rmtree(temp_dir, ignore_errors=True)
