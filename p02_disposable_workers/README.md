# 2. Disposable Workers

![Disposable Workers](diagram.svg)

**Problem:** long-running agents pile up context and start confusing old results with current state.

**Pattern:** each worker takes one task, stores a structured result and exits. The next worker starts fresh.

**Use when** tasks are separable, such as document or paper processing. **Avoid** when steps depend on a lot of shared reasoning.

## Code
- `pattern.py`: the worker's claim/execute/persist lifecycle is a LangGraph workflow. The Postgres queue retains idempotent enqueue, atomic claim with `SKIP LOCKED`, dependencies, leases with heartbeat, fencing and bounded retries; each task still runs in a fresh OS process.
- `demo.py`: three tasks, each in its own process (note the different PIDs).

## Run
    python -m p02_disposable_workers.demo      # needs DATABASE_URL

## Production notes
- Delivery is at least once, so task side effects must be idempotent.
- Call `reap()` periodically to fail tasks that can no longer run.
- Size tasks so that process startup is small next to the work.
