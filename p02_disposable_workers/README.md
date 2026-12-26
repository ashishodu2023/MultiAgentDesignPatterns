# 2. Disposable Workers

![Disposable Workers](diagram.svg)

**Problem:** long-running agents pile up context and start confusing old results with current state.

**Pattern:** each worker takes one task, stores a structured result and exits. The next worker starts fresh.

**Use when** tasks are separable, such as document or paper processing. **Avoid** when steps depend on a lot of shared reasoning.

## Code
- `pattern.py`: the worker's claim/execute/persist lifecycle is a LangGraph workflow. The Postgres queue retains idempotent enqueue, atomic claim with `SKIP LOCKED`, same-run dependency validation, leases with heartbeat, fencing and bounded retries; each task still runs in a fresh OS process.
- `demo.py`: by default, three simulated tasks in separate processes without Postgres; `--postgres` runs the durable queue demo.

## Workflow

- Enqueue a task idempotently and validate that its dependencies exist in the same run.
- Claim only a ready task; increment its attempt number and start a lease.
- Execute one task in a fresh worker process while renewing the lease.
- Persist results only if the worker still owns the current attempt; retry failures within the attempt limit.
- Reap expired tasks that exhausted retries and tasks blocked by failed dependencies.

## Run
    python -m p02_disposable_workers.demo      # local process demo; no database required
    python demo.py                             # same, from this folder
    python demo.py --postgres                  # durable queue; configure root .env first

## Production notes
- Delivery is at least once, so task side effects must be idempotent.
- Call `reap()` periodically to fail tasks that can no longer run.
- Size tasks so that process startup is small next to the work.
