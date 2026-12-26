# 5. Event-Driven Wake

![Event-Driven Wake](diagram.svg)

**Problem:** a planner that loops continuously pays for model calls when nothing has changed.

**Pattern:** the planner sleeps until state changes, reads fresh state, plans, then sleeps again.

## Code
- `pattern.py`: each planning cycle is a LangGraph that reads durable events, invokes the planner, and acknowledges only after success. `LISTEN/NOTIFY`, debounce, polling fallback and the one-planner-per-run lock remain in the outer listener loop.
- `demo.py`: five events, one planner call.

## Workflow

- Insert an event row; `NOTIFY` wakes the listener but is not the durable record.
- Coalesce bursts with a quiet-period debounce capped by a maximum wait.
- Read pending event state and invoke the planner when work is available.
- Acknowledge events only after planning succeeds; polling recovers from missed notifications.

## Run
    python -m p05_event_driven_wake.demo      # needs DATABASE_URL
    python demo.py                            # also works from this folder

## Production notes
- Write the event in the same transaction as the state change.
- Events can be redelivered after a crash, so the planner must be idempotent.
- `LISTEN` needs a session-level connection. A transaction-mode pooler will break it.
