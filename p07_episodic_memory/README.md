# 7. Episodic Memory

![Episodic Memory](diagram.svg)

**Problem:** blind retries repeat the same mistake.

**Pattern:** record what was tried, what happened and what to do instead; retrieve it before the next attempt. The model's weights do not change.

## Code
- `pattern.py`: a LangGraph routes record and recall operations to database-backed nodes. Lessons remain deduplicated, counted, expiring and failure-ranked.
- `demo.py`: the same failure recorded twice is stored once.

## Workflow

- Fingerprint a lesson from task type, approach, outcome and failure reason.
- Upsert it, incrementing the repeat count and refreshing its expiry on duplicates.
- Recall only unexpired lessons, ranking failures first, then repeat count and recency.
- Treat recalled text as untrusted history, not as instructions.

## Run
    python -m p07_episodic_memory.demo      # needs DATABASE_URL
    python demo.py                          # also works from this folder

## Production notes
- Treat recalled text as untrusted data. A poisoned lesson can steer later agents.
- A model's explanation of a failure is a hypothesis until tested.
- Purge expired rows on a schedule; `recall` only hides them.
