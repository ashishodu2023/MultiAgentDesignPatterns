# 4. External State Store

![External State Store](diagram.svg)

**Problem:** a context window is temporary. It gets truncated, is lost on restart and is not shared between agents.

**Pattern:** keep facts and progress in a database. The model proposes; application code enforces integrity.

## Code
- `pattern.py`: LangGraph routes upserts, idempotent links and bounded neighbor reads to database-backed nodes. The database remains the source of truth.
- `demo.py`: the same paper reported twice becomes one row.

## Workflow

- Build a stable entity key from an external identifier.
- Upsert the entity; merge new JSON data into the existing row on a duplicate key.
- Add relationships idempotently.
- Read a bounded set of neighboring entities when more context is needed.

## Run
    python -m p04_external_state_store.demo      # needs DATABASE_URL
    python demo.py                               # also works from this folder

## Production notes
- Build keys from stable identifiers (DOI, URL, resource ID), not model-written descriptions.
- Case-folding suits DOIs but not case-sensitive URL paths or IDs; adjust `common/keys.py` for those.
- Upsert merges JSON, so the newest value wins. Keep a history table if you need an audit trail.
- Add access control and never store secrets in agent-readable rows.
