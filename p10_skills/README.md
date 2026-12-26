# 10. Skills

![Skills](diagram.svg)

**Problem:** loading every procedure into every request wastes context and makes relevant instructions harder to find.

**Pattern:** one agent selects and loads skill instructions only when a task needs them. Loaded instructions stay in the session context for later turns.

**Tradeoff:** on-demand loading keeps the initial context small, but the session context grows as more skills are loaded.

## Code
- `pattern.py`: a LangGraph selects skills by trigger, loads each once and carries instructions across turns.
- `demo.py`: an incident skill and a release-notes skill load on separate turns; output is deterministic and needs no model gateway.

## Workflow
- Match the request to skill descriptions/triggers.
- Append instructions for newly selected skills.
- Respond with the accumulated instruction context and retain it for the next turn.

## Run
    python -m p10_skills.demo      # from the repository root
    python demo.py                 # from this folder

## Production notes
- Treat skill files as trusted configuration and user-provided content as untrusted data.
- Keep skill selection explicit and inspectable; trigger matching here is only a demo.
- Bound or summarize long-lived context when sessions accumulate many skills.
