# 8. Supervisor Subagents

![Supervisor Subagents](diagram.svg)

**Problem:** one agent may lack the focused expertise or independent perspective needed for a complex task.

**Pattern:** a supervisor calls specialist agents as tools, giving each a narrow task and isolated context, then combines their findings.

**Tradeoff:** isolation reduces irrelevant context, but each specialist can add a model call and coordination cost.

## Code
- `pattern.py`: LangGraph fans assignments out to bounded specialist calls, then synthesizes their results.
- `demo.py`: deterministic specialist functions illustrate the flow without a model gateway.

## Workflow
- The supervisor creates focused assignments.
- Each specialist receives only its assigned task.
- The supervisor collects and combines the findings.

## Run
    python -m p08_supervisor_subagents.demo      # from the repository root
    python demo.py                               # from this folder

## Production notes
- Delegate only work that benefits from distinct expertise or context.
- Keep specialist inputs narrow and pass evidence, not the supervisor's entire transcript.
- Validate specialist outputs before treating them as facts.
