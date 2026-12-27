# 11. Hierarchical Teams

![Hierarchical Teams](diagram.svg)

**Problem:** a single supervisor may have too many specialists and too much coordination to manage directly.

**Pattern:** a top-level supervisor delegates to team supervisors; each team decomposes its work and delegates to specialists.

**Tradeoff:** nested ownership scales organization, but adds latency and makes execution paths harder to debug.

## Code
- `pattern.py`: LangGraph supervisors recursively delegate through nested teams; leaf specialist concurrency is bounded and results retain their team paths.
- `demo.py`: an incident-command supervisor delegates to analysis and operations teams, which each call two specialists.

## Workflow
- The supervisor assigns tasks to child teams or specialists.
- Child teams plan and delegate their own assignments.
- Leaf results return with the full team path for top-level synthesis.

## Run
    python -m p11_hierarchical_teams.demo      # from the repository root
    python demo.py                              # from this folder

## Production notes
- Use hierarchy only when ownership or task decomposition warrants another layer.
- Bound nesting and leaf concurrency; make cancellation and failure propagation explicit.
- Include team paths and correlation IDs in traces so handoffs remain debuggable.
- The pipeline can connect each team branch to the shared model gateway, verified
  claims can be revised with `revise_and_verify()`, and fan-out-style exploration
  branches can be ranked with `rank_outcomes()`.
