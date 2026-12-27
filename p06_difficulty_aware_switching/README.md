# 6. Difficulty-Aware Switching

![Difficulty-Aware Switching](diagram.svg)

**Problem:** fanning out every task wastes money; always using one agent can leave it stuck.

**Pattern:** score difficulty, then choose depth-first (one agent) or breadth-first (Fan-Out).

`TDI = 0.25*H + 0.35*(1-E) + 0.15*C + 0.25*(1-S)`
(H horizon, E evidence confidence, C context use, S historical success; all 0 to 1)

Below 0.3 is depth-first, above 0.7 is breadth-first, and in between the model decides.

## Code
- `pattern.py`: a LangGraph scores validated signals and routes directly for easy/hard cases or to the model for ambiguous cases; includes configurable policy and smoothed success rate.
- `demo.py`: easy, ambiguous and hard cases.

## Workflow

- Validate that each difficulty signal is between 0 and 1.
- Compute the Task Difficulty Index (TDI) from horizon, evidence confidence, context use and historical success.
- Route low scores to depth-first and high scores to breadth-first.
- Ask the model to choose only for scores between the thresholds; default to depth-first if its answer is invalid.

## Run
    python -m p06_difficulty_aware_switching.demo       # requires a configured real model
    python demo.py                                      # also works from this folder
    python demo.py --gateway                            # use configured LLM_TARGET

## Production notes
- Weights and thresholds are illustrative. Calibrate them on your own task outcomes.
- Derive signals from telemetry, not from a model's stated confidence.
- Recalculate after meaningful steps. The combined pipeline scores only once.
