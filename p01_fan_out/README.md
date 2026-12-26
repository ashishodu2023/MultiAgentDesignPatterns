# 1. Fan-Out

![Fan-Out](diagram.svg)

**Problem:** one agent follows one line of reasoning and can miss better approaches.

**Pattern:** a coordinator gives the same problem to several isolated agents, each with a different strategy, then collects the results.

**Use when** there are several plausible solutions and missing one is costly. **Skip** for simple tasks, since every branch costs tokens.

## Code
- `pattern.py`: LangGraph dispatches isolated strategy branches; concurrency, per-agent timeout and quorum are bounded. One failure does not cancel the others, and failures are returned.
- `demo.py`: four strategies over gRPC.

## Run
    python -m p01_fan_out.demo      # needs LLM_TARGET (setup: ../README.md)

## Production notes
- Make strategies really different. Identical names are rejected, but similar prompts still waste money.
- Ranking the results is up to you; score on correctness, evidence and reproducibility.
- For multi-host execution, put each branch on a queue (see pattern 2).
