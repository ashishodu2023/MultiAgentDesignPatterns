# 1. Fan-Out

![Fan-Out](diagram.svg)

**Problem:** one agent follows one line of reasoning and can miss better approaches.

**Pattern:** a coordinator gives the same problem to several isolated agents, each with a different strategy, then collects the results.

**Use when** there are several plausible solutions and missing one is costly. **Skip** for simple tasks, since every branch costs tokens.

## Code
- `pattern.py`: LangGraph dispatches isolated strategy branches; concurrency, per-agent timeout and quorum are bounded. One failure does not cancel the others, and failures are returned.
- `demo.py`: all configured strategies run through LangGraph's bounded fan-out; outputs are simulated and no model gateway is needed.

## Strategies

Each strategy explores the same task from a different angle:

- **optimization-based** — improve the current approach.
- **alternative-algorithm** — try a fundamentally different method.
- **literature-based** — look for established techniques or prior examples.
- **counterexample-analysis** — find edge cases or assumptions that could break a proposal.
- **incremental-processing** — process only new or changed data.
- **data-reduction** — filter or reduce data moved through the pipeline.
- **parallelism-and-skew** — tune concurrency and address uneven workloads.
- **io-optimization** — improve reads, writes, formats, or compression.
- **caching-and-materialization** — reuse saved intermediate results.
- **reliability-and-recovery** — improve retries, idempotency, and recovery.
- **cost-aware-redesign** — reduce resource cost while preserving requirements.

These are strategy labels, not separate algorithms. The demo simulates their outputs; real agents should use each label to guide distinct analysis.

## Run
    python -m p01_fan_out.demo      # from the repository root
    python demo.py                  # from this folder

## Production notes
- Make strategies really different. Identical names are rejected, but similar prompts still waste money.
- `rank_outcomes()` ranks successful branches first and supports a custom async
  evaluator. Score on correctness, evidence and reproducibility.
- For multi-host execution, put each branch on a queue (see pattern 2).
