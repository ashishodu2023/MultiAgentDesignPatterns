# 3. Cross-Agent Verification

![Cross-Agent Verification](diagram.svg)

**Problem:** an agent reviewing its own work tends to repeat its own assumptions.

**Pattern:** a separate verifier gets the claim, evidence and artifacts, without the producer's reasoning.

**Use when** correctness matters: code, numbers, research claims, security findings.

## Code
- `pattern.py`: a LangGraph runs artifact hash and test-command checks before conditionally invoking the model judge. Returns `verified`, `rejected` or `needs_review`, and fails closed.
- `demo.py`: one verified case and two rejections.

## Workflow

- Require a non-empty claim and evidence.
- Check artifact hashes and run configured test commands.
- Reject immediately if any deterministic check fails.
- Otherwise ask the separate model judge and return `verified` or `needs_review`.

## Run
    python -m p03_cross_agent_verification.demo      # needs LLM_TARGET
    python demo.py --mock                            # from this folder; local mock, no gateway required

## Production notes
- A model saying "verified" is not proof. Prefer tests and recomputation.
- `run_check` is not a sandbox. Run generated code in an isolated container.
- A different model can reduce shared mistakes but does not guarantee independence.
