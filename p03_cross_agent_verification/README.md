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
    python demo.py                                     # from this folder; requires a real provider

## Production notes
- A model saying "verified" is not proof. Prefer tests and recomputation.
- Use `run_python_check()` for bounded generated-code checks. Set
  `SANDBOX_DOCKER_IMAGE` for container isolation; by default it uses an
  isolated temporary directory and process.
- Use `revise_and_verify()` to ask the producer to revise rejected or
  `needs_review` claims, with a bounded revision count.
- Set `DEEPEVAL_ENABLED=1` to add Deepeval Faithfulness and Hallucination
  evaluations. Answer Relevancy runs when `question` is supplied, and G-Eval
  Answer Correctness runs when `expected_output` is supplied.
- A different model can reduce shared mistakes but does not guarantee independence.
