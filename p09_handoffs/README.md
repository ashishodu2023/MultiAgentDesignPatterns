# 9. Agent Handoffs

![Agent Handoffs](diagram.svg)

**Problem:** a single agent may not be the right owner for every part of a request.

**Pattern:** an agent answers the user directly or hands control and a concise summary to another agent. The next agent continues the conversation and may hand off again.

**Tradeoff:** specialists can own distinct steps, but the flow is mostly sequential and repeated handoffs add latency.

## Code
- `pattern.py`: a LangGraph routes each turn to its current owner, preserves user-visible messages and bounds handoff loops.
- `demo.py`: Support hands a billing issue to Billing, then resumes the response.

## Workflow
- Start with an agent that can understand the request.
- Return a user-facing message and, when needed, hand off to a named agent with a short summary.
- End when the current agent has answered; there is no central synthesizer.

## Run
    python -m p09_handoffs.demo      # from the repository root
    python demo.py                   # from this folder

## Production notes
- Keep handoff summaries concise and include only the state the next agent needs.
- Make ownership and allowed destinations explicit.
- Bound the number of handoffs and make side effects idempotent.
