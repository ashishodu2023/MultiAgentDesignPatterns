# Seven agentic design patterns

| Folder | Pattern | Needs |
|---|---|---|
| [p01_fan_out](p01_fan_out/README.md) | Fan-Out | model gateway |
| [p02_disposable_workers](p02_disposable_workers/README.md) | Disposable Workers | Postgres |
| [p03_cross_agent_verification](p03_cross_agent_verification/README.md) | Cross-Agent Verification | model gateway |
| [p04_external_state_store](p04_external_state_store/README.md) | External State Store | Postgres |
| [p05_event_driven_wake](p05_event_driven_wake/README.md) | Event-Driven Wake | Postgres |
| [p06_difficulty_aware_switching](p06_difficulty_aware_switching/README.md) | Difficulty-Aware Switching | model gateway |
| [p07_episodic_memory](p07_episodic_memory/README.md) | Episodic Memory | Postgres |

`common/` holds the gRPC client, database pool, schema and mock model server.
Each pattern is expressed as a LangGraph workflow; `pipeline/` composes the
patterns into one resumable workflow ([diagram](pipeline/diagram.svg)). Postgres
continues to provide durable task, event and memory state.

## Setup (Python 3.11+, PostgreSQL 14+)

Run every command from this top folder.

    python -m pip install -r requirements.txt

    # production: verified TLS on both connections
    export DATABASE_URL=postgresql://USER@HOST/DB?sslmode=verify-full
    export LLM_TARGET=your-gateway:443     # LLM_CA_FILE for a private CA

    # local testing only: mock model, no TLS, throwaway database
    export LLM_TARGET=127.0.0.1:50051 LLM_INSECURE=1
    python -m common.mock_server &

The gRPC stubs in `common/` are generated. To rebuild them after editing the proto:

    python -m grpc_tools.protoc -Iproto --python_out=common --grpc_python_out=common proto/agent.proto
    sed -i.bak 's/^import agent_pb2 as/from . import agent_pb2 as/' common/agent_pb2_grpc.py

## Test and run everything

    python -m unittest tests.test_langgraph
    python -m tests.test_patterns
    python -m pipeline.pipeline "Reduce nightly ETL latency"
    # resume after a crash: pipeline "same objective" RUN_ID

## Not included
A real model, gateway authentication, a code-execution sandbox, tracing and metrics,
a revise loop for rejected claims, and ranking of fan-out results.

## Gaps in the source article, and what the code does instead
- Task claim: add leases, fencing and a dependency check so crashed tasks are not stuck.
- Events: NOTIFY is not durable, so events are also stored as rows.
- Debounce: a maximum wait stops a steady event stream from starving the planner.
- Episodic memory: rank by outcome, repeat count and recency, not an unmaintained score.
- Relationships: a composite primary key stops retries duplicating links.
