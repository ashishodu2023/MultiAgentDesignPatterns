# Eleven agentic design patterns

| Folder | Pattern | Needs |
|---|---|---|
| [p01_fan_out](p01_fan_out/README.md) | Fan-Out | model gateway |
| [p02_disposable_workers](p02_disposable_workers/README.md) | Disposable Workers | Postgres |
| [p03_cross_agent_verification](p03_cross_agent_verification/README.md) | Cross-Agent Verification | model gateway |
| [p04_external_state_store](p04_external_state_store/README.md) | External State Store | Postgres |
| [p05_event_driven_wake](p05_event_driven_wake/README.md) | Event-Driven Wake | Postgres |
| [p06_difficulty_aware_switching](p06_difficulty_aware_switching/README.md) | Difficulty-Aware Switching | model gateway |
| [p07_episodic_memory](p07_episodic_memory/README.md) | Episodic Memory | Postgres |
| [p08_supervisor_subagents](p08_supervisor_subagents/README.md) | Supervisor Subagents | gateway in pipeline; local demo |
| [p09_handoffs](p09_handoffs/README.md) | Agent Handoffs | local demo |
| [p10_skills](p10_skills/README.md) | Skills | local demo |
| [p11_hierarchical_teams](p11_hierarchical_teams/README.md) | Hierarchical Teams | local demo |

## Design pattern diagrams

### 1. Fan-Out
![Fan-Out diagram](p01_fan_out/diagram.svg)

### 2. Disposable Workers
![Disposable Workers diagram](p02_disposable_workers/diagram.svg)

### 3. Cross-Agent Verification
![Cross-Agent Verification diagram](p03_cross_agent_verification/diagram.svg)

### 4. External State Store
![External State Store diagram](p04_external_state_store/diagram.svg)

### 5. Event-Driven Wake
![Event-Driven Wake diagram](p05_event_driven_wake/diagram.svg)

### 6. Difficulty-Aware Switching
![Difficulty-Aware Switching diagram](p06_difficulty_aware_switching/diagram.svg)

### 7. Episodic Memory
![Episodic Memory diagram](p07_episodic_memory/diagram.svg)

### 8. Supervisor Subagents
![Supervisor Subagents diagram](p08_supervisor_subagents/diagram.svg)

### 9. Agent Handoffs
![Agent Handoffs diagram](p09_handoffs/diagram.svg)

### 10. Skills
![Skills diagram](p10_skills/diagram.svg)

### 11. Hierarchical Teams
![Hierarchical Teams diagram](p11_hierarchical_teams/diagram.svg)

### Combined pipeline
![Combined pipeline diagram](pipeline/diagram.svg)

`common/` holds the gRPC client, database pool, schema and mock model server.
The resumable `pipeline/` workflow composes all eleven patterns across its
coordinator and disposable worker ([diagram](pipeline/diagram.svg)); verification,
external-state persistence and episodic memory run in `pipeline/worker.py`.
Difficulty-aware switching selects the breadth of work; on-demand skills and
supervisor subagents enrich planning; hierarchical teams turn the plan into
durable exploration tasks. Disposable workers execute them, event-driven wake
schedules verification, cross-agent verification checks findings, and the
external store and episodic memory preserve results. A verifier-to-writer
handoff delivers the final user-facing summary. The supervisor adds two
planning calls per run. Postgres remains the source of durable task, event and
memory state.

## Setup (Python 3.11+, PostgreSQL 14+)

Run every command from this top folder.

    python -m pip install -r requirements.txt

    # production: verified TLS on both connections
    export DATABASE_URL=postgresql://USER@HOST/DB?sslmode=verify-full
    export LLM_TARGET=your-gateway:443     # LLM_CA_FILE for a private CA

    # local testing only: mock model, no TLS, throwaway database
    export LLM_TARGET=127.0.0.1:50051 LLM_INSECURE=1
    python -m common.mock_server &

For the local Windows PostgreSQL setup, keep connection settings in `.env`
(the file is ignored by Git). On first setup, copy the example and edit the
username and URL-encoded password:

    Copy-Item .env.example .env
    notepad .env
    python -m p02_disposable_workers.demo --postgres

`.env` sets `DATABASE_URL` to database `langgraph_memory` and
`DATABASE_SCHEMA` to `multiagentdesignpatterns`. The schema is created by
`apply_schema()` if it does not exist. The connecting role needs permission to
create schemas and tables in the database. Shell environment variables override
values in `.env`.

Runtime SQL is stored in `.sql` files beside each pattern under `queries/`;
`common/schema.sql` contains the database schema.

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

## Reliability safeguards
- Tasks are leased and heartbeated; attempt numbers fence stale workers. Enqueue rejects dependencies that are missing or belong to another run, claims wait for dependencies to finish, and exhausted or blocked tasks are failed by `reap()`.
- Event rows are the durable outbox; PostgreSQL `NOTIFY` is only a wake-up hint.
- Debouncing waits for a quiet interval but caps the wait, so a continuous event stream cannot starve planning.
- Episodic lessons rank failures first, then repeat count and recency.
- Relationship rows use a composite primary key, making link retries idempotent.

## License

This project is licensed under the [MIT License](LICENSE).
