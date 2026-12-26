CREATE TABLE IF NOT EXISTS agent_tasks (
    task_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id           UUID NOT NULL,
    task_type        TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL UNIQUE,
    input_data       JSONB NOT NULL,
    output_data      JSONB,
    status           TEXT NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','running','done','failed')),
    depends_on       UUID[] NOT NULL DEFAULT '{}',
    attempts         INT NOT NULL DEFAULT 0,
    max_attempts     INT NOT NULL DEFAULT 3,
    lease_owner      TEXT,
    lease_expires_at TIMESTAMPTZ,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS agent_tasks_claim
    ON agent_tasks (run_id, created_at) WHERE status IN ('pending','running');

CREATE TABLE IF NOT EXISTS agent_entities (
    entity_id     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    entity_type   TEXT NOT NULL,
    unique_key    TEXT NOT NULL,
    data          JSONB NOT NULL,
    source_agent  TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (entity_type, unique_key)
);

CREATE TABLE IF NOT EXISTS entity_relationships (
    source_entity_id  UUID NOT NULL REFERENCES agent_entities ON DELETE CASCADE,
    target_entity_id  UUID NOT NULL REFERENCES agent_entities ON DELETE CASCADE,
    relationship_type TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_entity_id, target_entity_id, relationship_type)
);

-- Transactional outbox: the row is the record, NOTIFY is only a wake-up hint.
CREATE TABLE IF NOT EXISTS agent_events (
    event_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       UUID NOT NULL,
    event_type   TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS agent_events_open
    ON agent_events (run_id, event_id) WHERE processed_at IS NULL;

CREATE OR REPLACE FUNCTION notify_agent_event() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('agent_events', NEW.run_id::text);
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER agent_events_notify AFTER INSERT ON agent_events
    FOR EACH ROW EXECUTE FUNCTION notify_agent_event();

CREATE TABLE IF NOT EXISTS episodic_memory (
    fingerprint           TEXT PRIMARY KEY,
    task_type             TEXT NOT NULL,
    approach              TEXT NOT NULL,
    outcome               TEXT NOT NULL CHECK (outcome IN ('success','failure')),
    failure_reason        TEXT,
    suggested_alternative TEXT,
    seen_count            INT NOT NULL DEFAULT 1,
    last_seen_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at            TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS episodic_lookup
    ON episodic_memory (task_type, last_seen_at DESC);
