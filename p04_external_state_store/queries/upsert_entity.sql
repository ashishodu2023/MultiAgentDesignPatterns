INSERT INTO agent_entities (entity_type, unique_key, data, source_agent)
VALUES ($1, $2, $3, $4)
ON CONFLICT (entity_type, unique_key) DO UPDATE
    SET data = agent_entities.data || EXCLUDED.data, updated_at = now()
RETURNING entity_id;
