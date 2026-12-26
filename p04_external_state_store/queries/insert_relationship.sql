INSERT INTO entity_relationships
       (source_entity_id, target_entity_id, relationship_type)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING;
