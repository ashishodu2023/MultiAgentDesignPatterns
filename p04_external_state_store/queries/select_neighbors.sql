SELECT r.relationship_type, e.entity_type, e.data
  FROM entity_relationships r
  JOIN agent_entities e ON e.entity_id = r.target_entity_id
 WHERE r.source_entity_id = $1
 ORDER BY r.created_at DESC
 LIMIT $2;
