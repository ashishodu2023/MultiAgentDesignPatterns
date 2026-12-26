SELECT max(event_id)
  FROM agent_events
 WHERE run_id = $1 AND processed_at IS NULL;
