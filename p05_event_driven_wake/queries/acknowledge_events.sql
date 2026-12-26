UPDATE agent_events SET processed_at = now()
 WHERE run_id = $1 AND event_id <= $2 AND processed_at IS NULL;
