SELECT 1 FROM agent_tasks
 WHERE run_id = $1 AND status IN ('pending', 'running')
 LIMIT 1;
