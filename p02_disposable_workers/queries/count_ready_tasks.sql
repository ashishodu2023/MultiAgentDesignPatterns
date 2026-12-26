SELECT count(*) FROM agent_tasks t
 WHERE t.run_id = $1 AND t.attempts < t.max_attempts
   AND (t.status = 'pending'
        OR (t.status = 'running' AND t.lease_expires_at < now()))
   AND NOT EXISTS (
       SELECT 1 FROM agent_tasks d
        WHERE d.task_id = ANY(t.depends_on) AND d.status <> 'done');
