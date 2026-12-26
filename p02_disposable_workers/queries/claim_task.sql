UPDATE agent_tasks SET status = 'running', lease_owner = $2,
       attempts = attempts + 1,
       lease_expires_at = now() + make_interval(secs => $3)
 WHERE task_id = (
       SELECT t.task_id FROM agent_tasks t
        WHERE t.run_id = $1 AND t.attempts < t.max_attempts
          AND (t.status = 'pending'
               OR (t.status = 'running' AND t.lease_expires_at < now()))
          AND NOT EXISTS (
              SELECT 1 FROM agent_tasks d
               WHERE d.task_id = ANY(t.depends_on) AND d.status <> 'done')
        ORDER BY t.created_at
        FOR UPDATE SKIP LOCKED
        LIMIT 1)
RETURNING *;
