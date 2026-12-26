UPDATE agent_tasks t SET status = 'failed', completed_at = now(),
       last_error = coalesce(last_error, 'lease or dependency failed')
 WHERE run_id = $1 AND (
       (status = 'running' AND lease_expires_at < now()
        AND attempts >= max_attempts)
       OR (status = 'pending' AND EXISTS (
           SELECT 1 FROM agent_tasks d
            WHERE d.task_id = ANY(t.depends_on) AND d.status = 'failed')))
RETURNING task_id;
