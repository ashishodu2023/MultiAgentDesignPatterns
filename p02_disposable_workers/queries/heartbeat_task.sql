UPDATE agent_tasks
   SET lease_expires_at = now() + make_interval(secs => $4)
 WHERE task_id = $1 AND lease_owner = $2 AND attempts = $3;
