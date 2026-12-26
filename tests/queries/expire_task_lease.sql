UPDATE agent_tasks
   SET lease_expires_at = now() - interval '1 second'
 WHERE task_id = $1;
