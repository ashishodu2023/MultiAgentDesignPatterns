UPDATE agent_tasks
   SET status = $4, output_data = $5, last_error = $6,
       lease_owner = NULL, lease_expires_at = NULL,
       completed_at = CASE WHEN $4 IN ('done','failed') THEN now() END
 WHERE task_id = $1 AND lease_owner = $2 AND attempts = $3;
