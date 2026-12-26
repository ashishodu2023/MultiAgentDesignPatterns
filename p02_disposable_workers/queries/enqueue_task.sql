INSERT INTO agent_tasks
       (run_id, task_type, idempotency_key, input_data, depends_on)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (idempotency_key)
DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
RETURNING task_id;
