SELECT task_type, status, input_data, output_data, last_error
  FROM agent_tasks
 WHERE run_id = $1
 ORDER BY created_at;
