SELECT status, output_data
  FROM agent_tasks
 WHERE run_id = $1;
