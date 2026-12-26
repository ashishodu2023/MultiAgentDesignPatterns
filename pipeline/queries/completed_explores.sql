SELECT task_id, output_data
  FROM agent_tasks
 WHERE run_id = $1 AND task_type = 'explore' AND status = 'done';
