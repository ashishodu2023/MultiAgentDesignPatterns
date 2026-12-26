SELECT count(*)
  FROM unnest($2::uuid[]) AS requested(task_id)
 WHERE NOT EXISTS (
       SELECT 1 FROM agent_tasks d
        WHERE d.task_id = requested.task_id AND d.run_id = $1);
