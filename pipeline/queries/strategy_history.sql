SELECT count(*) FILTER (WHERE status = 'done') AS ok,
       count(*) FILTER (WHERE status = 'failed') AS bad
  FROM agent_tasks
 WHERE task_type = 'explore';
