SELECT approach, outcome, failure_reason, suggested_alternative, seen_count
  FROM episodic_memory
 WHERE task_type = $1 AND expires_at > now()
 ORDER BY (outcome = 'failure') DESC, seen_count DESC, last_seen_at DESC
 LIMIT $2;
