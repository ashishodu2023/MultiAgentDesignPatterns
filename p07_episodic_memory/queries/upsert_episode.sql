INSERT INTO episodic_memory
       (fingerprint, task_type, approach, outcome, failure_reason,
        suggested_alternative, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(days => $7))
ON CONFLICT (fingerprint) DO UPDATE SET
    seen_count = episodic_memory.seen_count + 1,
    last_seen_at = now(),
    expires_at = EXCLUDED.expires_at,
    suggested_alternative = EXCLUDED.suggested_alternative;
