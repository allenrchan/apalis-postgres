WITH stale AS (
    SELECT
        jobs.id,
        $3::boolean AND jobs.attempts >= jobs.max_attempts - 1 AS exhausted
    FROM
        apalis.jobs
        INNER JOIN apalis.workers ON jobs.lock_by = workers.id
    WHERE
        jobs.status IN ('Running', 'Queued')
        AND NOW() - workers.last_seen >= $1
        AND workers.worker_type = $2
    FOR UPDATE OF jobs SKIP LOCKED
), settled AS (
    UPDATE apalis.jobs
    SET
        status = CASE WHEN stale.exhausted THEN 'Killed' ELSE 'Pending' END,
        done_at = CASE WHEN stale.exhausted THEN NOW() ELSE NULL END,
        lock_by = NULL,
        lock_at = NULL,
        attempts = CASE
            WHEN stale.exhausted AND jobs.attempts >= jobs.max_attempts THEN jobs.attempts
            ELSE jobs.attempts + 1
        END,
        last_result = CASE
            WHEN stale.exhausted THEN '{"Err": "Worker heartbeat timed out after the attempt budget was exhausted."}'::jsonb
            ELSE '{"Err": "Re-enqueued due to worker heartbeat timeout."}'::jsonb
        END
    FROM stale
    WHERE jobs.id = stale.id
    RETURNING jobs.status
)
SELECT
    COUNT(*) FILTER (WHERE status = 'Pending') AS "requeued!",
    COUNT(*) FILTER (WHERE status = 'Killed') AS "exhausted!"
FROM settled;
