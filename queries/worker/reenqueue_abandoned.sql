UPDATE
    apalis.jobs AS jobs
SET
    status = CASE WHEN $4::boolean AND jobs.attempts >= jobs.max_attempts - 1 THEN 'Killed' ELSE 'Pending' END,
    done_at = CASE WHEN $4::boolean AND jobs.attempts >= jobs.max_attempts - 1 THEN NOW() ELSE NULL END,
    lock_by = NULL,
    lock_at = NULL,
    attempts = CASE
        WHEN $4::boolean AND jobs.attempts >= jobs.max_attempts THEN jobs.attempts
        ELSE jobs.attempts + 1
    END,
    last_result = CASE
        WHEN $4::boolean AND jobs.attempts >= jobs.max_attempts - 1
            THEN '{"Err": "Worker shutdown after the attempt budget was exhausted."}'::jsonb
        ELSE '{"Err": "Re-enqueued due to worker shutdown"}'::jsonb
    END
FROM
    apalis.workers AS workers
WHERE
    jobs.lock_by = workers.id
    AND jobs.status IN ('Queued', 'Running')
    AND workers.worker_type = $1
    AND workers.id = $2
    AND jobs.id = ANY($3);
