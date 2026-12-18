use futures::TryFutureExt;
use sqlx::{Executor, postgres::types::PgInterval};

use crate::error::Error;

/// Recover jobs orphaned by a dead worker and return the number re-enqueued.
pub async fn reenqueue_orphaned<E>(conn: &mut E, queue: &str, dead_for: u64) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let dead_for = PgInterval {
        months: 0,
        days: 0,
        microseconds: dead_for as i64 * 1_000_000,
    };

    match sqlx::query_file!("queries/backend/reenqueue_orphaned.sql", dead_for, queue,)
        .fetch_one(conn)
        .await
    {
        Ok(result) => {
            if result.requeued > 0 || result.exhausted > 0 {
                tracing::info!(
                    requeued = result.requeued,
                    exhausted = result.exhausted,
                    "Settled jobs orphaned by a worker heartbeat timeout"
                );
            }
            Ok(result.requeued as u64)
        }
        Err(e) => {
            tracing::error!("Failed to recover orphaned tasks: {e}");
            Err(e.into())
        }
    }
}

/// Settle tasks abandoned on shutdown and return the number of assignments released.
pub async fn reenqueue_abandoned<E>(
    executor: &mut E,
    queue: &str,
    worker: &str,
    task_ids: &[String],
) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let res = sqlx::query_file!(
        "queries/worker/reenqueue_abandoned.sql",
        queue,
        worker,
        task_ids
    )
    .execute(executor)
    .map_ok(|res| res.rows_affected())
    .await?;
    Ok(res)
}

#[cfg(all(test, feature = "migrate"))]
mod tests {
    use super::{reenqueue_abandoned, reenqueue_orphaned};
    use sqlx::PgPool;

    #[sqlx::test(migrations = "./migrations")]
    async fn orphan_recovery_honors_the_attempt_budget(pool: PgPool) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name, last_seen) VALUES
                ('expired', 'finalize', 'PgStorage', now() - interval '10 minutes'),
                ('healthy', 'finalize', 'PgStorage', now()),
                ('foreign', 'other', 'PgStorage', now() - interval '10 minutes')",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO apalis.jobs (id, job, job_type, status, attempts, max_attempts, run_at, lock_at, lock_by) VALUES
                ('exhausted', ''::bytea, 'finalize', 'Queued', 148, 5, now() - interval '1 minute', now(), 'expired'),
                ('last-attempt', ''::bytea, 'finalize', 'Running', 4, 5, now() - interval '1 minute', now(), 'expired'),
                ('recoverable', ''::bytea, 'finalize', 'Queued', 2, 5, now() - interval '1 minute', now(), 'expired'),
                ('still-owned', ''::bytea, 'finalize', 'Queued', 4, 5, now() - interval '1 minute', now(), 'healthy'),
                ('other-queue', ''::bytea, 'other', 'Queued', 4, 5, now() - interval '1 minute', now(), 'foreign')",
        )
        .execute(&pool)
        .await?;

        let mut connection = pool.acquire().await?;
        assert_eq!(
            reenqueue_orphaned(&mut *connection, "finalize", 300)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            reenqueue_orphaned(&mut *connection, "finalize", 300)
                .await
                .unwrap(),
            0
        );
        let statuses = sqlx::query_as::<_, (String, String, i32, bool, bool)>(
            "SELECT id, status, attempts, done_at IS NOT NULL, lock_by IS NOT NULL OR lock_at IS NOT NULL
             FROM apalis.jobs ORDER BY id",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(
            statuses,
            [
                ("exhausted".into(), "Killed".into(), 148, true, false),
                ("last-attempt".into(), "Killed".into(), 5, true, false),
                ("other-queue".into(), "Queued".into(), 4, false, true),
                ("recoverable".into(), "Pending".into(), 3, false, false),
                ("still-owned".into(), "Queued".into(), 4, false, true),
            ]
        );
        let claimed = sqlx::query_scalar::<_, String>(
            "SELECT id FROM apalis.get_jobs('healthy', 'finalize', 5)",
        )
        .fetch_all(&pool)
        .await?;
        assert_eq!(claimed, ["recoverable"]);
        Ok(())
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn worker_shutdown_honors_the_attempt_budget(pool: PgPool) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name, last_seen) VALUES
                ('departing', 'finalize', 'PgStorage', now()),
                ('replacement', 'finalize', 'PgStorage', now())",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO apalis.jobs (id, job, job_type, status, attempts, max_attempts, run_at, lock_at, lock_by) VALUES
                ('exhausted', ''::bytea, 'finalize', 'Queued', 148, 5, now() - interval '1 minute', now(), 'departing'),
                ('last-attempt', ''::bytea, 'finalize', 'Running', 4, 5, now() - interval '1 minute', now(), 'departing'),
                ('retryable', ''::bytea, 'finalize', 'Queued', 2, 5, now() - interval '1 minute', now(), 'departing'),
                ('not-abandoned', ''::bytea, 'finalize', 'Running', 2, 5, now() - interval '1 minute', now(), 'departing'),
                ('foreign-owner', ''::bytea, 'finalize', 'Queued', 4, 5, now() - interval '1 minute', now(), 'replacement')",
        )
        .execute(&pool)
        .await?;

        let abandoned =
            ["exhausted", "last-attempt", "retryable", "foreign-owner"].map(str::to_string);
        let mut connection = pool.acquire().await?;
        assert_eq!(
            reenqueue_abandoned(&mut *connection, "finalize", "departing", &abandoned)
                .await
                .unwrap(),
            3
        );
        let statuses: Vec<(String, String, i32, bool, bool)> = sqlx::query_as(
            "SELECT id, status, attempts, done_at IS NOT NULL, lock_by IS NOT NULL OR lock_at IS NOT NULL
             FROM apalis.jobs ORDER BY id",
        )
        .fetch_all(&mut *connection)
        .await?;
        assert_eq!(
            statuses,
            [
                ("exhausted".into(), "Killed".into(), 148, true, false),
                ("foreign-owner".into(), "Queued".into(), 4, false, true),
                ("last-attempt".into(), "Killed".into(), 5, true, false),
                ("not-abandoned".into(), "Running".into(), 2, false, true),
                ("retryable".into(), "Pending".into(), 3, false, false),
            ]
        );
        assert_eq!(
            reenqueue_abandoned(&mut *connection, "finalize", "departing", &abandoned)
                .await
                .unwrap(),
            0
        );
        let claimed: Vec<String> =
            sqlx::query_scalar("SELECT id FROM apalis.get_jobs('replacement', 'finalize', 5)")
                .fetch_all(&mut *connection)
                .await?;
        assert_eq!(claimed, ["retryable"]);
        Ok(())
    }
}
