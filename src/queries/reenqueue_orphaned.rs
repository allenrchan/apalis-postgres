use futures::TryFutureExt;
use sqlx::{Executor, postgres::types::PgInterval};

use crate::error::Error;

/// Recover jobs orphaned by a dead worker and return the number re-enqueued.
pub async fn reenqueue_orphaned<E>(conn: &mut E, queue: &str, dead_for: u64) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    reenqueue_orphaned_with_policy(conn, queue, dead_for, false).await
}

pub(crate) async fn reenqueue_orphaned_with_policy<E>(
    conn: &mut E,
    queue: &str,
    dead_for: u64,
    enforce_attempt_budget: bool,
) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let dead_for = PgInterval {
        months: 0,
        days: 0,
        microseconds: dead_for as i64 * 1_000_000,
    };

    match sqlx::query_file!(
        "queries/backend/reenqueue_orphaned.sql",
        dead_for,
        queue,
        enforce_attempt_budget
    )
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
    reenqueue_abandoned_with_policy(executor, queue, worker, task_ids, false).await
}

pub(crate) async fn reenqueue_abandoned_with_policy<E>(
    executor: &mut E,
    queue: &str,
    worker: &str,
    task_ids: &[String],
    enforce_attempt_budget: bool,
) -> Result<u64, Error>
where
    for<'e> &'e mut E: Executor<'e, Database = sqlx::Postgres>,
{
    let res = sqlx::query_file!(
        "queries/worker/reenqueue_abandoned.sql",
        queue,
        worker,
        task_ids,
        enforce_attempt_budget
    )
    .execute(executor)
    .map_ok(|res| res.rows_affected())
    .await?;
    Ok(res)
}

#[cfg(all(test, feature = "migrate"))]
mod tests {
    use super::{reenqueue_abandoned_with_policy, reenqueue_orphaned_with_policy};
    use apalis_core::{
        backend::persistence::Persistence,
        task::{builder::TaskBuilder, task_id::TaskId},
        worker::context::WorkerContext,
    };
    use sqlx::PgPool;

    use crate::{Config, persistence::SqlxPersistence};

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
            reenqueue_orphaned_with_policy(&mut *connection, "finalize", 300, true)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            reenqueue_orphaned_with_policy(&mut *connection, "finalize", 300, true)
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
            reenqueue_abandoned_with_policy(
                &mut *connection,
                "finalize",
                "departing",
                &abandoned,
                true
            )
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
            reenqueue_abandoned_with_policy(
                &mut *connection,
                "finalize",
                "departing",
                &abandoned,
                true
            )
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

    #[sqlx::test(migrations = "./migrations")]
    async fn recovery_budget_applies_only_to_the_configured_queue(
        pool: PgPool,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO apalis.workers (id, worker_type, storage_name, last_seen) VALUES
                ('legacy-stale', 'legacy', 'PgStorage', now() - interval '10 minutes'),
                ('budgeted-stale', 'budgeted', 'PgStorage', now() - interval '10 minutes'),
                ('legacy-exit', 'legacy', 'PgStorage', now()),
                ('budgeted-exit', 'budgeted', 'PgStorage', now())",
        )
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO apalis.jobs (id, job, job_type, status, attempts, max_attempts, run_at, lock_at, lock_by) VALUES
                ('legacy-orphan', ''::bytea, 'legacy', 'Queued', 0, 1, now() - interval '1 minute', now(), 'legacy-stale'),
                ('legacy-abandoned', ''::bytea, 'legacy', 'Running', 0, 1, now() - interval '1 minute', now(), 'legacy-exit'),
                ('budgeted-orphan', ''::bytea, 'budgeted', 'Queued', 0, 1, now() - interval '1 minute', now(), 'budgeted-stale'),
                ('budgeted-abandoned', ''::bytea, 'budgeted', 'Running', 0, 1, now() - interval '1 minute', now(), 'budgeted-exit')",
        )
        .execute(&pool)
        .await?;

        let mut legacy = SqlxPersistence {
            pool: pool.clone(),
            config: Config::default().queue("legacy"),
        };
        let mut budgeted = SqlxPersistence {
            pool: pool.clone(),
            config: Config::default()
                .queue("budgeted")
                .enforce_recovery_attempt_budget(true),
        };
        legacy
            .register(&WorkerContext::new("legacy-replacement"))
            .await
            .unwrap();
        budgeted
            .register(&WorkerContext::new("budgeted-replacement"))
            .await
            .unwrap();
        for (storage, id, worker) in [
            (&mut legacy, "legacy-abandoned", "legacy-exit"),
            (&mut budgeted, "budgeted-abandoned", "budgeted-exit"),
        ] {
            let task = TaskBuilder::new(Vec::new())
                .task_id(TaskId::from_string(id))
                .build();
            assert_eq!(
                storage
                    .reenqueue_abandoned(vec![task], &WorkerContext::new(worker))
                    .await
                    .unwrap(),
                1
            );
        }

        let statuses: Vec<(String, String, i32)> =
            sqlx::query_as("SELECT id, status, attempts FROM apalis.jobs ORDER BY id")
                .fetch_all(&pool)
                .await?;
        assert_eq!(
            statuses,
            [
                ("budgeted-abandoned".into(), "Killed".into(), 1),
                ("budgeted-orphan".into(), "Killed".into(), 1),
                ("legacy-abandoned".into(), "Pending".into(), 1),
                ("legacy-orphan".into(), "Pending".into(), 1),
            ]
        );
        Ok(())
    }
}
