use apalis::prelude::*;
use apalis_postgres::{
    Config, PostgresConsumerProgress, PostgresStorage, factory::PostgresStorageFactory,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use sqlx::testing::{TestArgs, TestSupport};
use std::time::Duration;
use tokio::{sync::mpsc, time::timeout};

const QUEUES: [&str; 3] = [
    "worker_task",
    "usage_governance_evaluate",
    "usage_governance_dispatch",
];
const DEADLINE: Duration = Duration::from_secs(12);

#[derive(Clone)]
struct DeliverySink {
    queue: &'static str,
    events: mpsc::UnboundedSender<(&'static str, u64)>,
}

async fn consume(value: u64, sink: Data<DeliverySink>) -> Result<(), BoxDynError> {
    sink.events.send((sink.queue, value))?;
    Ok(())
}

async fn isolated_postgres(name: &'static str) -> (PgPool, String) {
    let context = sqlx::Postgres::test_context(&TestArgs::new(name))
        .await
        .expect("create isolated test database");
    let pool = context
        .pool_opts
        .connect_with(context.connect_opts)
        .await
        .expect("connect to the isolated test database");
    (pool, context.db_name)
}

async fn listener_pids(admin: &PgPool, application: &str) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity
         WHERE datname=current_database() AND application_name=$1
           AND state='idle' AND query LIKE 'LISTEN %'
         ORDER BY pid",
    )
    .bind(application)
    .fetch_all(admin)
    .await
    .expect("read listener sessions")
}

async fn wait_for_listener(admin: &PgPool, application: &str, previous: Option<i32>) -> i32 {
    timeout(DEADLINE, async {
        loop {
            let listeners = listener_pids(admin, application).await;
            assert!(
                listeners.len() <= 1,
                "shared factory allocated multiple listeners"
            );
            if let [pid] = listeners.as_slice()
                && Some(*pid) != previous
            {
                return *pid;
            }
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
    })
    .await
    .expect("a live PostgreSQL LISTEN session")
}

async fn round(
    admin: &PgPool,
    receiver: &mut mpsc::UnboundedReceiver<(&'static str, u64)>,
    base: u64,
    delay: Duration,
) {
    for (index, queue) in QUEUES.iter().enumerate() {
        let task = TaskBuilder::new(base + index as u64)
            .run_after(delay)
            .build();
        PostgresStorage::new(admin)
            .with_config(Config::default().queue(*queue))
            .push_all(&mut futures::stream::iter([task]))
            .await
            .expect("enqueue through the upstream adapter");
    }
    if !delay.is_zero() {
        let pending: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM apalis.jobs WHERE status='Pending' AND run_at > now()",
        )
        .fetch_one(admin)
        .await
        .expect("future-due jobs are persisted before they become eligible");
        assert_eq!(pending, QUEUES.len() as i64);
    }
    let mut actual = Vec::new();
    for _ in QUEUES {
        match timeout(DEADLINE, receiver.recv()).await {
            Ok(Some(delivery)) => actual.push(delivery),
            outcome => {
                let jobs: Vec<(String, String, i64)> = sqlx::query_as(
                    "SELECT job_type, status, count(*) FROM apalis.jobs
                     GROUP BY job_type, status ORDER BY job_type, status",
                )
                .fetch_all(admin)
                .await
                .expect("read fixture queue states");
                panic!("delivery round {base}: {outcome:?}, delivered {actual:?}, jobs {jobs:?}");
            }
        }
    }
    actual.sort_unstable();
    let mut expected = QUEUES
        .into_iter()
        .enumerate()
        .map(|(index, queue)| (queue, base + index as u64))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    timeout(DEADLINE, async {
        loop {
            let acknowledged: i64 =
                sqlx::query_scalar("SELECT count(*) FROM apalis.jobs WHERE status='Done'")
                    .fetch_one(admin)
                    .await
                    .expect("read durable acknowledgements");
            if acknowledged == (base + QUEUES.len() as u64) as i64 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
    })
    .await
    .expect("every delivered job is durably acknowledged");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_listener_serves_three_queues_across_database_and_worker_restarts() {
    let (admin, db_name) = isolated_postgres("shared_listener_qualification").await;
    PostgresStorage::setup(&admin)
        .await
        .expect("upstream migrations");
    let (sender, mut receiver) = mpsc::unbounded_channel();

    for (generation, start) in [(0_u64, 0_u64), (1, 9)] {
        let application = format!("labs1920-shared-{generation}");
        let options = admin
            .connect_options()
            .as_ref()
            .clone()
            .application_name(&application);
        let worker_pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await
            .unwrap();
        let mut factory = PostgresStorageFactory::new(worker_pool.clone());
        let observation = factory.listener_observation();
        assert_eq!(observation.listening_generation(), None);
        let mut workers = tokio::task::JoinSet::new();
        let mut task_worker = None;
        let (progress, mut native_events) = mpsc::unbounded_channel();

        for queue in QUEUES {
            let backend = factory
                .create_with_config(Config::default().queue(queue).batch_size(1))
                .expect("enrol the queue in the shared factory");
            let reusable_backend = (queue == QUEUES[0]).then(|| backend.clone());
            let progress = progress.clone();
            let worker = WorkerBuilder::new(format!("{application}-{queue}"))
                .backend(backend)
                .on_event(move |_, event| {
                    if let Event::Custom(event) = event
                        && let Some(progress_event) =
                            event.downcast_ref::<PostgresConsumerProgress>()
                    {
                        let _ = progress.send((queue, *progress_event));
                    }
                })
                .data(DeliverySink {
                    queue,
                    events: sender.clone(),
                })
                .build(consume);
            let handle = workers.spawn(async move {
                worker.run().await.expect("worker process stays healthy");
            });
            if let Some(backend) = reusable_backend {
                task_worker = Some((handle, backend));
            }
        }

        let listener = wait_for_listener(&admin, &application, None).await;
        assert_eq!(observation.listening_generation(), Some(1));
        timeout(DEADLINE, async {
            let mut registered = std::collections::HashSet::new();
            let mut fetched = std::collections::HashSet::new();
            while fetched.len() < QUEUES.len() {
                let (queue, event) = native_events.recv().await.expect("native worker progress");
                match event {
                    PostgresConsumerProgress::Registered => {
                        registered.insert(queue);
                    }
                    PostgresConsumerProgress::Fetched => {
                        assert!(registered.contains(queue));
                        fetched.insert(queue);
                    }
                }
            }
        })
        .await
        .expect("all three workers completed a native fetch before any job was queued");
        round(&admin, &mut receiver, start, Duration::ZERO).await;
        assert_eq!(listener_pids(&admin, &application).await, [listener]);
        println!("generation={generation} workers=3 listeners=1 delivered=3 acknowledged=3");

        if generation == 0 {
            let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
                .bind(listener)
                .fetch_one(&admin)
                .await
                .unwrap();
            assert!(terminated, "terminate only the fixture's shared listener");
            timeout(DEADLINE, async {
                while observation.listening_generation().is_some() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("the terminated listener revokes its readiness");
            let replacement = wait_for_listener(&admin, &application, Some(listener)).await;
            assert_eq!(observation.listening_generation(), Some(2));
            round(&admin, &mut receiver, start + 3, Duration::ZERO).await;
            assert_eq!(listener_pids(&admin, &application).await, [replacement]);
            println!("database_listener_reconnected=true delivered=3 acknowledged=3");

            let (handle, backend) = task_worker.take().expect("Task worker and its queue");
            handle.abort();
            let stopped = timeout(DEADLINE, workers.join_next())
                .await
                .expect("old Task worker retires")
                .expect("registered worker");
            assert!(stopped.unwrap_err().is_cancelled());
            let worker = WorkerBuilder::new(format!("{application}-replacement"))
                .backend(backend)
                .data(DeliverySink {
                    queue: QUEUES[0],
                    events: sender.clone(),
                })
                .build(consume);
            workers.spawn(async move {
                worker
                    .run()
                    .await
                    .expect("replacement Task worker stays healthy");
            });
            round(&admin, &mut receiver, start + 6, Duration::from_secs(2)).await;
            assert_eq!(listener_pids(&admin, &application).await, [replacement]);
            println!(
                "individual_worker_restarted=true shared_listener_preserved=true delivered=3 acknowledged=3"
            );
        }

        workers.shutdown().await;
        drop(task_worker);
        drop(factory);
        timeout(DEADLINE, worker_pool.close())
            .await
            .expect("worker pool closes");
        assert!(listener_pids(&admin, &application).await.is_empty());
        assert_eq!(observation.listening_generation(), None);
    }
    admin.close().await;
    sqlx::Postgres::cleanup_test(&db_name)
        .await
        .expect("remove shared listener database");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_jsonb_metadata_and_pending_job_survive_upgrade() {
    let (pool, db_name) = isolated_postgres("retained_jsonb_qualification").await;
    PostgresStorage::migrations()
        .run_to(20260605000000, &pool)
        .await
        .expect("last deployed legacy Apalis migration");
    let id = ulid::Ulid::generate().to_string();
    let metadata = json!({
        "task_type": "fixture",
        "receipt": {"delivery_attempt": 3, "settled": true},
        "string_count": "3",
        "number_count": 3,
        "optional": null
    });
    sqlx::query(
        "INSERT INTO apalis.jobs (id, job_type, job, status, metadata, run_at)
         VALUES ($1, 'worker_task', convert_to('700','UTF8'), 'Pending', $2,
                 now() - interval '1 second')",
    )
    .bind(&id)
    .bind(&metadata)
    .execute(&pool)
    .await
    .expect("legacy SQLx writer enqueues before the upgrade");

    PostgresStorage::setup(&pool)
        .await
        .expect("upstream-compatible migrations over the legacy SQLx ledger");
    let mut publisher =
        PostgresStorage::new(&pool).with_config(Config::default().queue("metadata_round_trip"));
    let native_id = ulid::Ulid::generate().to_string();
    let mut task = TaskBuilder::new(703_u64)
        .task_id(native_id.parse().expect("generated task ID"))
        .build();
    let mut plain = MetadataStore::default();
    plain.insert("text", "3").expect("new metadata key");
    task = task.into_builder().with_metadata(plain).build();
    task.inject_data(apalis_postgres::JsonTaskMetadata(
        metadata.as_object().expect("typed metadata object").clone(),
    ));
    publisher
        .push_task(task)
        .await
        .expect("publish structured metadata");
    let persisted: Value = sqlx::query_scalar("SELECT metadata FROM apalis.jobs WHERE id = $1")
        .bind(native_id)
        .fetch_one(&pool)
        .await
        .expect("inspect native publish");
    let mut expected = metadata.clone();
    expected["text"] = json!("3");
    assert_eq!(
        persisted, expected,
        "legacy readers preserve JSONB field types"
    );

    let existing: (String, String, Value) = sqlx::query_as(
        "SELECT pg_typeof(metadata)::text, metadata->>'task_type', metadata
         FROM apalis.jobs WHERE id = $1",
    )
    .bind(&id)
    .fetch_one(&pool)
    .await
    .expect("legacy metadata reads after the upgrade");
    assert_eq!(
        existing,
        ("jsonb".into(), "fixture".into(), metadata.clone())
    );

    let (sender, mut receiver) = mpsc::unbounded_channel();
    let mut factory = PostgresStorageFactory::new(pool.clone());
    let backend = factory
        .create_with_config(Config::default().queue("worker_task").batch_size(1))
        .expect("enrol retained queue");
    let worker = WorkerBuilder::new("retained-jsonb-worker")
        .backend(backend)
        .data(DeliverySink {
            queue: "worker_task",
            events: sender,
        })
        .build(consume);
    let runner = tokio::spawn(async move { worker.run().await });

    assert_eq!(
        timeout(DEADLINE, receiver.recv())
            .await
            .expect("startup claims the previously queued job"),
        Some(("worker_task", 700))
    );
    let mut publisher =
        PostgresStorage::new(&pool).with_config(Config::default().queue("worker_task"));
    let mut task_metadata = MetadataStore::default();
    task_metadata
        .insert("task_type", "new-writer-fixture")
        .unwrap();
    publisher
        .push_all(&mut futures::stream::iter([TaskBuilder::new(800_u64)
            .with_metadata(task_metadata)
            .build()]))
        .await
        .expect("the synchronized adapter writes JSONB metadata");
    assert_eq!(
        timeout(DEADLINE, receiver.recv())
            .await
            .expect("new insert wakes the shared listener"),
        Some(("worker_task", 800))
    );
    timeout(DEADLINE, async {
        loop {
            let acknowledged: i64 =
                sqlx::query_scalar("SELECT count(*) FROM apalis.jobs WHERE status='Done'")
                    .fetch_one(&pool)
                    .await
                    .expect("read durable acknowledgements");
            if acknowledged == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(75)).await;
        }
    })
    .await
    .expect("legacy and modern jobs complete");
    let stored_legacy: Value = sqlx::query_scalar("SELECT metadata FROM apalis.jobs WHERE id=$1")
        .bind(&id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored_legacy, metadata);
    let stored_modern: Value = sqlx::query_scalar(
        "SELECT metadata FROM apalis.jobs WHERE metadata->>'task_type'='new-writer-fixture'",
    )
    .fetch_one(&pool)
    .await
    .expect("legacy query can read the synchronized adapter's writes");
    assert_eq!(stored_modern, json!({"task_type":"new-writer-fixture"}));
    println!(
        "legacy_metadata_preserved=true retained_pending_job_acknowledged=true modern_metadata_readable=true"
    );
    runner.abort();
    assert!(runner.await.unwrap_err().is_cancelled());
    drop(factory);
    pool.close().await;
    sqlx::Postgres::cleanup_test(&db_name)
        .await
        .expect("remove retained metadata database");
}
