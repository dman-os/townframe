use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use big_automata::kit::Clock;
use big_automata::kit::Instant;
use sqlite_rs::Arm;
use sqlite_rs::Database;
use sqlite_rs::Fault;
use sqlite_rs::FaultyDb;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;
use sqlite_rs::Statement;
use tempfile::TempDir;
use wflow_core::activation::ActivationConfig;
use wflow_core::compactor::CompactorConfig;
use wflow_core::partition::Command;
use wflow_core::partition::Decision;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::PartitionMachine;
use wflow_core::partition::WflowTarget;
use wflow_core::scheduler::SchedulerConfig;
use wflow_core::store::LogError;
use wflow_core::store::LogStore;
use wflow_core::store::MaterializedStore;
use wflow_core::store::laws::assert_log_store_laws;
use wflow_core::store::laws::assert_materialized_and_rebuild_laws;
use wflow_core::store::laws::assert_snap_store_laws;
use wflow_core::store::rebuild_from_stores;
use wflow_driver::driver::DriverConfig;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::SubmitAck;
use wflow_driver::driver::WallClock;
use wflow_driver::driver::start;
use wflow_driver::host::NativeHost;
use wflow_wdk::Json;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

use crate::AtomicCommitError;
use crate::MIGRATION_TABLE;
use crate::MIGRATIONS;
use crate::SqliteLogStore;
use crate::SqliteMaterializedStore;
use crate::SqliteSnapStore;
use crate::SqliteWflowStore;

static RUNTIME: LazyLock<SqliteRuntime> = LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

fn open_temp_db(name: &str) -> (TempDir, Database) {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join(format!("{name}.sqlite"));
    let db = RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE);
    (dir, db)
}

fn default_driver_config(partition_incarnation: u64) -> DriverConfig {
    DriverConfig {
        partition_incarnation,
        default_policy: InvocationRetryPolicy::bounded_default(),
        scheduler: SchedulerConfig::bounded_default(),
        activation: ActivationConfig::bounded_default(),
        log_page_size: 16,
        compactor: CompactorConfig {
            snapshot_every_transitions: 4,
            snapshot_max_dirty_age_ms: 10_000,
            trim_page_size: 4,
            ..CompactorConfig::bounded_default()
        },
    }
}

fn real_clocks() -> (Clock, WallClock) {
    let mono: Clock = Arc::new(Instant::now);
    let wall: WallClock = Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_millis() as u64
    });
    (mono, wall)
}

type BoxWflow = Pin<Box<dyn Future<Output = Result<Json, WflowError>> + Send>>;

#[tokio::test]
async fn sqlite_log_store_obeys_all_laws() {
    let (_dir, db) = open_temp_db("log_laws");
    let bundle = SqliteWflowStore::open(db).await.expect("migrate");
    assert_log_store_laws(&bundle.log()).await;
}

#[tokio::test]
async fn sqlite_snap_store_obeys_all_laws() {
    let (_dir, db) = open_temp_db("snap_laws");
    let bundle = SqliteWflowStore::open(db).await.expect("migrate");
    assert_snap_store_laws(&bundle.snap()).await;
}

#[tokio::test]
async fn sqlite_materialized_store_obeys_all_laws_and_rebuilds() {
    let (_dir_live, db_live) = open_temp_db("mat_live");
    let (_dir_rebuilt, db_rebuilt) = open_temp_db("mat_rebuilt");
    let live_bundle = SqliteWflowStore::open(db_live).await.expect("migrate live");
    let rebuilt_bundle = SqliteWflowStore::open(db_rebuilt)
        .await
        .expect("migrate rebuilt");
    assert_materialized_and_rebuild_laws(
        &live_bundle.log(),
        &live_bundle.snap(),
        &live_bundle.materialized(),
        &rebuilt_bundle.materialized(),
    )
    .await;
}

#[tokio::test]
async fn atomic_commit_persists_log_and_materialized_together_and_rolls_back_on_error() {
    let (_dir, db) = open_temp_db("atomic");
    let store = SqliteWflowStore::open(db).await.expect("migrate");
    let p = 3;
    let hdr = store.log().open(p).await.expect("open log");
    let mut machine = PartitionMachine::new(
        p,
        hdr.authority_epoch,
        InvocationRetryPolicy::bounded_default(),
    );
    let Decision::Commit(tr1) = machine.prepare(Command::Submit {
        key: "k1".into(),
        target: WflowTarget::unpinned("wf"),
        args_json: "null".into(),
        priority: 0,
        policy: None,
        retention_ms: 1000,
        now_ms: 10,
    }) else {
        panic!("expected Commit");
    };
    machine.apply(1, tr1.clone());

    let (lsn, rev) = store
        .commit_transition_atomic(p, hdr.authority_epoch, 1, &tr1)
        .await
        .expect("atomic commit");
    assert_eq!(lsn, 1);
    assert_eq!(rev, 1);
    assert_eq!(store.materialized().applied_lsn(p).await.unwrap(), 1);
    assert!(
        store
            .materialized()
            .get_job(p, "k1")
            .await
            .unwrap()
            .is_some()
    );

    // Wrong epoch rolls back both log and materialized.
    let err = store
        .commit_transition_atomic(p, hdr.authority_epoch + 99, 2, &tr1)
        .await
        .expect_err("fenced epoch must fail");
    assert!(matches!(
        err,
        AtomicCommitError::Log(LogError::Fenced { .. })
    ));
    assert_eq!(store.materialized().applied_lsn(p).await.unwrap(), 1);
    let page = store.log().read_range(p, 1, 10).await.unwrap();
    assert_eq!(page.entries.len(), 1);
}

#[tokio::test]
async fn faulty_db_classifies_statement_failure_vs_commit_ambiguity() {
    let (_dir, raw_db) = open_temp_db("faulty_log");
    // Every query of this store comes from a `cargo x sql` file and opens with its `-- name: …`
    // header, so the fault database has to read the keyword past those comments to count a write.
    let db = FaultyDb::over_commented_sql(raw_db);
    let store = SqliteWflowStore::open(db.clone()).await.expect("migrate");
    let log = store.log();
    let p = 5;
    let hdr = log.open(p).await.expect("open");

    // 1. Pre-commit statement failure -> LogError::NotCommitted, nothing persisted.
    db.arm_statement(0, Statement::Fail);
    let err = log
        .append(p, hdr.authority_epoch, 1, b"entry-1".to_vec())
        .await
        .expect_err("statement fail");
    assert!(matches!(err, LogError::NotCommitted { .. }), "got {err:?}");
    db.disarm();
    assert_eq!(log.read_range(p, 1, 10).await.unwrap().frontier_lsn, 0);

    // 2. FailBeforeCommit -> LogError::Ambiguous, entry did NOT land on disk.
    db.arm(Arm::on(
        |sqls| sqls.iter().any(|s| s.contains("wflow_log_entries")),
        Fault::FailBeforeCommit,
    ));
    let err = log
        .append(p, hdr.authority_epoch, 1, b"entry-1".to_vec())
        .await
        .expect_err("fail before commit");
    assert!(matches!(err, LogError::Ambiguous { .. }), "got {err:?}");
    assert_eq!(log.read_range(p, 1, 10).await.unwrap().frontier_lsn, 0);

    // 3. FailAfterCommit -> LogError::Ambiguous, entry DID land on disk.
    db.arm(Arm::on(
        |sqls| sqls.iter().any(|s| s.contains("wflow_log_entries")),
        Fault::FailAfterCommit,
    ));
    let err = log
        .append(p, hdr.authority_epoch, 1, b"entry-1".to_vec())
        .await
        .expect_err("fail after commit");
    assert!(matches!(err, LogError::Ambiguous { .. }), "got {err:?}");
    let page = log.read_range(p, 1, 10).await.unwrap();
    assert_eq!(page.frontier_lsn, 1);
    assert_eq!(page.entries[0].bytes, b"entry-1");

    // 4. Trim statement failure -> LogError::NotCommitted, entry remains intact.
    db.arm_statement(0, Statement::Fail);
    let err = log
        .trim_through(p, hdr.authority_epoch, 1, 10)
        .await
        .expect_err("trim fail");
    assert!(matches!(err, LogError::NotCommitted { .. }), "got {err:?}");
    db.disarm();
    assert_eq!(log.read_range(p, 1, 10).await.unwrap().entries.len(), 1);
}

#[tokio::test]
async fn faulty_db_crash_between_log_append_and_materialize_heals_on_rebuild() {
    let (_dir, raw_db) = open_temp_db("faulty_mat");
    let db = FaultyDb::over_commented_sql(raw_db);
    let store = SqliteWflowStore::open(db.clone()).await.expect("migrate");
    let log = store.log();
    let snap = store.snap();
    let mat = store.materialized();
    let p = 9;
    let hdr = log.open(p).await.expect("open");
    let machine = PartitionMachine::new(
        p,
        hdr.authority_epoch,
        InvocationRetryPolicy::bounded_default(),
    );
    let Decision::Commit(tr1) = machine.prepare(Command::Submit {
        key: "heal-me".into(),
        target: WflowTarget::unpinned("wf"),
        args_json: "42".into(),
        priority: 0,
        policy: None,
        retention_ms: 500,
        now_ms: 100,
    }) else {
        panic!("expected Commit");
    };
    let bytes = serde_json::to_vec(&tr1).unwrap();
    log.append(p, hdr.authority_epoch, 1, bytes).await.unwrap();

    // Fail the materialized apply commit so log is ahead of materialized.
    db.arm(Arm::on(
        |sqls| sqls.iter().any(|s| s.contains("wflow_mat_jobs")),
        Fault::FailBeforeCommit,
    ));
    assert!(mat.apply(p, 1, &tr1).await.is_err());
    assert_eq!(mat.applied_lsn(p).await.unwrap(), 0);
    assert!(mat.get_job(p, "heal-me").await.unwrap().is_none());

    // Rebuild heals materialized state from ground-truth log.
    let rebuilt = rebuild_from_stores(
        p,
        hdr.authority_epoch,
        InvocationRetryPolicy::bounded_default(),
        &log,
        &snap,
        &mat,
        8,
    )
    .await
    .expect("rebuild");
    assert_eq!(rebuilt.last_lsn(), 1);
    assert_eq!(mat.applied_lsn(p).await.unwrap(), 1);
    assert!(mat.get_job(p, "heal-me").await.unwrap().is_some());
}

#[tokio::test]
async fn driver_recovers_from_faulty_db_crash_after_step_without_rerunning_step() {
    let (_dir, raw_db) = open_temp_db("driver_crash");
    let db = FaultyDb::over_commented_sql(raw_db);
    let store = SqliteWflowStore::open(db.clone()).await.expect("migrate");
    let step_runs = Arc::new(AtomicUsize::new(0));
    let p = 12;

    let make_host = |runs: Arc<AtomicUsize>, mono: Clock| {
        NativeHost::new(mono, move |key, mut cx: WflowCtx, _args: Json| {
            let runs = Arc::clone(&runs);
            (key == "two_step").then(move || {
                Box::pin(async move {
                    let first: usize = cx
                        .run("step-1", || {
                            let runs = Arc::clone(&runs);
                            async move {
                                let n = runs.fetch_add(1, Ordering::SeqCst) + 1;
                                Ok(n)
                            }
                        })
                        .await?;
                    let second: usize = cx.run("step-2", || async move { Ok(first + 10) }).await?;
                    Ok(second.to_string())
                }) as BoxWflow
            })
        })
    };

    // Crash the DB right after the 3rd log append commits (1=Admitted, 2=LeaseGranted, 3=StepRecorded for step-1).
    db.arm(
        Arm::on(
            |sqls| sqls.iter().any(|s| s.contains("wflow_log_entries")),
            Fault::CrashAfterCommit,
        )
        .after(2),
    );

    let (mono, wall) = real_clocks();
    let (handle, driver_fut) = start(
        store.log(),
        store.snap(),
        store.materialized(),
        make_host(Arc::clone(&step_runs), Arc::clone(&mono)),
        mono,
        wall,
        default_driver_config(p),
    );
    let driver_task = tokio::spawn(driver_fut);

    let ack = handle
        .submit(
            "crash-job",
            WflowTarget::unpinned("two_step"),
            "null".into(),
            0,
            None,
            60_000,
        )
        .await;
    assert!(matches!(ack, SubmitAck::Admitted { .. }));

    // Wait until the armed crash fires, then drop the dead driver task and recover the DB.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !db.crashed() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("crash fault should fire");
    drop(handle);
    driver_task.abort();
    drop(driver_task.await);
    assert_eq!(step_runs.load(Ordering::SeqCst), 1);

    db.recover();

    // Restart driver against the same SQLite database. Step 1 is already durable in the log,
    // so step-1 must NOT rerun, while step-2 runs and settles the job to "11".
    let (mono2, wall2) = real_clocks();
    let (handle2, driver_fut2) = start(
        store.log(),
        store.snap(),
        store.materialized(),
        make_host(Arc::clone(&step_runs), Arc::clone(&mono2)),
        mono2,
        wall2,
        default_driver_config(p),
    );
    let driver_task2 = tokio::spawn(driver_fut2);

    let receipt = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(r) = store
                .materialized()
                .get_receipt(p, "crash-job")
                .await
                .unwrap()
            {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("recovered job must settle");

    assert_eq!(receipt.outcome, JobOutcome::Completed("11".into()));
    assert_eq!(
        step_runs.load(Ordering::SeqCst),
        1,
        "step-1 was durable before crash and must never rerun"
    );

    drop(handle2);
    let exit = driver_task2.await.expect("driver join");
    assert!(matches!(exit, DriverExit::Stopped));
}

#[tokio::test]
async fn driver_persists_snapshots_trims_and_reopens_from_sqlite_file() {
    let dir = TempDir::new().expect("tempdir");
    let path = dir.path().join("persist.sqlite");
    let p = 21;

    {
        let db = RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE);
        let store = SqliteWflowStore::open(db).await.expect("migrate");
        let (mono, wall) = real_clocks();
        let host = NativeHost::new(Arc::clone(&mono), |key, mut cx: WflowCtx, args: Json| {
            (key == "signal_echo").then(move || {
                Box::pin(async move {
                    let prefix: String = cx.run("parse", move || async move { Ok(args) }).await?;
                    let msg: String = cx.recv("inbox").await?;
                    Ok(format!("{prefix}:{msg}"))
                }) as BoxWflow
            })
        });
        let (handle, driver_fut) = start(
            store.log(),
            store.snap(),
            store.materialized(),
            host,
            mono,
            wall,
            default_driver_config(p),
        );
        let task = tokio::spawn(driver_fut);

        let ack = handle
            .submit(
                "sig-1",
                WflowTarget::unpinned("signal_echo"),
                "\"hi\"".into(),
                0,
                None,
                60_000,
            )
            .await;
        assert!(matches!(ack, SubmitAck::Admitted { .. }));
        let sig_res = handle
            .signal("sig-1", "inbox", "m1", "\"world\"".into())
            .await;
        assert!(
            matches!(
                sig_res,
                wflow_driver::driver::SignalAck::Delivered
                    | wflow_driver::driver::SignalAck::Queued
            ),
            "unexpected signal ack: {sig_res:?}"
        );

        let receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(r) = store.materialized().get_receipt(p, "sig-1").await.unwrap() {
                    break r;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("settled");
        assert_eq!(
            receipt.outcome,
            JobOutcome::Completed("\"hi\":world".into())
        );

        drop(handle);
        assert!(matches!(task.await.unwrap(), DriverExit::Stopped));
    }

    // Reopen fresh from the same file on disk and rebuild into an empty second SQLite DB.
    let db2 = RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE);
    let log2 = SqliteLogStore::new(db2.clone());
    let snap2 = SqliteSnapStore::new(db2.clone());
    let mat2 = SqliteMaterializedStore::new(db2);
    assert_eq!(
        mat2.get_receipt(p, "sig-1")
            .await
            .unwrap()
            .expect("receipt persisted on disk")
            .outcome,
        JobOutcome::Completed("\"hi\":world".into())
    );

    let (_dir3, db3) = open_temp_db("rebuilt_from_disk");
    let mat3 = SqliteWflowStore::open(db3).await.unwrap().materialized();
    let hdr = log2.open(p).await.unwrap();
    let rebuilt = rebuild_from_stores(
        p,
        hdr.authority_epoch,
        InvocationRetryPolicy::bounded_default(),
        &log2,
        &snap2,
        &mat3,
        4,
    )
    .await
    .expect("rebuild from persisted snap + log");
    assert_eq!(
        rebuilt.receipt("sig-1").expect("rebuilt receipt").outcome,
        JobOutcome::Completed("\"hi\":world".into())
    );
}
