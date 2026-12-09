//! Tests of the driver loop, each on the in-memory stores.

use super::*;
use crate::host::NativeHost;
use crate::support::Around;
use crate::support::config;
use crate::support::mono;
use crate::support::wall;
use std::future::Ready;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use wflow_core::partition::JobOutcome;
use wflow_core::store::memory::MemoryLogStore;
use wflow_core::store::memory::MemoryMaterializedStore;
use wflow_core::store::memory::MemorySnapStore;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

/// A wall clock that advances with real time, so durable deadlines armed against it come due.
fn advancing_wall() -> WallClock {
    let origin = Instant::now();
    Arc::new(move || 1_000 + origin.elapsed().as_millis() as u64)
}

#[tokio::test]
async fn submit_acks_only_after_durable_append_and_materialize() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let host = NativeHost::new(mono(), |_key, _cx, _args| {
        None::<Ready<Result<Json, WflowError>>>
    });
    let (handle, run) = start(
        log.clone(),
        snap.clone(),
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);

    let ack = handle
        .submit(
            "j1",
            WflowTarget::unpinned("w"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    assert_eq!(ack, SubmitAck::Admitted { incarnation: 1 });
    // The ack implies the admission is durable and materialized; the loop may already be
    // granting/spawnning onward, so assert at least the admission, not an exact frontier.
    assert!(mat.applied_lsn(1).await.unwrap() >= 1);
    let page = log.read_range(1, 1, 10).await.unwrap();
    let transition: Transition = serde_json::from_slice(&page.entries[0].bytes).unwrap();
    assert!(matches!(transition, Transition::Admitted { ref key, .. } if key == "j1"));

    let again = handle
        .submit(
            "j1",
            WflowTarget::unpinned("w"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    assert_eq!(again, SubmitAck::AlreadyExists);

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn one_run(world: Arc<AtomicU32>, mut cx: WflowCtx, _args: Json) -> Result<Json, WflowError> {
    let n: u32 = cx
        .run("work", || async {
            world.fetch_add(1, Ordering::SeqCst);
            Ok(7u32)
        })
        .await?;
    Ok(n.to_string())
}

#[tokio::test]
async fn a_one_run_wflow_settles_through_the_full_pipeline() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap.clone(),
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);

    handle
        .submit(
            "j1",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // Await the durable receipt.
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(receipt.steps, 1);
    assert_eq!(
        world.load(Ordering::SeqCst),
        1,
        "the recorded step ran once"
    );

    // The read model is caught up with the log, and the lease slot is free.
    let frontier = log.read_range(1, 1, 1).await.unwrap().frontier_lsn;
    assert_eq!(mat.applied_lsn(1).await.unwrap(), frontier);
    assert!(mat.live_pins(1).await.unwrap().is_empty());

    // The log records the whole path in order.
    let page = log.read_range(1, 1, 100).await.unwrap();
    let kinds: Vec<String> = page
        .entries
        .iter()
        .map(|e| {
            let t: Transition = serde_json::from_slice(&e.bytes).unwrap();
            match t {
                Transition::Admitted { .. } => "Admitted",
                Transition::LeaseGranted { .. } => "LeaseGranted",
                Transition::StepRecorded { .. } => "StepRecorded",
                Transition::Settled { .. } => "Settled",
                other => panic!("unexpected transition {other:?}"),
            }
            .to_owned()
        })
        .collect();
    assert_eq!(
        kinds,
        ["Admitted", "LeaseGranted", "StepRecorded", "Settled"]
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

/// The process dies between the log append and the materialize: the settlement is durable in
/// the log, and the inner store never sees that apply. The restart replays it.
#[tokio::test]
async fn crash_after_append_before_materialize_recovers_without_rerunning() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let real = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let crash = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let faulty = Around {
        inner: real.clone(),
        around: {
            let crash = Arc::clone(&crash);
            move |_: Lsn, transition: &Transition| {
                let settled = matches!(transition, Transition::Settled { key, .. } if key == "j1");
                let crash = Arc::clone(&crash);
                async move {
                    if settled {
                        crash.store(true, Ordering::SeqCst);
                        std::future::pending::<()>().await;
                    }
                }
            }
        },
    };
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap.clone(),
        faulty,
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // Reach the crash point: the settlement is durable in the log, not yet materialized.
    while !crash.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    driver.abort();
    let _crashed = driver.await;
    assert!(
        real.get_receipt(1, "j1").await.unwrap().is_none(),
        "the settlement was never materialized before the crash"
    );
    assert_eq!(world.load(Ordering::SeqCst), 1);

    // Restart on the same ground truth: replay reconstructs the receipt, never rerunning the
    // recorded step.
    let route_world2 = Arc::clone(&world);
    let host2 = NativeHost::new(mono(), move |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::clone(&route_world2), cx, args))
    });
    let (handle2, run2) = start(
        log.clone(),
        snap.clone(),
        real.clone(),
        host2,
        mono(),
        wall(),
        config(),
    );
    let driver2 = tokio::spawn(run2);
    let receipt = loop {
        if let Some(receipt) = real.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(
        world.load(Ordering::SeqCst),
        1,
        "the recorded step was not rerun on recovery"
    );
    drop(handle2);
    assert!(matches!(driver2.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_yield_from_a_revoked_lease_is_dropped_not_applied() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::clone(&route_world), cx, args))
    });
    let mut driver = Driver::boot(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    )
    .await
    .unwrap();
    let mut calls = Pool::default();
    calls.extend(driver.flush());

    // Admit j1 and grant it a lease, so the partition holds a current attempt.
    let (reply, _rx) = oneshot::channel();
    driver
        .input(
            Input::Submit(Submission {
                key: "j1".into(),
                target: WflowTarget::unpinned("echo"),
                args_json: "null".into(),
                priority: 0,
                policy: None,
                retention_ms: 500,
                reply,
            }),
            &mut calls,
        )
        .await
        .unwrap();
    driver.grant_runnable(&mut calls).await.unwrap();
    let lease = match &driver.machine.job("j1").unwrap().phase {
        JobPhase::Running { lease } => *lease,
        other => panic!("expected a running lease, got {other:?}"),
    };
    let frontier = log.read_range(1, 1, 1).await.unwrap().frontier_lsn;

    // Park a real session for the current lease, then report a finish under a stale lease: a
    // higher generation the partition revoked and never regranted to this session.
    let start = driver.start_for("j1", lease);
    let session = driver.host.spawn(start).await.unwrap();
    driver.sessions.insert("j1".into(), (lease, session));
    let stale = Lease {
        generation: lease.generation + 1,
        ..lease
    };
    driver
        .on_yield(
            "j1".into(),
            stale,
            Yield::Finished {
                steps: 1,
                result: Ok("99".into()),
            },
            &mut calls,
        )
        .await
        .unwrap();

    // A session parked under the current lease is not a stale report's to end: it stays.
    assert!(
        driver
            .sessions
            .get("j1")
            .is_some_and(|(held, _)| *held == lease),
        "the session of the current lease is kept"
    );
    assert_eq!(
        log.read_range(1, 1, 1).await.unwrap().frontier_lsn,
        frontier
    );
    assert!(mat.get_receipt(1, "j1").await.unwrap().is_none());
    assert!(matches!(
        &driver.machine.job("j1").unwrap().phase,
        JobPhase::Running { lease: l } if *l == lease
    ));
    assert_eq!(
        world.load(Ordering::SeqCst),
        0,
        "the stale finish ran no closure"
    );
}

async fn sleep_then_effect(
    world: Arc<AtomicU32>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    cx.sleep(Duration::from_millis(30)).await;
    let n: u32 = cx
        .run("work", || async {
            world.fetch_add(1, Ordering::SeqCst);
            Ok(7u32)
        })
        .await?;
    Ok(n.to_string())
}

#[tokio::test]
async fn a_timer_wait_fires_and_the_wflow_goes_on() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "sleeper").then(|| sleep_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        advancing_wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("sleeper"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // The sleep parks the job; the durable timer fires it and the wflow runs its effect once.
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(receipt.steps, 2, "a sleep step and a run step");
    assert_eq!(world.load(Ordering::SeqCst), 1);

    let page = log.read_range(1, 1, 100).await.unwrap();
    let kinds: Vec<String> = page
        .entries
        .iter()
        .map(|e| {
            let t: Transition = serde_json::from_slice(&e.bytes).unwrap();
            match t {
                Transition::Admitted { .. } => "Admitted",
                Transition::LeaseGranted { .. } => "LeaseGranted",
                Transition::WaitRegistered { .. } => "WaitRegistered",
                Transition::WaitResolved { .. } => "WaitResolved",
                Transition::StepRecorded { .. } => "StepRecorded",
                Transition::Settled { .. } => "Settled",
                other => panic!("unexpected transition {other:?}"),
            }
            .to_owned()
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "Admitted",
            "LeaseGranted",
            "WaitRegistered",
            "WaitResolved",
            "StepRecorded",
            "Settled"
        ]
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn fails_once(
    first: Arc<AtomicU32>,
    second_calls: Arc<AtomicU32>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    // Step 0: a durable effect that must run exactly once across attempts.
    let a: u32 = cx
        .run("first", || async {
            first.fetch_add(1, Ordering::SeqCst);
            Ok(1u32)
        })
        .await?;
    // Step 1: transient on the first attempt, succeeds on the next.
    let call = second_calls.fetch_add(1, Ordering::SeqCst);
    let b: u32 = cx
        .run("second", || async move {
            if call == 0 {
                Err(WflowError::Transient(color_eyre::eyre::eyre!("boom")))
            } else {
                Ok(2u32)
            }
        })
        .await?;
    Ok((a + b).to_string())
}

#[tokio::test]
async fn a_transient_failure_retries_and_replays_recorded_steps() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let first = Arc::new(AtomicU32::new(0));
    let second_calls = Arc::new(AtomicU32::new(0));
    let route_first = Arc::clone(&first);
    let route_second = Arc::clone(&second_calls);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "flaky").then(|| {
            fails_once(
                Arc::clone(&route_first),
                Arc::clone(&route_second),
                cx,
                args,
            )
        })
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        advancing_wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("flaky"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("3".into()));
    assert_eq!(
        first.load(Ordering::SeqCst),
        1,
        "the recorded first step was replayed, not rerun"
    );
    assert_eq!(
        second_calls.load(Ordering::SeqCst),
        2,
        "the failing step ran twice: fail then success"
    );

    let page = log.read_range(1, 1, 100).await.unwrap();
    let kinds: Vec<String> = page
        .entries
        .iter()
        .map(|e| {
            let t: Transition = serde_json::from_slice(&e.bytes).unwrap();
            format!("{t:?}")
                .split([' ', '{', '('])
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert!(kinds.iter().any(|k| k == "RetryScheduled"));
    assert!(kinds.iter().any(|k| k == "RetryFired"));
    assert_eq!(
        kinds
            .iter()
            .filter(|k| k.as_str() == "LeaseGranted")
            .count(),
        2,
        "a fresh lease per attempt"
    );
    assert_eq!(
        kinds
            .iter()
            .filter(|k| k.as_str() == "StepRecorded")
            .count(),
        2
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn recv_then_effect(
    world: Arc<AtomicU32>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    let msg: String = cx.recv("go").await?;
    let n: u32 = cx
        .run("work", || async {
            world.fetch_add(1, Ordering::SeqCst);
            Ok(7u32)
        })
        .await?;
    Ok(format!("{msg}:{n}"))
}

#[tokio::test]
async fn a_signal_resolves_a_parked_recv() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "receiver").then(|| recv_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("receiver"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // Wait until the job parks on the signal, then deliver a value to it.
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Waiting { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    let ack = handle.signal("j1", "go", "m1", "\"hello\"".into()).await;
    assert_eq!(ack, SignalAck::Delivered);

    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("hello:7".into()));
    assert_eq!(world.load(Ordering::SeqCst), 1);

    // A settled job is gone from the partition: a late signal is rejected, not queued.
    let again = handle.signal("j1", "go", "m1", "\"hello\"".into()).await;
    assert_eq!(again, SignalAck::Rejected(RejectReason::UnknownJob));

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_signal_queued_before_recv_is_deduped() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "receiver").then(|| recv_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("receiver"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Waiting { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    // A value for a signal the job is not parked on is queued, and its id deduped.
    assert_eq!(
        handle.signal("j1", "other", "x1", "\"v\"".into()).await,
        SignalAck::Queued
    );
    assert_eq!(
        handle.signal("j1", "other", "x1", "\"v\"".into()).await,
        SignalAck::Duplicate
    );
    // The parked signal still delivers and settles the job.
    assert_eq!(
        handle.signal("j1", "go", "m1", "\"hello\"".into()).await,
        SignalAck::Delivered
    );
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("hello:7".into()));

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn promise_then_effect(
    world: Arc<AtomicU32>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    let v: u32 = cx.promise("ready").await?;
    let n: u32 = cx
        .run("work", || async {
            world.fetch_add(1, Ordering::SeqCst);
            Ok(7u32)
        })
        .await?;
    Ok((v + n).to_string())
}

#[tokio::test]
async fn a_promise_resolves_a_parked_wait() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "awaiter").then(|| promise_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("awaiter"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Waiting { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    let ack = handle
        .resolve_promise("j1", "ready", PromiseOutcome::Resolved("5".into()))
        .await;
    assert_eq!(ack, PromiseAck::Delivered);

    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("12".into()));
    assert_eq!(world.load(Ordering::SeqCst), 1);

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn fails_then_ok(
    calls: Arc<AtomicU32>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    let n = calls.fetch_add(1, Ordering::SeqCst);
    let v: u32 = cx
        .run("work", || async move {
            if n == 0 {
                Err(WflowError::Transient(color_eyre::eyre::eyre!("boom")))
            } else {
                Ok(7u32)
            }
        })
        .await?;
    Ok(v.to_string())
}

#[tokio::test]
async fn a_paused_backoff_resumes_and_completes() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let route_calls = Arc::clone(&calls);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "flaky").then(|| fails_then_ok(Arc::clone(&route_calls), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        advancing_wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("flaky"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // Catch the job in retry backoff after its first transient failure, then hold it.
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::RetryBackoff { .. })
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(handle.pause("j1", "operator hold").await, PauseAck::Paused);
    assert!(matches!(
        mat.get_job(1, "j1").await.unwrap().unwrap().phase,
        JobPhase::Paused { .. }
    ));
    assert_eq!(handle.pause("j1", "again").await, PauseAck::AlreadyPaused);

    // A paused job makes no progress even past its retry deadline.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(mat.get_receipt(1, "j1").await.unwrap().is_none());

    // Resume regrants and the second attempt succeeds.
    assert_eq!(handle.resume("j1", None).await, ResumeAck::Resumed);
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn gated_then_done(
    released: Arc<AtomicU32>,
    notify: Arc<tokio::sync::Notify>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    let v: u32 = cx
        .run("gate", || async move {
            loop {
                if released.load(Ordering::SeqCst) == 1 {
                    break;
                }
                notify.notified().await;
            }
            Ok(1u32)
        })
        .await?;
    Ok(v.to_string())
}

#[tokio::test]
async fn a_running_session_is_drained_on_pause_and_respawned_on_resume() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let released = Arc::new(AtomicU32::new(0));
    let notify = Arc::new(tokio::sync::Notify::new());
    let route_released = Arc::clone(&released);
    let route_notify = Arc::clone(&notify);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "gated").then(|| {
            gated_then_done(
                Arc::clone(&route_released),
                Arc::clone(&route_notify),
                cx,
                args,
            )
        })
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("gated"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // The gated step is in flight: the job is Running with a live session.
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Running { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(handle.pause("j1", "hold").await, PauseAck::Paused);
    assert!(matches!(
        mat.get_job(1, "j1").await.unwrap().unwrap().phase,
        JobPhase::Paused { .. }
    ));
    // The drained session settles nothing.
    tokio::task::yield_now().await;
    assert!(mat.get_receipt(1, "j1").await.unwrap().is_none());

    // Resume regrants a fresh attempt; release the gate so it completes.
    assert_eq!(handle.resume("j1", None).await, ResumeAck::Resumed);
    released.store(1, Ordering::SeqCst);
    notify.notify_waiters();
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("1".into()));

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_cancel_drains_a_running_session_to_a_cancelled_receipt() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let released = Arc::new(AtomicU32::new(0));
    let notify = Arc::new(tokio::sync::Notify::new());
    let route_released = Arc::clone(&released);
    let route_notify = Arc::clone(&notify);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "gated").then(|| {
            gated_then_done(
                Arc::clone(&route_released),
                Arc::clone(&route_notify),
                cx,
                args,
            )
        })
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("gated"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Running { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    // The live session is drained; the job settles to a cancelled receipt.
    assert_eq!(handle.cancel("j1", "stop").await, CancelAck::Cancelling);
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(
        receipt.outcome,
        JobOutcome::Cancelled {
            reason: "stop".into()
        }
    );
    assert_eq!(
        handle.cancel("j1", "again").await,
        CancelAck::AlreadySettled
    );
    assert_eq!(
        handle.cancel("ghost", "x").await,
        CancelAck::Rejected(RejectReason::UnknownJob)
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_cancel_settles_a_parked_job_at_once() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "receiver").then(|| recv_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("receiver"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Waiting { .. })
        {
            break;
        }
        tokio::task::yield_now().await;
    }

    // A parked session has no in-flight call: the cancel stops it and settles the job before
    // it answers.
    assert_eq!(handle.cancel("j1", "stop").await, CancelAck::Cancelled);
    let receipt = mat.get_receipt(1, "j1").await.unwrap().unwrap();
    assert_eq!(
        receipt.outcome,
        JobOutcome::Cancelled {
            reason: "stop".into()
        }
    );
    assert_eq!(world.load(Ordering::SeqCst), 0, "the effect never ran");

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_cancel_of_a_paused_job_settles_immediately() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let route_calls = Arc::clone(&calls);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "flaky").then(|| fails_then_ok(Arc::clone(&route_calls), cx, args))
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        advancing_wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("flaky"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::RetryBackoff { .. })
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(handle.pause("j1", "hold").await, PauseAck::Paused);

    // A paused job has no session: the cancel settles it at once.
    assert_eq!(handle.cancel("j1", "stop").await, CancelAck::Cancelled);
    let receipt = mat.get_receipt(1, "j1").await.unwrap().unwrap();
    assert_eq!(
        receipt.outcome,
        JobOutcome::Cancelled {
            reason: "stop".into()
        }
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

async fn gated_then_recv_and_promise(
    gate: Arc<tokio::sync::Notify>,
    entered: Arc<tokio::sync::Notify>,
    mut cx: WflowCtx,
    _args: Json,
) -> Result<Json, WflowError> {
    let _: u32 = cx
        .run("gate", || async move {
            entered.notify_one();
            gate.notified().await;
            Ok(1u32)
        })
        .await?;
    let sig: String = cx.recv("go").await?;
    let prom: String = cx.promise("approval").await?;
    Ok(format!("{sig}+{prom}"))
}

#[tokio::test]
async fn pre_queued_signal_and_pre_resolved_promise_resume_immediately_on_wait() {
    use wflow_core::partition::PromiseOutcome;

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let gate = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());
    let host_gate = Arc::clone(&gate);
    let host_entered = Arc::clone(&entered);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "buffered").then(|| {
            gated_then_recv_and_promise(Arc::clone(&host_gate), Arc::clone(&host_entered), cx, args)
        })
    });
    let (handle, run) = start(
        log.clone(),
        snap,
        mat.clone(),
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("buffered"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // Hold the attempt inside its first step so both the signal and promise land in the log
    // before the attempt reaches `recv` and `promise`.
    entered.notified().await;
    assert_eq!(
        handle.signal("j1", "go", "m1", "\"hello\"".into()).await,
        SignalAck::Queued
    );
    assert_eq!(
        handle
            .resolve_promise("j1", "approval", PromiseOutcome::Resolved("\"ok\"".into()),)
            .await,
        PromiseAck::Recorded
    );
    gate.notify_one();

    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("hello+ok".into()));

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn an_inactive_parked_session_gives_up_its_lease_and_the_wait_still_resolves() {
    use wflow_core::partition::JobPhase;

    let mut config = config();
    config.scheduler.inactivity_timeout_ms = 40;
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "receiver").then(|| recv_then_effect(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(log.clone(), snap, mat.clone(), host, mono(), wall(), config);
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("receiver"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;

    // The job parks on a signal with no timeout of its own. The partition's inactivity
    // timeout takes the lease back from the session that stopped making progress.
    loop {
        if let Some(job) = mat.get_job(1, "j1").await.unwrap()
            && matches!(job.phase, JobPhase::Waiting { lease: None, .. })
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // The wait is still registered without a session: the value resolves it, and a fresh
    // attempt replays up to it and goes on.
    assert_eq!(
        handle.signal("j1", "go", "m1", "\"hello\"".into()).await,
        SignalAck::Delivered
    );
    let receipt = loop {
        if let Some(receipt) = mat.get_receipt(1, "j1").await.unwrap() {
            break receipt;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(receipt.outcome, JobOutcome::Completed("hello:7".into()));
    assert_eq!(world.load(Ordering::SeqCst), 1);

    // Giving up a lease is not a failure: the job never entered retry backoff.
    let page = log.read_range(1, 1, 100).await.unwrap();
    let names: Vec<String> = page
        .entries
        .iter()
        .map(|e| {
            let t: Transition = serde_json::from_slice(&e.bytes).unwrap();
            format!("{t:?}")
                .split([' ', '{', '('])
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert!(names.iter().any(|n| n == "LeaseRevoked"));
    assert!(!names.iter().any(|n| n == "RetryScheduled"));

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn an_abort_timeout_settles_a_cancel_before_the_session_reports() {
    let mut config = config();
    config.scheduler.abort_timeout_ms = 0;
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let released = Arc::new(AtomicU32::new(0));
    let notify = Arc::new(tokio::sync::Notify::new());
    let route_released = Arc::clone(&released);
    let route_notify = Arc::clone(&notify);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "gated").then(|| {
            gated_then_done(
                Arc::clone(&route_released),
                Arc::clone(&route_notify),
                cx,
                args,
            )
        })
    });
    let mut driver = Driver::boot(log.clone(), snap, mat.clone(), host, mono(), wall(), config)
        .await
        .unwrap();
    let mut calls = Pool::default();
    calls.extend(driver.flush());
    let (reply, _rx) = oneshot::channel();
    driver
        .input(
            Input::Submit(Submission {
                key: "j1".into(),
                target: WflowTarget::unpinned("gated"),
                args_json: "null".into(),
                priority: 0,
                policy: None,
                retention_ms: 500,
                reply,
            }),
            &mut calls,
        )
        .await
        .unwrap();
    driver.grant_runnable(&mut calls).await.unwrap();
    calls.extend(driver.flush());
    let (reply, ack) = oneshot::channel();
    // The cancel drains a slot whose call is in flight: from here the loop only waits for
    // that call's report, and nothing polls the pool to make it arrive.
    driver
        .input(
            Input::Cancel {
                key: "j1".into(),
                reason: "stop".into(),
                reply,
            },
            &mut calls,
        )
        .await
        .unwrap();
    assert_eq!(ack.await.unwrap(), CancelAck::Cancelling);
    assert!(!driver.aborts.is_empty(), "the call is still tracked");

    // The abort timeout gives up on the report and settles the job regardless.
    driver.tick(&mut calls).await.unwrap();
    assert_eq!(
        mat.get_receipt(1, "j1").await.unwrap().unwrap().outcome,
        JobOutcome::Cancelled {
            reason: "stop".into()
        }
    );

    // What the cancelled call reports afterwards changes nothing, and is what releases its
    // cancel handle: a report the commit already collected, or the pool's once polled.
    let frontier = log.read_range(1, 1, 1).await.unwrap().frontier_lsn;
    for done in std::mem::take(&mut driver.ended) {
        driver.feed(done, &mut calls).await.unwrap();
    }
    if !driver.aborts.is_empty() {
        let late = calls.next().await;
        driver.feed(late, &mut calls).await.unwrap();
    }
    assert_eq!(
        log.read_range(1, 1, 1).await.unwrap().frontier_lsn,
        frontier
    );
    assert!(driver.aborts.is_empty());
    assert!(driver.in_flight.is_empty());
    assert!(driver.sessions.is_empty());
}

/// Wait for `key` to settle, or fail the test instead of hanging if it never does.
async fn settled(mat: &MemoryMaterializedStore, key: &str) -> wflow_core::partition::Receipt {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(receipt) = mat.get_receipt(1, key).await.unwrap() {
                break receipt;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the job settles")
}

/// Run `key` until `ready`, then drop the driver the way a process dies: nothing it holds
/// runs again and nothing is flushed. The log and the stores are all that survive.
async fn run_until_the_node_dies<R, F>(
    log: &MemoryLogStore,
    mat: &MemoryMaterializedStore,
    make_host: impl Fn() -> NativeHost<R, F>,
    wall: WallClock,
    key: &'static str,
    target: &'static str,
    ready: impl Fn(&wflow_core::partition::Job) -> bool,
) where
    R: Fn(&str, WflowCtx, Json) -> Option<F> + Send + Sync + 'static,
    F: Future<Output = Result<Json, WflowError>> + Send + 'static,
{
    let (handle, run) = start(
        log.clone(),
        MemorySnapStore::new(),
        mat.clone(),
        make_host(),
        mono(),
        wall,
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            key,
            WflowTarget::unpinned(target),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(job) = mat.get_job(1, key).await.unwrap()
                && ready(&job)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the job reaches the state the crash happens in");
    driver.abort();
    let _died = driver.await;
}

#[tokio::test]
async fn a_job_that_was_running_when_the_node_died_is_started_again() {
    use wflow_core::partition::JobPhase;

    let log = MemoryLogStore::new();
    let mat = MemoryMaterializedStore::new();
    let released = Arc::new(AtomicU32::new(0));
    let notify = Arc::new(tokio::sync::Notify::new());
    let host = {
        let released = Arc::clone(&released);
        let notify = Arc::clone(&notify);
        move || {
            let released = Arc::clone(&released);
            let notify = Arc::clone(&notify);
            NativeHost::new(mono(), move |key, cx, args| {
                (key == "gated")
                    .then(|| gated_then_done(Arc::clone(&released), Arc::clone(&notify), cx, args))
            })
        }
    };
    run_until_the_node_dies(&log, &mat, &host, wall(), "j1", "gated", |job| {
        matches!(job.phase, JobPhase::Running { .. })
    })
    .await;
    assert!(mat.get_receipt(1, "j1").await.unwrap().is_none());

    // The lease the dead process held belongs to nobody now: the new one takes it back and
    // starts a fresh attempt.
    let (handle, run) = start(
        log.clone(),
        MemorySnapStore::new(),
        mat.clone(),
        host(),
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(job) = mat.get_job(1, "j1").await.unwrap()
                && matches!(job.phase, JobPhase::Running { .. })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the job is running again");
    released.store(1, Ordering::SeqCst);
    notify.notify_waiters();
    assert_eq!(
        settled(&mat, "j1").await.outcome,
        JobOutcome::Completed("1".into())
    );

    let page = log.read_range(1, 1, 100).await.unwrap();
    let names: Vec<String> = page
        .entries
        .iter()
        .map(|e| {
            let t: Transition = serde_json::from_slice(&e.bytes).unwrap();
            format!("{t:?}")
                .split([' ', '{', '('])
                .next()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        names
            .iter()
            .filter(|n| n.as_str() == "LeaseGranted")
            .count(),
        2,
        "one attempt per process"
    );
    assert_eq!(
        names
            .iter()
            .filter(|n| n.as_str() == "LeaseRevoked")
            .count(),
        1
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_timer_that_was_pending_when_the_node_died_still_fires() {
    use wflow_core::partition::JobPhase;

    // One wall clock for both processes, so the deadline outlives the first one.
    let wall = advancing_wall();
    let log = MemoryLogStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let host = {
        let world = Arc::clone(&world);
        move || {
            let world = Arc::clone(&world);
            NativeHost::new(mono(), move |key, cx, args| {
                (key == "sleeper").then(|| sleep_then_effect(Arc::clone(&world), cx, args))
            })
        }
    };
    run_until_the_node_dies(
        &log,
        &mat,
        &host,
        Arc::clone(&wall),
        "j1",
        "sleeper",
        |job| matches!(job.phase, JobPhase::Waiting { .. }),
    )
    .await;

    let (handle, run) = start(
        log.clone(),
        MemorySnapStore::new(),
        mat.clone(),
        host(),
        mono(),
        Arc::clone(&wall),
        config(),
    );
    let driver = tokio::spawn(run);
    let receipt = settled(&mat, "j1").await;
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(world.load(Ordering::SeqCst), 1);

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_retry_that_was_pending_when_the_node_died_still_fires() {
    use wflow_core::partition::JobPhase;

    let wall = advancing_wall();
    let log = MemoryLogStore::new();
    let mat = MemoryMaterializedStore::new();
    let calls = Arc::new(AtomicU32::new(0));
    let host = {
        let calls = Arc::clone(&calls);
        move || {
            let calls = Arc::clone(&calls);
            NativeHost::new(mono(), move |key, cx, args| {
                (key == "flaky").then(|| fails_then_ok(Arc::clone(&calls), cx, args))
            })
        }
    };
    run_until_the_node_dies(&log, &mat, &host, Arc::clone(&wall), "j1", "flaky", |job| {
        matches!(job.phase, JobPhase::RetryBackoff { .. })
    })
    .await;

    let (handle, run) = start(
        log.clone(),
        MemorySnapStore::new(),
        mat.clone(),
        host(),
        mono(),
        Arc::clone(&wall),
        config(),
    );
    let driver = tokio::spawn(run);
    let receipt = settled(&mat, "j1").await;
    assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the step fails once, then passes"
    );

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_receipt_kept_across_a_restart_is_pruned_when_its_retention_expires() {
    // A clock the test sets, so the retention cannot elapse under the first process and the
    // second one is provably the one that prunes.
    let now = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
    let wall: WallClock = {
        let now = Arc::clone(&now);
        Arc::new(move || now.load(Ordering::SeqCst))
    };
    let log = MemoryLogStore::new();
    // One snapshot store for both processes: the log is trimmed behind the snapshot the
    // first one takes, so the second needs that snapshot to rebuild.
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let world = Arc::new(AtomicU32::new(0));
    let host = {
        let world = Arc::clone(&world);
        move || {
            let world = Arc::clone(&world);
            NativeHost::new(mono(), move |key, cx, args| {
                (key == "echo").then(|| one_run(Arc::clone(&world), cx, args))
            })
        }
    };
    let (handle, run) = start(
        log.clone(),
        snap.clone(),
        mat.clone(),
        host(),
        mono(),
        Arc::clone(&wall),
        config(),
    );
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            50,
        )
        .await;
    assert_eq!(settled(&mat, "j1").await.retained_until_ms, 1_050);
    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));

    // A fresh process still answers for the receipt: the key is still taken.
    let (handle, run) = start(
        log.clone(),
        snap.clone(),
        mat.clone(),
        host(),
        mono(),
        Arc::clone(&wall),
        config(),
    );
    let driver = tokio::spawn(run);
    assert!(mat.get_receipt(1, "j1").await.unwrap().is_some());
    assert_eq!(
        handle
            .submit(
                "j1",
                WflowTarget::unpinned("echo"),
                "null".into(),
                0,
                None,
                50,
            )
            .await,
        SubmitAck::AlreadyExists
    );

    // Past the retention, the receipt the first process left is pruned and the key is free.
    now.store(1_050, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if mat.get_receipt(1, "j1").await.unwrap().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the receipt is pruned");
    assert_eq!(
        handle
            .submit(
                "j1",
                WflowTarget::unpinned("echo"),
                "null".into(),
                0,
                None,
                50,
            )
            .await,
        SubmitAck::Admitted { incarnation: 2 },
        "a pruned key can be admitted again, under a new incarnation"
    );
    assert_eq!(world.load(Ordering::SeqCst), 2);

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

/// Start a driver over `log` and `snap` whose read model is `mat`, and run the given `echo`
/// jobs to their receipts under it.
async fn run_jobs(
    log: MemoryLogStore,
    snap: MemorySnapStore,
    mat: MemoryMaterializedStore,
    config: DriverConfig,
    keys: &[&'static str],
    wall: WallClock,
) -> (
    tokio::task::JoinHandle<DriverExit>,
    PartitionHandle,
    Arc<AtomicU32>,
) {
    let world = Arc::new(AtomicU32::new(0));
    let route_world = Arc::clone(&world);
    let host = NativeHost::new(mono(), move |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::clone(&route_world), cx, args))
    });
    let (handle, run) = start(log, snap, mat.clone(), host, mono(), wall, config);
    let driver = tokio::spawn(run);
    for key in keys {
        handle
            .submit(
                *key,
                WflowTarget::unpinned("echo"),
                "null".into(),
                0,
                None,
                500,
            )
            .await;
        settled(&mat, key).await;
    }
    (driver, handle, world)
}

#[tokio::test]
async fn a_snapshot_is_taken_at_the_threshold_and_the_log_trimmed_behind_it() {
    let mut config = config();
    config.compactor.snapshot_every_transitions = 6;
    config.compactor.trim_page_size = 3;
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let (driver, handle, world) = run_jobs(
        log.clone(),
        snap.clone(),
        MemoryMaterializedStore::new(),
        config.clone(),
        &["j1"],
        wall(),
    )
    .await;
    assert!(
        snap.load_latest(1).await.unwrap().is_none(),
        "one job is under the threshold"
    );

    // The second job crosses it: the state is snapshotted and the log behind it trimmed,
    // a bounded page at a time.
    handle
        .submit(
            "j2",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let page = log.read_range(1, 1, 1).await.unwrap();
            if page.entries.is_empty() || page.entries[0].lsn > 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the log is trimmed behind the snapshot");
    let snapshot = snap
        .load_latest(1)
        .await
        .unwrap()
        .expect("a snapshot is committed");
    // Six transitions are durable once the second job is admitted and granted.
    assert!(
        snapshot.cut_lsn >= 6,
        "it is taken as soon as the threshold is crossed"
    );
    assert_eq!(world.load(Ordering::SeqCst), 2, "each job's step ran once");
    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));

    // A new process rebuilds a fresh read model from the snapshot and the log that is left.
    let rebuilt = MemoryMaterializedStore::new();
    let (driver2, handle2, _world2) = run_jobs(
        log.clone(),
        snap.clone(),
        rebuilt.clone(),
        config,
        &["j3"],
        wall(),
    )
    .await;
    for key in ["j1", "j2", "j3"] {
        assert!(
            rebuilt.get_receipt(1, key).await.unwrap().is_some(),
            "{key}'s receipt survived the trim"
        );
    }

    drop(handle2);
    assert!(matches!(driver2.await.unwrap(), DriverExit::Stopped));
}

/// The loop's monotonic time is read through the injected clock. One that runs ahead of the
/// process's own, as a paused simulated clock does, must still age a dirty log into a
/// snapshot: `Instant::elapsed` reads zero against such a clock for the whole run, and the
/// loop then spins on a deadline that never comes due.
#[tokio::test]
async fn monotonic_time_is_read_through_the_injected_clock() {
    let mut config = config();
    config.compactor.snapshot_max_dirty_age_ms = 60_000;
    let ahead = Arc::new(AtomicU64::new(0));
    let mono: Clock = {
        let ahead = Arc::clone(&ahead);
        Arc::new(move || Instant::now() + Duration::from_millis(ahead.load(Ordering::SeqCst)))
    };
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let host = NativeHost::new(Arc::clone(&mono), |key, cx, args| {
        (key == "echo").then(|| one_run(Arc::new(AtomicU32::new(0)), cx, args))
    });
    let (handle, run) = start(log, snap.clone(), mat.clone(), host, mono, wall(), config);
    let driver = tokio::spawn(run);
    handle
        .submit(
            "j1",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while mat.get_receipt(1, "j1").await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the job settles");
    assert!(
        snap.load_latest(1).await.unwrap().is_none(),
        "a log dirty for under the age limit is not snapshotted"
    );

    // The clock moves ten minutes into what the process would call its future; the next
    // input wakes the loop, which reads the age through the clock.
    ahead.store(10 * 60_000, Ordering::SeqCst);
    handle
        .submit(
            "j2",
            WflowTarget::unpinned("echo"),
            "null".into(),
            0,
            None,
            500,
        )
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while snap.load_latest(1).await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the dirty age is measured by the injected clock");

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

#[tokio::test]
async fn a_clean_stop_takes_a_final_snapshot() {
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let (driver, handle, _world) = run_jobs(
        log.clone(),
        snap.clone(),
        MemoryMaterializedStore::new(),
        config(),
        &["j1"],
        wall(),
    )
    .await;
    let frontier = log.read_range(1, 1, 1).await.unwrap().frontier_lsn;
    assert!(snap.load_latest(1).await.unwrap().is_none());

    // The last holder of the partition lets go: everything is snapshotted before the loop ends.
    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
    let snapshot = snap
        .load_latest(1)
        .await
        .unwrap()
        .expect("a final snapshot is committed on a clean stop");
    assert_eq!(snapshot.cut_lsn, frontier);
}
