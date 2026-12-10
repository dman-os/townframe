//! End-to-end tests of the driver: kit law 9 against a store that takes a turn a pooled call
//! holds, and deterministic simulations of a partition under seeded trouble.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use big_automata::kit::calls::turn::OneTurn;
use sim_rs::Streams;
use sim_rs::VirtualClock;
use sim_rs::World;
use sim_rs::assert_replays;
use tokio::sync::Notify;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::JobPhase;
use wflow_core::partition::Lsn;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::store::LogStore;
use wflow_core::store::MaterializedStore;
use wflow_core::store::memory::MemoryLogStore;
use wflow_core::store::memory::MemoryMaterializedStore;
use wflow_core::store::memory::MemorySnapStore;
use wflow_wdk::Json;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

use crate::driver::CancelAck;
use crate::driver::DriverConfig;
use crate::driver::DriverExit;
use crate::driver::PartitionHandle;
use crate::driver::SubmitAck;
use crate::driver::WallClock;
use crate::driver::start;
use crate::host::NativeHost;
use crate::support::Around;
use crate::support::config;
use crate::support::mono;
use crate::support::wall;

/// A wflow of one step whose effect takes `turn` to run, the way a pooled call takes a
/// database's single writer for its statements. `attempts` counts the effects that reached it.
async fn takes_the_turn(
    mut cx: WflowCtx,
    turn: OneTurn,
    attempts: Arc<AtomicU32>,
) -> Result<Json, WflowError> {
    let n: u32 = cx
        .run("work", move || {
            attempts.fetch_add(1, Ordering::SeqCst);
            async move { turn.hold(0, async { Ok(7u32) }).await }
        })
        .await?;
    Ok(n.to_string())
}

/// Submit one job of the `taker` wflow and await its durable ack.
async fn submit(handle: &PartitionHandle, key: &'static str) -> SubmitAck {
    handle
        .submit(
            key,
            WflowTarget::unpinned("taker"),
            "null".into(),
            0,
            None,
            500,
        )
        .await
}

/// Kit law 9: the loop's inline store await is driven beside its pool. A task outside the driver
/// holds `turn` until released, the way a connection is held elsewhere. Two sessions' effects
/// queue for it first; then a third job is admitted, and the read model takes the turn for that
/// one apply inline, behind them. Once the holder lets go, the turn is the first effect's, and
/// it is the effect's to give back, which it only does when polled. A loop that awaits its store
/// inline without driving its pool never polls it, and the apply never completes.
#[tokio::test]
async fn an_inline_store_wait_queued_behind_a_pooled_call_is_served() {
    let turn = OneTurn::default();
    let attempts = Arc::new(AtomicU32::new(0));
    let release = Arc::new(Notify::new());
    let holder = tokio::spawn({
        let turn = turn.clone();
        let release = Arc::clone(&release);
        async move { turn.take(async move { release.notified().await }).await }
    });
    while !turn.is_held() {
        tokio::task::yield_now().await;
    }

    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let host = NativeHost::new(mono(), {
        let turn = turn.clone();
        let attempts = Arc::clone(&attempts);
        move |key, cx, _args| {
            (key == "taker").then(|| takes_the_turn(cx, turn.clone(), Arc::clone(&attempts)))
        }
    });
    let read_turn = turn.clone();
    let applied = Arc::new(AtomicU32::new(0));
    let hooked = Arc::clone(&applied);
    let (handle, run) = start(
        log,
        snap,
        Around {
            inner: mat.clone(),
            around: move |_: Lsn, transition: &Transition| {
                // Only the third job's admission takes the turn; every other apply goes through.
                let third =
                    matches!(transition, Transition::Admitted { key, .. } if key == "taker-c");
                let turn = read_turn.clone();
                let hooked = Arc::clone(&hooked);
                async move {
                    if third {
                        hooked.fetch_add(1, Ordering::SeqCst);
                        turn.take(async {}).await;
                    }
                }
            },
        },
        host,
        mono(),
        wall(),
        config(),
    );
    let driver = tokio::spawn(run);
    let submit = |key: &'static str| submit(&handle, key);
    for key in ["taker-a", "taker-b"] {
        submit(key).await;
    }
    // Both effects reached the turn and queue for it, ahead of what follows.
    while attempts.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }

    // The third job's admission is applied inline, behind the queued effects.
    let admitted = {
        let third = submit("taker-c");
        tokio::pin!(third);
        let queued = async {
            while applied.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            ack = &mut third => panic!("admitted without the turn: {ack:?}"),
            () = queued => {}
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut third)
                .await
                .is_err(),
            "the inline apply waits behind the queued effects"
        );

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), &mut third)
            .await
            .expect("the holder let go and the queued effects were polled")
    };
    assert!(
        matches!(admitted, SubmitAck::Admitted { .. }),
        "the third job is admitted"
    );
    holder.await.unwrap();
    for key in ["taker-a", "taker-b", "taker-c"] {
        let receipt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(receipt) = mat.get_receipt(1, key).await.unwrap() {
                    break receipt;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{key}'s step is recorded"));
        assert_eq!(receipt.outcome, JobOutcome::Completed("7".into()));
    }

    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
}

/// How many recorded steps each simulated job has.
const STEPS: u32 = 3;

/// How many jobs one simulated partition is given.
const JOBS: u32 = 6;

/// What the seeded stream decides happens to one attempt at one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    /// The effect answers at once.
    Now,
    /// The effect answers after a while.
    Slow(Duration),
    /// The effect fails; another attempt may get past it.
    Fails,
    /// The effect never answers: only a cancel or a dead process ends the attempt.
    Hangs,
}

impl Trouble {
    fn draw(streams: &Streams, label: String) -> Self {
        match streams.fork(label).word() % 10 {
            0..=4 => Self::Now,
            5..=6 => Self::Slow(Duration::from_millis(700)),
            7..=8 => Self::Fails,
            _ => Self::Hangs,
        }
    }
}

/// How many times each step's effect ran.
type Effects = Arc<Mutex<BTreeMap<String, u32>>>;

/// A wflow of [`STEPS`] recorded steps under seeded trouble. Odd-numbered jobs spend their
/// second step waiting for a signal, so some park until the scenario sends one, or lose their
/// lease to the inactivity timeout first.
async fn troubled(
    mut cx: WflowCtx,
    streams: Streams,
    effects: Effects,
) -> Result<Json, WflowError> {
    // The job id is `<job key>#<incarnation>`; the job keys are `job<index>`.
    let job = cx
        .job_id()
        .split('#')
        .next()
        .expect("a job id has an incarnation")
        .to_owned();
    let index: u32 = job["job".len()..].parse().expect("jobs are numbered");
    let mut sum = 0u32;
    for step in 0..STEPS {
        if step == 1 && index % 2 == 1 {
            sum += cx.recv::<u32>("go").await?;
            continue;
        }
        // Each attempt at a step draws afresh, and the same attempt draws the same in a replay.
        let label = {
            let mut effects = effects.lock().unwrap();
            let attempts = effects.entry(format!("{job}/{step}")).or_default();
            *attempts += 1;
            format!("{job}/{step}/{attempts}")
        };
        let trouble = Trouble::draw(&streams, label);
        let n: u32 = cx
            .run(format!("step{step}"), || async move {
                match trouble {
                    Trouble::Now => {}
                    Trouble::Slow(delay) => tokio::time::sleep(delay).await,
                    Trouble::Fails => {
                        return Err(WflowError::Transient(color_eyre::eyre::eyre!(
                            "seeded failure"
                        )));
                    }
                    Trouble::Hangs => std::future::pending::<()>().await,
                }
                Ok(1u32)
            })
            .await?;
        sum += n;
    }
    Ok(sum.to_string())
}

/// What a simulated partition went through, for the scenario to check it exercised real trouble.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Report {
    /// Steps run again because an attempt at them failed.
    retries: u32,
    /// Jobs cancelled: each had a session that had to be stopped.
    cancels: u32,
    /// Jobs whose parked session gave up its lease to the inactivity timeout.
    lapsed: u32,
    /// Processes that died with the partition open.
    crashes: u32,
    /// Receipts written in the end.
    settled: u32,
    /// Jobs left waiting for a signal that never came.
    parked: u32,
}

/// The clocks a driver reads inside the simulation: the world's monotonic clock, and a wall
/// clock in milliseconds from the world's epoch.
fn clocks(clock: VirtualClock) -> (big_automata::kit::Clock, WallClock) {
    let mono = Arc::new(move || clock.now());
    let wall = Arc::new(move || {
        u64::try_from(VirtualClock::WALL_EPOCH as i64 * 1_000).expect("the epoch fits")
            + u64::try_from(clock.elapsed().as_millis()).expect("time is positive")
    });
    (mono, wall)
}

fn trouble_config() -> DriverConfig {
    let mut config = config();
    config.scheduler.inactivity_timeout_ms = 5_000;
    config.scheduler.abort_timeout_ms = 2_000;
    config.compactor.snapshot_every_transitions = 7;
    config.compactor.trim_page_size = 3;
    config
}

/// The jobs of the partition that have a session, as the read model sees them.
async fn running(mat: &MemoryMaterializedStore) -> Vec<(String, JobPhase)> {
    mat.load_active_jobs(1)
        .await
        .unwrap()
        .into_iter()
        .filter(|(_, job)| job.current_lease().is_some())
        .map(|(key, job)| (key, job.phase))
        .collect()
}

/// Let virtual time pass until no job has had a session for two checks in a row, or a quarter of
/// an hour goes by. A job whose effect never answers keeps its session for good.
async fn settle_down(mat: &MemoryMaterializedStore) -> bool {
    let mut idle_checks = 0;
    for _ in 0..900 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        idle_checks = if running(mat).await.is_empty() {
            idle_checks + 1
        } else {
            0
        };
        if idle_checks >= 2 {
            return true;
        }
    }
    false
}

/// One simulated process: its driver, and the handle its caller drives it with.
type Process = (PartitionHandle, tokio::task::JoinHandle<DriverExit>);

/// Run one partition under seeded trouble: failing, slow and hung steps, signals that come late
/// or never, processes that die with jobs mid-run, then a clean stop. Check what must hold of
/// the result, and say what the partition went through.
async fn under_trouble(world: World) -> Report {
    let (mono, wall) = clocks(world.clock);
    let streams = world.streams;
    let effects: Effects = Default::default();
    let log = MemoryLogStore::new();
    let snap = MemorySnapStore::new();
    let mat = MemoryMaterializedStore::new();
    let make_host = || {
        let effects = Arc::clone(&effects);
        NativeHost::new(Arc::clone(&mono), move |key, cx, _args| {
            (key == "job").then(|| {
                let effects = Arc::clone(&effects);
                troubled(cx, streams, effects)
            })
        })
    };
    let boot = || {
        let (handle, run) = start(
            log.clone(),
            snap.clone(),
            mat.clone(),
            make_host(),
            Arc::clone(&mono),
            Arc::clone(&wall),
            trouble_config(),
        );
        (handle, tokio::spawn(run))
    };
    let mut report = Report::default();
    let mut process = boot();

    for index in 0..JOBS {
        let key = format!("job{index}");
        let ack = process
            .0
            .submit(
                key.clone(),
                WflowTarget::unpinned("job"),
                "null".into(),
                0,
                None,
                3_600_000,
            )
            .await;
        world.trace.record(&partition(), "submit", &(key, ack));
    }

    stir_trouble(&world, &streams, &mat, &mut process, &mut report, boot).await;
    let (handle, driver) = process;
    wind_down(&world, &mat, &handle, &mut report).await;

    // Put the partition down cleanly, then check what must hold.
    drop(handle);
    assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
    check_laws(&world, &log, &mat, &effects, &mut report).await;
    report
}

/// The seeded schedule of trouble: signals on time and late, then processes that die with jobs
/// mid-run. A dead process's stores are what the next one opens.
async fn stir_trouble(
    world: &World,
    streams: &Streams,
    mat: &MemoryMaterializedStore,
    process: &mut Process,
    report: &mut Report,
    boot: impl Fn() -> Process,
) {
    let partition = partition();
    let beats = 4 + streams.fork("beats").word() % 5;
    for beat in 0..beats {
        let pause = streams.fork(format!("pause/{beat}")).word() % 2_500;
        tokio::time::sleep(Duration::from_millis(300 + pause)).await;
        match streams.fork(format!("action/{beat}")).word() % 3 {
            0 => {
                let index = streams.fork(format!("signal job/{beat}")).word() % u64::from(JOBS);
                let key = format!("job{index}");
                let value = streams.fork(format!("signal value/{beat}")).word() % 100;
                let ack = process
                    .0
                    .signal(key.clone(), "go", format!("beat-{beat}"), value.to_string())
                    .await;
                world.trace.record(&partition, "signal", &(key, value, ack));
            }
            1 => {
                // A signal to a job whose parked session already gave up its lease.
                let lapsed = mat
                    .load_active_jobs(1)
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|(_, job)| matches!(job.phase, JobPhase::Waiting { lease: None, .. }))
                    .map(|(key, _)| key);
                if let Some(key) = lapsed {
                    report.lapsed += 1;
                    let ack = process
                        .0
                        .signal(key.clone(), "go", format!("late-{beat}"), "1".to_string())
                        .await;
                    world.trace.record(&partition, "late signal", &(key, ack));
                }
            }
            _ => {}
        }
    }
    report.crashes = u32::try_from(streams.fork("crashes").word() % 3).unwrap();
    for crash in 0..report.crashes {
        let at = streams.fork(format!("crash at/{crash}")).word() % 4_000;
        tokio::time::sleep(Duration::from_millis(900 + at)).await;
        let (handle, driver) = std::mem::replace(process, boot());
        world.trace.record(&partition, "crash", &running(mat).await);
        drop(handle);
        driver.abort();
        let _died = driver.await;
    }
}

/// Let what can finish finish. A job whose effect never answers is cancelled, which has to stop
/// its session; a job paused by exhausting its retries is resumed once.
async fn wind_down(
    world: &World,
    mat: &MemoryMaterializedStore,
    handle: &PartitionHandle,
    report: &mut Report,
) {
    let partition = partition();
    if !settle_down(mat).await {
        for (key, phase) in running(mat).await {
            let ack = handle.cancel(key.clone(), "wrapped up").await;
            world
                .trace
                .record(&partition, "cancel", &(&key, &phase, &ack));
            match phase {
                // A parked session is dropped at once; the job settles before the reply.
                JobPhase::Waiting { .. } => assert_eq!(ack, CancelAck::Cancelled, "{key}"),
                _ => assert_eq!(ack, CancelAck::Cancelling, "{key}"),
            }
            report.cancels += 1;
        }
        assert!(settle_down(mat).await, "a cancelled session stops");
    }
    for (key, job) in mat.load_active_jobs(1).await.unwrap() {
        if let JobPhase::Paused { reason } = job.phase {
            let ack = handle.resume(key.clone(), None).await;
            world
                .trace
                .record(&partition, "resume", &(key, reason, ack));
        }
    }
    assert!(settle_down(mat).await, "a resumed job comes to rest");
}

/// What must hold once the partition has stopped cleanly: the read model is caught up with the
/// log, no job holds a lease, and every step a completed job recorded ran its effect.
async fn check_laws(
    world: &World,
    log: &MemoryLogStore,
    mat: &MemoryMaterializedStore,
    effects: &Effects,
    report: &mut Report,
) {
    let partition = partition();
    let frontier = log.read_range(1, 1, 1).await.unwrap().frontier_lsn;
    assert_eq!(
        mat.applied_lsn(1).await.unwrap(),
        frontier,
        "the read model is caught up with the log"
    );
    for (key, job) in mat.load_active_jobs(1).await.unwrap() {
        assert!(
            job.current_lease().is_none(),
            "{key} still holds a lease after a clean stop: {:?}",
            job.phase
        );
        if matches!(job.phase, JobPhase::Waiting { lease: None, .. }) {
            report.parked += 1;
        }
    }
    for index in 0..JOBS {
        let key = format!("job{index}");
        let Some(receipt) = mat.get_receipt(1, key.as_str()).await.unwrap() else {
            continue;
        };
        report.settled += 1;
        if let JobOutcome::Completed(sum) = &receipt.outcome {
            // Every recorded step of a completed job ran its effect at least once, and a job
            // that never waited for a signal counts each of its steps once.
            let effects = effects.lock().unwrap();
            for step in 0..STEPS {
                if step == 1 && index % 2 == 1 {
                    continue;
                }
                assert!(
                    effects
                        .get(&format!("{key}/{step}"))
                        .is_some_and(|ran| *ran >= 1),
                    "{key}'s step {step} is recorded, so its effect ran"
                );
            }
            if index % 2 == 0 {
                assert_eq!(
                    *sum,
                    STEPS.to_string(),
                    "{key}'s result counts each of its steps"
                );
            }
        }
        world
            .trace
            .record(&partition, "receipt", &(key, &receipt.outcome));
    }
    report.retries = effects
        .lock()
        .unwrap()
        .values()
        .map(|ran| ran.saturating_sub(1))
        .sum();
    world.trace.record(&partition, "report", report);
}

/// The trace's node name: one simulated partition.
fn partition() -> Arc<str> {
    "partition".into()
}

#[test]
fn a_partition_under_seeded_trouble_replays_and_keeps_its_laws() {
    let mut seen = Report::default();
    for seed in 1..=8 {
        let (report, _) = sim_rs::run(seed, |world| async move { under_trouble(world).await });
        seen.retries += report.retries;
        seen.cancels += report.cancels;
        seen.lapsed += report.lapsed;
        seen.crashes += report.crashes;
        seen.settled += report.settled;
        seen.parked += report.parked;
        assert_replays(seed, |world| async move {
            under_trouble(world).await;
        });
    }
    // The seeds put the partition through each kind of trouble, so the laws above were checked
    // against it and not around it.
    assert!(seen.retries > 0, "some step failed and was retried");
    assert!(seen.cancels > 0, "some hung session was cancelled");
    assert!(seen.lapsed > 0, "some parked session gave up its lease");
    assert!(seen.crashes > 0, "some process died mid-run");
    assert!(seen.parked > 0, "some job is still waiting for a signal");
}
