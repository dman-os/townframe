//! The workflow's dedicated worker: shared store laws and one durable workflow driven through a
//! clean close, a reopen, a page reload while parked, and another reload after settlement.
//!
//! Every assertion that passes is posted as `{"step": ...}`. The first incarnation ends with
//! `ready_to_reload`; later incarnations end with `done`. Assertions and storage faults panic so
//! the page reports a failure instead of accepting a quiet wrong answer.
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use big_automata::kit::Clock;
use sqlite_rs::WebDb;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use web_sys::DedicatedWorkerGlobalScope;
use wflow_core::activation::ActivationConfig;
use wflow_core::compactor::CompactorConfig;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::partition::Job;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::JobPhase;
use wflow_core::partition::Receipt;
use wflow_core::partition::WflowTarget;
use wflow_core::scheduler::SchedulerConfig;
use wflow_core::store::MaterializedStore;
use wflow_core::store::laws::assert_log_store_laws;
use wflow_core::store::laws::assert_materialized_and_rebuild_laws;
use wflow_core::store::laws::assert_snap_store_laws;
use wflow_driver::driver::DriverConfig;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::PartitionHandle;
use wflow_driver::driver::SignalAck;
use wflow_driver::driver::SubmitAck;
use wflow_driver::driver::WallClock;
use wflow_driver::host::NativeHost;
use wflow_sqlite::SqliteMaterializedStore;
use wflow_sqlite::SqliteWflowStore;
use wflow_wdk::Json;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::Wait;

const LEADER_LOCK: &str = "wflow-web";
const PARTITION: u64 = 1;
const JOB: &str = "browser-opfs";
const WFLOW: &str = "browser_recovery";
const SIGNAL: &str = "browser-signal";
const MESSAGE_ID: &str = "browser-signal-1";
const RETENTION_MS: u64 = 60 * 60 * 1000;

fn scope() -> DedicatedWorkerGlobalScope {
    js_sys::global().unchecked_into()
}

fn post(message: serde_json::Value) {
    scope()
        .post_message(&JsValue::from_str(&message.to_string()))
        .expect("the page takes a message");
}

fn passed(step: &str) {
    post(serde_json::json!({ "step": step }));
}

/// Tells the page the worker is going down, and why.
pub fn failed(reason: &str) {
    post(serde_json::json!({ "failed": reason }));
}

/// Waits until this worker owns the OPFS files, then holds the lock for the worker's lifetime. A
/// replacement worker started by a reload waits here while the old worker is torn down.
async fn lead() {
    let (granted, turn) = async_channel::bounded::<()>(1);
    let hold = Closure::once_into_js(move |_lock: JsValue| {
        granted.try_send(()).expect("the worker waits for its turn");
        // Never settles: the lock is held for the life of the worker.
        js_sys::Promise::new(&mut |_, _| {})
    });
    // web-sys keeps the Web Locks API behind its unstable-API cfg, so it is called through js-sys.
    let locks = js_sys::Reflect::get(&scope().navigator(), &"locks".into())
        .expect("the navigator answers a property read");
    assert!(
        !locks.is_undefined() && !locks.is_null(),
        "a worker navigator has the Web Locks API"
    );
    let request: js_sys::Function = js_sys::Reflect::get(&locks, &"request".into())
        .expect("locks has request")
        .unchecked_into();
    let asked: js_sys::Promise = request
        .call2(&locks, &LEADER_LOCK.into(), &hold)
        .expect("the lock request is made")
        .unchecked_into();
    // A rejected request never grants the lock, so the worker would wait here silently and the page
    // would sit at `running` until the test times out. The panic hook tells the page why instead.
    let rejected = Closure::once(move |reason: JsValue| {
        panic!("the {LEADER_LOCK} lock request was rejected: {reason:?}");
    });
    drop(asked.catch(&rejected));
    turn.recv().await.expect("the lock is granted");
}

fn mono() -> Clock {
    Arc::new(web_time::Instant::now)
}

fn wall() -> WallClock {
    Arc::new(|| js_sys::Date::now() as u64)
}

fn config() -> DriverConfig {
    DriverConfig {
        partition_incarnation: PARTITION,
        default_policy: InvocationRetryPolicy::bounded_default(),
        scheduler: SchedulerConfig::bounded_default(),
        activation: ActivationConfig::bounded_default(),
        log_page_size: 64,
        compactor: CompactorConfig::bounded_default(),
    }
}

fn signal_payload() -> serde_json::Value {
    serde_json::json!({ "message": "hello from reload" })
}

fn expected_result() -> Json {
    serde_json::json!({
        "durable_effect": "recorded",
        "after_signal": { "received": signal_payload() },
    })
    .to_string()
}

async fn browser_recovery(
    mut cx: WflowCtx,
    _args: Json,
    durable_effect_calls: Rc<Cell<u32>>,
) -> Result<Json, WflowError> {
    let calls = Rc::clone(&durable_effect_calls);
    let durable_effect: String = cx
        .run("durable_effect", move || async move {
            calls.set(calls.get() + 1);
            Ok("recorded".to_owned())
        })
        .await?;
    let received: serde_json::Value = cx.recv(SIGNAL).await?;
    let after_signal: serde_json::Value = cx
        .run("after_signal", move || async move {
            Ok(serde_json::json!({ "received": received }))
        })
        .await?;
    Ok(serde_json::json!({
        "durable_effect": durable_effect,
        "after_signal": after_signal,
    })
    .to_string())
}

struct RunningDriver {
    handle: PartitionHandle,
    exited: async_channel::Receiver<DriverExit>,
}

impl RunningDriver {
    async fn stop(self) {
        let Self { handle, exited } = self;
        // Closing the last handle makes the driver drain and take its final snapshot before exiting.
        drop(handle);
        let exit = exited.recv().await.expect("the driver reports its exit");
        assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    }
}

fn start_driver(
    store: &SqliteWflowStore<WebDb>,
    durable_effect_calls: Rc<Cell<u32>>,
) -> RunningDriver {
    let host = NativeHost::new(mono(), move |key, cx, args| {
        let calls = Rc::clone(&durable_effect_calls);
        (key == WFLOW).then(|| browser_recovery(cx, args, calls))
    });
    let (handle, run) = wflow_driver::driver::start(
        store.log(),
        store.snap(),
        store.materialized(),
        host,
        mono(),
        wall(),
        config(),
    );
    let (exit, exited) = async_channel::bounded(1);
    // OPFS and NativeHost futures are deliberately !Send; this local task is the browser executor.
    wasm_bindgen_futures::spawn_local(async move {
        exit.send(run.await)
            .await
            .expect("the scenario keeps the exit receiver until the driver stops");
    });
    RunningDriver { handle, exited }
}

async fn submit(driver: &RunningDriver) -> SubmitAck {
    driver
        .handle
        .submit(
            JOB,
            WflowTarget::unpinned(WFLOW),
            "null".into(),
            0,
            None,
            RETENTION_MS,
        )
        .await
}

async fn duplicate_submit(driver: &RunningDriver) {
    // A submit is also a boot barrier: its durable answer cannot arrive before rebuild finishes.
    assert_eq!(submit(driver).await, SubmitAck::AlreadyExists);
}

async fn open_law_store(name: String) -> SqliteWflowStore<WebDb> {
    let db = WebDb::open_opfs(&name).expect("a law database opens on OPFS");
    SqliteWflowStore::open(db)
        .await
        .expect("a law database migrates")
}

fn law_run_id() -> String {
    // A UUID prevents a quick reload from reusing law fixtures even within one clock millisecond.
    let crypto = js_sys::Reflect::get(&scope(), &"crypto".into())
        .expect("a worker global has crypto");
    let random_uuid: js_sys::Function = js_sys::Reflect::get(&crypto, &"randomUUID".into())
        .expect("worker crypto has randomUUID")
        .unchecked_into();
    random_uuid
        .call0(&crypto)
        .expect("randomUUID answers")
        .as_string()
        .expect("randomUUID returns a string")
}

async fn run_store_laws() {
    let run = law_run_id();
    let log = open_law_store(format!("wflow-law-log-{run}.sqlite")).await;
    assert_log_store_laws(&log.log()).await;
    passed("laws: OPFS log store passed");

    let snap = open_law_store(format!("wflow-law-snap-{run}.sqlite")).await;
    assert_snap_store_laws(&snap.snap()).await;
    passed("laws: OPFS snap store passed");

    let live = open_law_store(format!("wflow-law-materialized-live-{run}.sqlite")).await;
    let rebuilt = open_law_store(format!("wflow-law-materialized-rebuilt-{run}.sqlite")).await;
    assert_materialized_and_rebuild_laws(
        &live.log(),
        &live.snap(),
        &live.materialized(),
        &rebuilt.materialized(),
    )
    .await;
    passed("laws: OPFS materialized store and rebuild passed");
}

fn assert_expected_wait(job: &Job) {
    let JobPhase::Waiting { wait, .. } = &job.phase else {
        panic!("{JOB} is not parked: {:?}", job.phase);
    };
    assert_eq!(wait.step, 1);
    assert_eq!(wait.meta.kind, StepKind::Signal);
    assert_eq!(wait.meta.name.as_deref(), Some(SIGNAL));
    assert_eq!(wait.wait, Wait::Signal { timeout_ms: None });
    assert_eq!(wait.deadline_ms, None);
}

async fn wait_until_parked(materialized: &SqliteMaterializedStore<WebDb>) -> Job {
    loop {
        if let Some(job) = materialized
            .get_job(PARTITION, JOB)
            .await
            .expect("the parked job reads")
            && matches!(job.phase, JobPhase::Waiting { .. })
        {
            assert_expected_wait(&job);
            return job;
        }
        n0_future::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_until_settled(materialized: &SqliteMaterializedStore<WebDb>) -> Receipt {
    loop {
        if let Some(receipt) = materialized
            .get_receipt(PARTITION, JOB)
            .await
            .expect("the receipt reads")
        {
            return receipt;
        }
        n0_future::time::sleep(Duration::from_millis(5)).await;
    }
}

fn assert_expected_receipt(receipt: &Receipt) {
    assert_eq!(receipt.incarnation, 1);
    assert_eq!(receipt.target, WflowTarget::unpinned(WFLOW));
    assert_eq!(receipt.steps, 3);
    assert_eq!(receipt.outcome, JobOutcome::Completed(expected_result()));
}

async fn first_boot(store: &SqliteWflowStore<WebDb>, calls: Rc<Cell<u32>>) {
    let driver = start_driver(store, Rc::clone(&calls));
    assert!(matches!(submit(&driver).await, SubmitAck::Admitted { .. }));
    passed("first boot: browser-opfs admitted");
    wait_until_parked(&store.materialized()).await;
    assert_eq!(calls.get(), 1, "the pre-wait effect ran exactly once");
    passed("first boot: durable_effect calls = 1");
    passed("first boot: browser-opfs parked on browser-signal at step 1");
    driver.stop().await;
    passed("first boot: driver stopped cleanly");

    let driver = start_driver(store, Rc::clone(&calls));
    duplicate_submit(&driver).await;
    let job = store
        .materialized()
        .get_job(PARTITION, JOB)
        .await
        .expect("the reopened job reads")
        .expect("the reopened job survives");
    assert_expected_wait(&job);
    assert_eq!(calls.get(), 1, "reopen did not replay the pre-wait effect");
    passed("reopen: durable_effect calls remained 1");
    passed("reopen: browser-opfs restored parked on browser-signal at step 1");
    driver.stop().await;
    passed("reopen: driver stopped cleanly");
    post(serde_json::json!({ "ready_to_reload": true }));
}

async fn parked_reload(store: &SqliteWflowStore<WebDb>, calls: Rc<Cell<u32>>) {
    let driver = start_driver(store, Rc::clone(&calls));
    duplicate_submit(&driver).await;
    passed("reload: duplicate submit returned AlreadyExists");
    let job = store
        .materialized()
        .get_job(PARTITION, JOB)
        .await
        .expect("the reloaded job reads")
        .expect("the reloaded job survives");
    assert_expected_wait(&job);
    // Recovery leaves a parked job parked: nothing runs in this new process until the signal arrives,
    // so this proves no eager re-execution. That a *respawned* handler does not rerun the recorded
    // effect is the assertion after settlement.
    assert_eq!(
        calls.get(),
        0,
        "a new process did not rerun the pre-wait effect"
    );
    passed("reload: no effect call in the new process while parked");
    passed("reload: browser-opfs restored parked on browser-signal at step 1");

    let ack = driver
        .handle
        .signal(
            JOB,
            SIGNAL,
            MESSAGE_ID,
            serde_json::to_string(&signal_payload()).expect("the signal payload encodes"),
        )
        .await;
    assert_eq!(ack, SignalAck::Delivered);
    passed("reload: browser-signal delivered");
    let receipt = wait_until_settled(&store.materialized()).await;
    assert_expected_receipt(&receipt);
    assert_eq!(
        calls.get(),
        0,
        "settlement did not replay the pre-wait effect"
    );
    passed(&format!(
        "reload: settled receipt: {}",
        serde_json::to_string(&receipt).expect("the receipt encodes")
    ));
    driver.stop().await;
    passed("reload: driver stopped cleanly after settlement");
    post(serde_json::json!({ "done": true }));
}

async fn settled_reload(store: &SqliteWflowStore<WebDb>, before: Receipt, calls: Rc<Cell<u32>>) {
    let driver = start_driver(store, Rc::clone(&calls));
    duplicate_submit(&driver).await;
    passed("settled reload: duplicate submit returned AlreadyExists");
    let receipt = store
        .materialized()
        .get_receipt(PARTITION, JOB)
        .await
        .expect("the settled receipt reads")
        .expect("the settled receipt survives");
    assert_eq!(receipt, before, "the complete receipt is unchanged");
    assert_expected_receipt(&receipt);
    assert_eq!(
        calls.get(),
        0,
        "a settled reload runs no effect and needs no signal"
    );
    passed(&format!(
        "settled reload: receipt unchanged without another signal; durable_effect calls = 0: {}",
        serde_json::to_string(&receipt).expect("the receipt encodes")
    ));
    driver.stop().await;
    passed("settled reload: driver stopped cleanly");
    post(serde_json::json!({ "done": true }));
}

pub async fn serve() {
    lead().await;
    passed("the worker holds the wflow-web Web Lock");
    // Unique law databases from each reload accumulate in the persistent OPFS pool; capacity covers
    // all three scenario incarnations and their rollback journals.
    sqlite_rs::install_opfs_pool("wflow-web-test-pool", 32)
        .await
        .expect("the OPFS pool installs");
    run_store_laws().await;

    let db = WebDb::open_opfs("wflow.sqlite").expect("the workflow database opens");
    let store = SqliteWflowStore::open(db)
        .await
        .expect("the workflow database migrates");
    let materialized = store.materialized();
    let job = materialized
        .get_job(PARTITION, JOB)
        .await
        .expect("the initial job state reads");
    let receipt = materialized
        .get_receipt(PARTITION, JOB)
        .await
        .expect("the initial receipt state reads");
    let calls = Rc::new(Cell::new(0));
    match (job, receipt) {
        (None, None) => first_boot(&store, calls).await,
        (Some(job), None) => {
            assert_expected_wait(&job);
            parked_reload(&store, calls).await;
        }
        (None, Some(receipt)) => settled_reload(&store, receipt, calls).await,
        (Some(_), Some(_)) => panic!("a job cannot be both active and settled"),
    }
}
