use std::time::Duration;

use color_eyre::eyre;
use serde::Deserialize;
use sqlite_rs::Database;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::PromiseOutcome;
use wflow_core::partition::Receipt;
use wflow_core::partition::WflowTarget;
use wflow_core::store::MaterializedStore;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::PromiseAck;
use wflow_driver::driver::SignalAck;
use wflow_driver::driver::SubmitAck;
use wflow_driver::host::NativeHost;
use wflow_sqlite::MIGRATION_TABLE;
use wflow_sqlite::MIGRATIONS;
use wflow_sqlite::SqliteWflowStore;
use wflow_wdk::Json;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

use crate::WflowPartition;
use crate::default_driver_config;
use crate::system_mono_clock;
use crate::system_wall_clock;
use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

const RETENTION_MS: u64 = 60_000;
const SIGNAL_NAME: &str = "parity-signal";

#[derive(Debug, Deserialize)]
struct NativeEffectChainArgs {
    steps: u64,
}

async fn native_effect_chain(
    mut cx: WflowCtx,
    args: NativeEffectChainArgs,
) -> Result<u64, WflowError> {
    let mut sum = 0u64;
    for ii in 0..args.steps {
        let step_name = format!("step-{ii}");
        let val: u64 = cx.run(step_name, || async move { Ok(ii) }).await?;
        sum = sum.saturating_add(val);
    }
    Ok(sum)
}

#[derive(Debug, Deserialize)]
struct NativePromiseArgs {
    promise: String,
}

async fn native_promise_then_effect(
    mut cx: WflowCtx,
    args: NativePromiseArgs,
) -> Result<serde_json::Value, WflowError> {
    let value: serde_json::Value = cx.promise(&args.promise).await?;
    let out: serde_json::Value = cx
        .run("after_promise", || async {
            Ok(serde_json::json!({ "promised": value }))
        })
        .await?;
    Ok(out)
}

#[derive(Debug, Deserialize)]
struct NativeSleepArgs {
    millis: u64,
}

async fn native_sleep_then_succeed(
    mut cx: WflowCtx,
    args: NativeSleepArgs,
) -> Result<(), WflowError> {
    cx.sleep(Duration::from_millis(args.millis)).await;
    Ok(())
}

#[derive(Debug, Deserialize)]
struct NativeRecvMessageThenEffectArgs {
    signal: String,
}

async fn native_recv_message_then_effect(
    mut cx: WflowCtx,
    args: NativeRecvMessageThenEffectArgs,
) -> Result<serde_json::Value, WflowError> {
    let value: serde_json::Value = cx.recv(&args.signal).await?;
    let out: serde_json::Value = cx
        .run("after_recv", || async {
            Ok(serde_json::json!({ "ok": true, "received": value }))
        })
        .await?;
    Ok(out)
}

struct NativeParityBundle;

wflow_wdk::bundle!(NativeParityBundle => {
    "effect_chain" => native_effect_chain,
    "promise_then_effect" => native_promise_then_effect,
    "sleep_then_succeed" => native_sleep_then_succeed,
    "recv_message_then_effect" => native_recv_message_then_effect,
});

struct NativeParityContext {
    _temp_dir: tempfile::TempDir,
    store: SqliteWflowStore<Database>,
    partition: WflowPartition,
}

impl NativeParityContext {
    async fn start() -> eyre::Result<Self> {
        let temp_dir = tempfile::tempdir()?;
        let runtime = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig::default());
        let db = runtime.database(
            temp_dir.path().join("native_parity.sqlite"),
            MIGRATIONS,
            MIGRATION_TABLE,
        );
        let store = SqliteWflowStore::open(db)
            .await
            .map_err(|err| eyre::eyre!("{err}"))?;
        let host = NativeHost::new(system_mono_clock(), |key, cx, args| {
            use wflow_wdk::Bundle;
            NativeParityBundle.run(key, cx, args)
        });
        let (handle, fut) = wflow_driver::driver::start(
            store.log(),
            store.snap(),
            store.materialized(),
            host,
            system_mono_clock(),
            system_wall_clock(),
            default_driver_config(1),
        );
        let partition = WflowPartition::from_parts(handle, fut);
        Ok(Self {
            _temp_dir: temp_dir,
            store,
            partition,
        })
    }

    async fn submit(&self, key: &str, wflow_key: &str, args_json: Json) -> SubmitAck {
        self.partition
            .handle()
            .submit(
                key,
                WflowTarget::unpinned(wflow_key),
                args_json,
                0,
                None,
                RETENTION_MS,
            )
            .await
    }

    async fn resolve_promise(&self, key: &str, name: &str, outcome: PromiseOutcome) -> PromiseAck {
        self.partition
            .handle()
            .resolve_promise(key, name, outcome)
            .await
    }

    async fn signal(
        &self,
        key: &str,
        signal: &str,
        message_id: &str,
        payload_json: Json,
    ) -> SignalAck {
        self.partition
            .handle()
            .signal(key, signal, message_id, payload_json)
            .await
    }

    async fn wait_until_settled(&self, key: &str) -> eyre::Result<Receipt> {
        let mat = self.store.materialized();
        loop {
            if let Some(receipt) = mat
                .get_receipt(1, key)
                .await
                .map_err(|err| eyre::eyre!("get_receipt: {err:?}"))?
            {
                return Ok(receipt);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn stop(self) -> DriverExit {
        self.partition.stop().await
    }
}

fn assert_admitted(ack: SubmitAck) {
    assert!(matches!(ack, SubmitAck::Admitted { .. }), "got {ack:?}");
}

fn assert_signal_accepted(ack: SignalAck) {
    assert!(
        matches!(ack, SignalAck::Queued | SignalAck::Delivered),
        "got {ack:?}"
    );
}

fn assert_promise_accepted(ack: PromiseAck) {
    assert!(
        matches!(ack, PromiseAck::Recorded | PromiseAck::Delivered),
        "got {ack:?}"
    );
}

fn assert_receipt_parity(
    label: &str,
    wasm: &Receipt,
    native: &Receipt,
    expected_outcome: JobOutcome,
    expected_steps: u64,
) {
    assert_eq!(wasm.outcome, native.outcome, "{label} outcome differs");
    assert_eq!(wasm.steps, native.steps, "{label} step count differs");
    assert_eq!(wasm.outcome, expected_outcome, "{label} Wasm outcome");
    assert_eq!(wasm.steps, expected_steps, "{label} Wasm step count");
}

/// Native `NativeHost` and Wasm `WflowPlugin` executing identical wflow logic over real
/// `SqliteWflowStore<Database>` must produce identical receipts and step counts.
#[tokio::test(flavor = "multi_thread")]
async fn test_native_vs_wasm_parity() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let wasm_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec![
                "effect_chain".to_owned(),
                "promise_then_effect".to_owned(),
                "sleep_then_succeed".to_owned(),
                "recv_message_then_effect".to_owned(),
            ],
        }])
        .build()
        .await?
        .start()
        .await?;

    assert_admitted(
        wasm_cx
            .submit(
                "parity-chain",
                "effect_chain",
                serde_json::to_string(&serde_json::json!({ "steps": 6 }))?,
            )
            .await?,
    );
    let wasm_chain = wasm_cx.wait_until_settled("parity-chain").await?;

    assert_admitted(
        wasm_cx
            .submit(
                "parity-promise",
                "promise_then_effect",
                serde_json::to_string(&serde_json::json!({ "promise": "approval" }))?,
            )
            .await?,
    );
    assert_promise_accepted(
        wasm_cx
            .resolve_promise(
                "parity-promise",
                "approval",
                PromiseOutcome::Resolved(serde_json::json!({"approved": true}).to_string()),
            )
            .await?,
    );
    let wasm_promise = wasm_cx.wait_until_settled("parity-promise").await?;

    assert_admitted(
        wasm_cx
            .submit(
                "parity-sleep",
                "sleep_then_succeed",
                serde_json::to_string(&serde_json::json!({ "millis": 50_u64 }))?,
            )
            .await?,
    );
    let wasm_sleep = wasm_cx.wait_until_settled("parity-sleep").await?;

    assert_admitted(
        wasm_cx
            .submit(
                "parity-signal",
                "recv_message_then_effect",
                serde_json::to_string(&serde_json::json!({ "signal": SIGNAL_NAME }))?,
            )
            .await?,
    );
    let signal_payload = serde_json::json!({"kind": "ping", "value": 7});
    assert_signal_accepted(
        wasm_cx
            .signal(
                "parity-signal",
                SIGNAL_NAME,
                "parity-signal-message",
                serde_json::to_string(&signal_payload)?,
            )
            .await?,
    );
    let wasm_signal = wasm_cx.wait_until_settled("parity-signal").await?;
    assert!(matches!(wasm_cx.stop().await?, DriverExit::Stopped));

    let native_cx = NativeParityContext::start().await?;
    assert_admitted(
        native_cx
            .submit(
                "parity-chain",
                "effect_chain",
                serde_json::to_string(&serde_json::json!({ "steps": 6 }))?,
            )
            .await,
    );
    let native_chain = native_cx.wait_until_settled("parity-chain").await?;

    assert_admitted(
        native_cx
            .submit(
                "parity-promise",
                "promise_then_effect",
                serde_json::to_string(&serde_json::json!({ "promise": "approval" }))?,
            )
            .await,
    );
    assert_promise_accepted(
        native_cx
            .resolve_promise(
                "parity-promise",
                "approval",
                PromiseOutcome::Resolved(serde_json::json!({"approved": true}).to_string()),
            )
            .await,
    );
    let native_promise = native_cx.wait_until_settled("parity-promise").await?;

    assert_admitted(
        native_cx
            .submit(
                "parity-sleep",
                "sleep_then_succeed",
                serde_json::to_string(&serde_json::json!({ "millis": 50_u64 }))?,
            )
            .await,
    );
    let native_sleep = native_cx.wait_until_settled("parity-sleep").await?;

    assert_admitted(
        native_cx
            .submit(
                "parity-signal",
                "recv_message_then_effect",
                serde_json::to_string(&serde_json::json!({ "signal": SIGNAL_NAME }))?,
            )
            .await,
    );
    assert_signal_accepted(
        native_cx
            .signal(
                "parity-signal",
                SIGNAL_NAME,
                "parity-signal-message",
                serde_json::to_string(&signal_payload)?,
            )
            .await,
    );
    let native_signal = native_cx.wait_until_settled("parity-signal").await?;
    assert!(matches!(native_cx.stop().await, DriverExit::Stopped));

    assert_receipt_parity(
        "effect chain",
        &wasm_chain,
        &native_chain,
        JobOutcome::Completed("15".to_owned()),
        6,
    );
    assert_receipt_parity(
        "promise then effect",
        &wasm_promise,
        &native_promise,
        JobOutcome::Completed(r#"{"promised":{"approved":true}}"#.to_owned()),
        2,
    );
    assert_receipt_parity(
        "durable timer",
        &wasm_sleep,
        &native_sleep,
        JobOutcome::Completed("null".to_owned()),
        1,
    );
    assert_receipt_parity(
        "named signal then effect",
        &wasm_signal,
        &native_signal,
        JobOutcome::Completed(
            serde_json::json!({"ok": true, "received": signal_payload}).to_string(),
        ),
        2,
    );
    Ok(())
}
