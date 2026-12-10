use std::time::Duration;

use color_eyre::eyre;
use serde::Deserialize;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::PromiseOutcome;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::store::MaterializedStore;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::SubmitAck;
use wflow_driver::host::NativeHost;
use wflow_sqlite::MIGRATION_TABLE;
use wflow_sqlite::MIGRATIONS;
use wflow_sqlite::SqliteWflowStore;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

use crate::WflowPartition;
use crate::default_driver_config;
use crate::system_mono_clock;
use crate::system_wall_clock;
use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_fails_once_wasm_sqlite() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["fails_once".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-fails-once-1";
    let args_json = serde_json::to_string(&serde_json::json!({ "key": "test-counter" }))?;
    let ack = test_cx.submit(job_id, "fails_once", args_json).await?;
    assert!(matches!(ack, SubmitAck::Admitted { .. }), "got {ack:?}");

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(receipt.outcome, JobOutcome::Completed("null".to_owned()));
    assert_eq!(receipt.steps, 1);

    let log = test_cx.scan_log().await?;
    let saw_first_failure = log.iter().any(|(_, t)| {
        matches!(
            t,
            Transition::RetryScheduled { key, error, .. }
                if key == job_id && error.contains("first run, woohoo!")
        )
    });
    assert!(
        saw_first_failure,
        "expected transient retry in log: {log:?}"
    );

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}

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

struct NativeParityBundle;

wflow_wdk::bundle!(NativeParityBundle => {
    "effect_chain" => native_effect_chain,
    "promise_then_effect" => native_promise_then_effect,
});

/// Native `NativeHost` and Wasm `WflowPlugin` executing identical wflow logic over real
/// `SqliteWflowStore` must produce identical receipts and step counts.
#[tokio::test(flavor = "multi_thread")]
async fn test_native_vs_wasm_parity() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    // 1. Wasm side (real test_wflows.wasm component on SqliteWflowStore)
    let wasm_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["effect_chain".to_owned(), "promise_then_effect".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    wasm_cx
        .submit(
            "parity-chain",
            "effect_chain",
            serde_json::to_string(&serde_json::json!({ "steps": 6 }))?,
        )
        .await?;
    let wasm_chain = wasm_cx.wait_until_settled("parity-chain").await?;

    wasm_cx
        .submit(
            "parity-promise",
            "promise_then_effect",
            serde_json::to_string(&serde_json::json!({ "promise": "approval" }))?,
        )
        .await?;
    wasm_cx
        .resolve_promise(
            "parity-promise",
            "approval",
            PromiseOutcome::Resolved(serde_json::json!({"approved": true}).to_string()),
        )
        .await?;
    let wasm_promise = wasm_cx.wait_until_settled("parity-promise").await?;
    assert!(matches!(wasm_cx.stop().await?, DriverExit::Stopped));

    // 2. Native side (NativeHost on SqliteWflowStore)
    let native_dir = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig::default());
    let db = runtime.database(
        native_dir.path().join("native_parity.sqlite"),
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

    partition
        .handle()
        .submit(
            "parity-chain",
            WflowTarget::unpinned("effect_chain"),
            serde_json::to_string(&serde_json::json!({ "steps": 6 }))?,
            0,
            None,
            60_000,
        )
        .await;
    partition
        .handle()
        .submit(
            "parity-promise",
            WflowTarget::unpinned("promise_then_effect"),
            serde_json::to_string(&serde_json::json!({ "promise": "approval" }))?,
            0,
            None,
            60_000,
        )
        .await;
    partition
        .handle()
        .resolve_promise(
            "parity-promise",
            "approval",
            PromiseOutcome::Resolved(serde_json::json!({"approved": true}).to_string()),
        )
        .await;

    let mat = store.materialized();
    let native_chain = loop {
        if let Some(r) = mat
            .get_receipt(1, "parity-chain")
            .await
            .map_err(|e| eyre::eyre!("{e:?}"))?
        {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let native_promise = loop {
        if let Some(r) = mat
            .get_receipt(1, "parity-promise")
            .await
            .map_err(|e| eyre::eyre!("{e:?}"))?
        {
            break r;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(matches!(partition.stop().await, DriverExit::Stopped));

    assert_eq!(wasm_chain.outcome, native_chain.outcome);
    assert_eq!(wasm_chain.steps, native_chain.steps);
    assert_eq!(wasm_chain.outcome, JobOutcome::Completed("15".to_owned()));

    assert_eq!(wasm_promise.outcome, native_promise.outcome);
    assert_eq!(wasm_promise.steps, native_promise.steps);
    assert_eq!(
        wasm_promise.outcome,
        JobOutcome::Completed(r#"{"promised":{"approved":true}}"#.to_owned())
    );
    Ok(())
}
