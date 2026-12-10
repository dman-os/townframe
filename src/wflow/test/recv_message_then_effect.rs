use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::PromiseOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::PromiseAck;
use wflow_driver::driver::SignalAck;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_recv_message_then_effect_succeeds() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["recv_message_then_effect".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-recv-message-then-effect-1";
    test_cx
        .submit(job_id, "recv_message_then_effect", "{}".to_owned())
        .await?;

    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(transition, Transition::WaitRegistered { key, .. } if key == job_id)
        })
        .await?;

    let payload = serde_json::json!({"kind": "ping", "value": 7});
    let ack = test_cx
        .signal(
            job_id,
            "default",
            "msg-recv-message-then-effect-1",
            serde_json::to_string(&payload)?,
        )
        .await?;
    assert_eq!(ack, SignalAck::Delivered);

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        receipt.outcome,
        JobOutcome::Completed(serde_json::json!({"ok": true, "received": payload}).to_string())
    );
    assert_eq!(receipt.steps, 2);

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_promise_then_effect_succeeds() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["promise_then_effect".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-promise-then-effect-1";
    test_cx
        .submit(
            job_id,
            "promise_then_effect",
            serde_json::to_string(&serde_json::json!({ "promise": "approval" }))?,
        )
        .await?;

    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(transition, Transition::WaitRegistered { key, .. } if key == job_id)
        })
        .await?;

    let payload = serde_json::json!({"approved": true, "reviewer": "ada"});
    let ack = test_cx
        .resolve_promise(
            job_id,
            "approval",
            PromiseOutcome::Resolved(serde_json::to_string(&payload)?),
        )
        .await?;
    assert_eq!(ack, PromiseAck::Delivered);

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        receipt.outcome,
        JobOutcome::Completed(serde_json::json!({"promised": payload}).to_string())
    );
    assert_eq!(receipt.steps, 2);

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}
