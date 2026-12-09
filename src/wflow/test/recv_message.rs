use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::SignalAck;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_recv_message_waits_then_receives() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["recv_message".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-recv-message-1";
    test_cx
        .submit(job_id, "recv_message", "{}".to_owned())
        .await?;

    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(transition, Transition::WaitRegistered { key, .. } if key == job_id)
        })
        .await?;

    let payload = serde_json::json!({"kind": "ping", "value": 7});
    let ack = test_cx
        .signal(job_id, "default", "msg-1", serde_json::to_string(&payload)?)
        .await?;
    assert_eq!(ack, SignalAck::Delivered);

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        receipt.outcome,
        JobOutcome::Completed(serde_json::to_string(&payload)?)
    );
    assert_eq!(receipt.steps, 1);

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recv_message_buffered_before_wait_step() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["recv_message".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-recv-message-buffered-1";
    test_cx
        .submit(job_id, "recv_message", "{}".to_owned())
        .await?;
    let payload = serde_json::json!({"kind": "buffered", "value": 42});
    let ack = test_cx
        .signal(
            job_id,
            "default",
            "msg-buffered-1",
            serde_json::to_string(&payload)?,
        )
        .await?;
    assert!(
        matches!(ack, SignalAck::Queued | SignalAck::Delivered),
        "expected Queued or Delivered, got {ack:?}"
    );

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        receipt.outcome,
        JobOutcome::Completed(serde_json::to_string(&payload)?)
    );
    assert_eq!(receipt.steps, 1);

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}
