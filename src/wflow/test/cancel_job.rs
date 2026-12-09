use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::CancelAck;
use wflow_driver::driver::DriverExit;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_cancel_job() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["fails_until_told".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-cancel-job-1";
    let args_json = serde_json::to_string(&serde_json::json!({ "key": "test-cancel-flag" }))?;
    test_cx
        .submit(job_id, "fails_until_told", args_json)
        .await?;

    // Wait until at least one transient failure is recorded (job is alive and retrying).
    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(
                transition,
                Transition::RetryScheduled { key, error, .. }
                    if key == job_id && error.contains("waiting for flag to be set")
            )
        })
        .await?;

    let ack = test_cx.cancel(job_id, "test requested cancel").await?;
    assert!(
        matches!(ack, CancelAck::Cancelled | CancelAck::Cancelling),
        "expected Cancelled or Cancelling, got {ack:?}"
    );

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        receipt.outcome,
        JobOutcome::Cancelled {
            reason: "test requested cancel".to_owned(),
        }
    );

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}
