use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::SubmitAck;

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
