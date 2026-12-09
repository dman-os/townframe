use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_core::partition::WaitResolution;
use wflow_driver::driver::DriverExit;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_sleep_then_succeed() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["sleep_then_succeed".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = "test-sleep-then-succeed-1";
    let args_json = serde_json::to_string(&serde_json::json!({ "millis": 150_u64 }))?;
    test_cx
        .submit(job_id, "sleep_then_succeed", args_json)
        .await?;

    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(transition, Transition::WaitRegistered { key, .. } if key == job_id)
        })
        .await?;

    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(
                transition,
                Transition::WaitResolved {
                    key,
                    resolution: WaitResolution::Timer,
                    ..
                } if key == job_id
            )
        })
        .await?;

    let receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(receipt.outcome, JobOutcome::Completed("null".to_owned()));
    assert_eq!(receipt.steps, 1);

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}
