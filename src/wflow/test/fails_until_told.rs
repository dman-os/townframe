use std::sync::Arc;

use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::DriverExit;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_fails_until_told_survives_restart() -> eyre::Result<()> {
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

    let job_id = "test-fails-until-told-1";
    let args_json = serde_json::to_string(&serde_json::json!({ "key": "test-flag" }))?;
    test_cx
        .submit(job_id, "fails_until_told", args_json)
        .await?;

    // Wait until the first transient failure is durably recorded in the partition log.
    test_cx
        .wait_until_log_entry(|_, transition| {
            matches!(
                transition,
                Transition::RetryScheduled { key, error, .. }
                    if key == job_id && error.contains("waiting for flag to be set")
            )
        })
        .await?;

    // Retain the SQLite store (plus TempDir so the DB file stays alive) and shared keyvalue storage.
    let store = test_cx.store.clone();
    let shared_kv = Arc::new(test_cx.keyvalue_plugin.with_shared_storage());
    test_cx
        .set_keyvalue("default", "test-flag", vec![1])
        .await?;

    // Keep temp_dir alive across restart while stopping the first driver.
    let mut first_cx = test_cx;
    let first_temp_dir = std::mem::replace(&mut first_cx.temp_dir, tempfile::tempdir()?);
    let exit = first_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");

    // Restart a fresh wash host + WflowPlugin + wflow_driver over the exact same SQLite database.
    let second_cx = WflowTestContext::builder()
        .with_store(store)
        .with_keyvalue_plugin(shared_kv)
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["fails_until_told".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let receipt = second_cx.wait_until_settled(job_id).await?;
    assert_eq!(receipt.outcome, JobOutcome::Completed("null".to_owned()));

    let exit = second_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    drop(first_temp_dir);
    Ok(())
}
