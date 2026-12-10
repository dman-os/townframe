use std::sync::Arc;

use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::store::MaterializedStore;
use wflow_core::store::memory::MemoryMaterializedStore;
use wflow_core::store::memory::MemorySnapStore;
use wflow_driver::driver::DriverExit;

use crate::WflowPartition;
use crate::default_driver_config;
use crate::system_mono_clock;
use crate::system_wall_clock;
use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn recovers_partition_from_log_only_without_duplicate_transitions() -> eyre::Result<()> {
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

    let job_id = "recover-from-log-only";
    let args_json = serde_json::to_string(&serde_json::json!({ "key": "recover-counter" }))?;
    test_cx.submit(job_id, "fails_once", args_json).await?;
    let first_receipt = test_cx.wait_until_settled(job_id).await?;
    assert_eq!(
        first_receipt.outcome,
        JobOutcome::Completed("null".to_owned())
    );

    let before_log = test_cx.scan_log().await?;
    assert!(
        !before_log.is_empty(),
        "settled job must have written transitions to the log"
    );
    let store = test_cx.store.clone();
    let plugin = Arc::clone(&test_cx.wflow_plugin);
    let mut first_cx = test_cx;
    let keep_dir = std::mem::replace(&mut first_cx.temp_dir, tempfile::tempdir()?);
    // Simulate an ungraceful process crash before any final snapshot or log trim runs.
    first_cx.crash().await;

    // 1. Log-only recovery: boot a fresh driver using ONLY the existing SQLite log store, with
    // empty snap & materialized stores. The driver must rebuild ground truth purely from the log
    // without appending any new transitions or rerunning the settled job.
    let fresh_snap = MemorySnapStore::new();
    let fresh_mat = MemoryMaterializedStore::new();
    let (handle, fut) = wflow_driver::driver::start(
        store.log(),
        fresh_snap,
        fresh_mat.clone(),
        Arc::clone(&plugin),
        system_mono_clock(),
        system_wall_clock(),
        default_driver_config(1),
    );
    let partition = WflowPartition::from_parts(handle, fut);
    // Wait until the driver finishes booting and rebuilding the materialized store before stopping
    // cleanly (stopping also exercises final snapshot + trim on fresh_snap/store.log).
    let rebuilt_receipt = loop {
        if let Some(receipt) = fresh_mat
            .get_receipt(1, job_id)
            .await
            .map_err(|err| eyre::eyre!("{err:?}"))?
        {
            break receipt;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    assert_eq!(rebuilt_receipt, first_receipt);

    // Log must not have gained any duplicate transitions during log-only recovery.
    let after_log = {
        use wflow_core::store::LogStore;
        let log = store.log();
        let page = log
            .read_range(1, 1, 256)
            .await
            .map_err(|err| eyre::eyre!("{err:?}"))?;
        page.entries
    };
    assert_eq!(
        before_log.len(),
        after_log.len(),
        "log-only recovery must not append new transitions"
    );

    // Graceful stop writes a final snapshot to `fresh_snap` and trims `store.log()`.
    let exit = partition.stop().await;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");

    drop(keep_dir);
    Ok(())
}
