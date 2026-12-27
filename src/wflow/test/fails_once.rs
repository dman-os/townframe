use std::sync::Arc;

use utils_rs::prelude::Res;

use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_fails_once() -> Res<()> {
    utils_rs::testing::setup_tracing_once();

    let test_cx = WflowTestContext::builder().build().await?.start().await?;

    // Register the test_wflows workload
    test_cx
        .register_workload(&test_wflows_wasm_path()?, vec!["fails_once".to_string()])
        .await?;

    // Schedule the job - it should fail the first time
    let job_id: Arc<str> = "test-fails-once-1".into();
    let args_json = serde_json::to_string(&serde_json::json!({
        "key": "test-counter"
    }))?;

    test_cx
        .schedule_job(Arc::clone(&job_id), "fails_once", args_json.clone())
        .await?;

    // Wait until there are no active jobs (job completed or archived)
    // The fail-once pipeline (schedule → fail → retry → archive) is event-driven;
    // under shared CI runners 10s is too tight. 60s with nextest's hard timeout
    // as the backstop.
    test_cx.wait_until_no_active_jobs(60).await?;

    tracing::info!("wait_until_no_active_jobs completed, getting snapshot");

    // Snapshot the full partition log
    test_cx
        .assert_partition_log_snapshot("fails_once_partition_log")
        .await?;

    // Cleanup
    test_cx.stop().await?;
    tracing::info!("test complete");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fails_once_sqlite() -> Res<()> {
    utils_rs::testing::setup_tracing_once();

    // Build Ctx with SQLite stores
    let db = sqlite_rs::test_support::db(&[])?;
    let cx = crate::Ctx::init(db.clone()).await?;

    // Build test context with SQLite stores
    let test_cx = WflowTestContext::builder()
        .with_metastore(cx.metastore)
        .with_logstore(cx.logstore)
        .with_snapstore(cx.snapstore)
        .build()
        .await?
        .start()
        .await?;

    // Register the test_wflows workload
    test_cx
        .register_workload(&test_wflows_wasm_path()?, vec!["fails_once".to_string()])
        .await?;

    // Schedule the job - it should fail the first time
    let job_id: Arc<str> = "test-fails-once-sqlite-1".into();
    let args_json = serde_json::to_string(&serde_json::json!({
        "key": "test-counter"
    }))?;

    test_cx
        .schedule_job(Arc::clone(&job_id), "fails_once", args_json.clone())
        .await?;

    // Wait until there are no active jobs (job completed or archived)
    // Same arbitrary-cap fix as the memory-store twin above.
    test_cx.wait_until_no_active_jobs(60).await?;

    tracing::info!("wait_until_no_active_jobs completed, getting snapshot");

    // Snapshot the full partition log
    test_cx
        .assert_partition_log_snapshot("fails_once_sqlite_partition_log")
        .await?;

    // Cleanup
    test_cx.stop().await?;
    tracing::info!("test complete");

    Ok(())
}
