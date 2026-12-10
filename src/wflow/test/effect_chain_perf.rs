use color_eyre::eyre;
use wflow_core::partition::JobOutcome;
use wflow_core::partition::Transition;
use wflow_driver::driver::DriverExit;

use crate::test::InitialWorkload;
use crate::test::WflowTestContext;
use crate::test::test_wflows_wasm_path;

#[tokio::test(flavor = "multi_thread")]
async fn test_effect_chain_24_steps_runs_in_single_attempt() -> eyre::Result<()> {
    utils_rs::testing::setup_tracing_once();

    const STEPS: u64 = 24;

    let test_cx = WflowTestContext::builder()
        .initial_workloads(vec![InitialWorkload {
            wasm_path: test_wflows_wasm_path()?,
            wflow_keys: vec!["effect_chain".to_owned()],
        }])
        .build()
        .await?
        .start()
        .await?;

    let job_id = format!("effect-chain-{STEPS}-steps");
    let args_json = serde_json::to_string(&serde_json::json!({ "steps": STEPS }))?;

    let t0 = std::time::Instant::now();
    test_cx.submit(&job_id, "effect_chain", args_json).await?;
    let receipt = test_cx.wait_until_settled(&job_id).await?;
    let elapsed = t0.elapsed();

    let expected_sum: u64 = (0..STEPS).sum();
    assert_eq!(
        receipt.outcome,
        JobOutcome::Completed(expected_sum.to_string())
    );
    assert_eq!(receipt.steps, STEPS);

    let log = test_cx.scan_log().await?;
    let lease_grants = log
        .iter()
        .filter(|(_, t)| matches!(t, Transition::LeaseGranted { key, .. } if key == &job_id))
        .count();
    let step_records = log
        .iter()
        .filter(|(_, t)| matches!(t, Transition::StepRecorded { key, .. } if key == &job_id))
        .count();
    let settlements = log
        .iter()
        .filter(|(_, t)| matches!(t, Transition::Settled { key, .. } if key == &job_id))
        .count();

    assert_eq!(
        lease_grants, 1,
        "all {STEPS} steps must execute within one live Wasm attempt (no rerun-per-step)"
    );
    assert_eq!(step_records, STEPS as usize);
    assert_eq!(settlements, 1);

    eprintln!(
        "EFFECT_CHAIN_SINGLE_ATTEMPT steps={STEPS} elapsed_ms={} lease_grants={lease_grants} step_records={step_records}",
        elapsed.as_millis(),
    );

    let exit = test_cx.stop().await?;
    assert!(matches!(exit, DriverExit::Stopped), "got {exit:?}");
    Ok(())
}
