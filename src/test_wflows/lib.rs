mod wit {
    wit_bindgen::generate!({
        world: "bundle",
        path: "wit",
        with: {
            "wasi:keyvalue/store@0.2.0-draft": wasm_utils_rs::wit::wasi::keyvalue::store,
            "wasi:keyvalue/atomics@0.2.0-draft": wasm_utils_rs::wit::wasi::keyvalue::atomics,
            "wasi:logging/logging@0.1.0-draft": wasm_utils_rs::wit::wasi::logging::logging,
            "wasmcloud:postgres/types@0.1.1-draft": wasm_utils_rs::wit::wasmcloud::postgres::types,
            "wasmcloud:postgres/query@0.1.1-draft": wasm_utils_rs::wit::wasmcloud::postgres::query,
            "wasi:io/poll@0.2.6": wasm_utils_rs::wit::wasi::io::poll,
            "wasi:clocks/monotonic-clock@0.2.6": wasm_utils_rs::wit::wasi::clocks::monotonic_clock,
            "wasi:clocks/wall-clock@0.2.6": wasm_utils_rs::wit::wasi::clocks::wall_clock,
            "wasi:config/runtime@0.2.0-draft": wasm_utils_rs::wit::wasi::config::runtime,

            "townframe:api-utils/utils": wasm_utils_rs::wit::utils,

            "townframe:wflow/types": wflow_wdk::wit::types,
            "townframe:wflow/host": wflow_wdk::wit::host,
            "townframe:wflow/bundle": generate,
        }
    });
}

use std::time::Duration;

use color_eyre::eyre;
use serde::Deserialize;
use serde::Serialize;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;

wit::export!(Component with_types_in wit);

struct Component;

struct TestBundle;

wflow_wdk::bundle!(TestBundle => {
    "fails_once" => fails_once,
    "fails_until_told" => fails_until_told,
    "effect_chain" => effect_chain,
    "sleep_then_succeed" => sleep_then_succeed,
    "recv_message" => recv_message,
    "recv_message_then_effect" => recv_message_then_effect,
    "sleep_then_effect" => sleep_then_effect,
    "promise_then_effect" => promise_then_effect,
});

impl wit::exports::townframe::wflow::bundle::Guest for Component {
    async fn run(args: wflow_wdk::wit::types::RunArgs) -> wflow_wdk::wit::types::WflowResult {
        wflow_wdk::wit::run_bundle(&TestBundle, args).await
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct FailsOnceArgs {
    key: String,
}

async fn fails_once(mut cx: WflowCtx, args: FailsOnceArgs) -> Result<(), WflowError> {
    use wasm_utils_rs::wit::wasi::keyvalue::store;

    cx.run("check_or_set", || async {
        let bucket = store::open("default")
            .map_err(|err| WflowError::terminal(format!("error opening bucket: {err:?}")))?;
        let key = &args.key;
        const VALUE: u64 = 42;
        match bucket.get(key) {
            Err(err) => Err(WflowError::terminal(format!(
                "error getting keyvalue: {err:?}"
            ))),
            Ok(None) => match bucket.set(key, &VALUE.to_le_bytes()) {
                Ok(()) => Err(WflowError::Transient(eyre::eyre!("first run, woohoo!"))),
                Err(err) => Err(WflowError::terminal(format!(
                    "error setting keyvalue: {err:?}"
                ))),
            },
            Ok(Some(bytes)) => {
                if bytes.len() != 8 {
                    return Err(WflowError::Transient(eyre::eyre!("not u64")));
                }
                let mut buf = [0u8; 8];
                buf.copy_from_slice(&bytes);
                let number = u64::from_le_bytes(buf);
                if number != VALUE {
                    Err(WflowError::terminal(format!("unexpected value: {number}")))
                } else {
                    Ok(())
                }
            }
        }
    })
    .await?;

    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct FailsUntilToldArgs {
    key: String,
}

async fn fails_until_told(mut cx: WflowCtx, args: FailsUntilToldArgs) -> Result<(), WflowError> {
    use wasm_utils_rs::wit::wasi::keyvalue::store;

    cx.run("check_flag", || async {
        let bucket = store::open("default")
            .map_err(|err| WflowError::terminal(format!("error opening bucket: {err:?}")))?;
        let key = &args.key;
        match bucket.get(key) {
            Err(err) => Err(WflowError::terminal(format!(
                "error getting keyvalue: {err:?}"
            ))),
            Ok(None) => Err(WflowError::Transient(eyre::eyre!(
                "waiting for flag to be set"
            ))),
            Ok(Some(bytes)) => {
                if bytes.len() == 1 && bytes[0] == 1 {
                    Ok(())
                } else {
                    Err(WflowError::Transient(eyre::eyre!("flag not set yet")))
                }
            }
        }
    })
    .await?;

    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct EffectChainArgs {
    steps: u64,
}

async fn effect_chain(mut cx: WflowCtx, args: EffectChainArgs) -> Result<u64, WflowError> {
    let mut sum = 0u64;
    for ii in 0..args.steps {
        let step_name = format!("step-{ii}");
        let val: u64 = cx.run(step_name, || async move { Ok(ii) }).await?;
        sum = sum.saturating_add(val);
    }
    Ok(sum)
}

#[derive(Debug, Serialize, Deserialize)]
struct SleepThenSucceedArgs {
    millis: u64,
}

async fn sleep_then_succeed(
    mut cx: WflowCtx,
    args: SleepThenSucceedArgs,
) -> Result<(), WflowError> {
    cx.sleep(Duration::from_millis(args.millis)).await;
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
struct RecvMessageArgs {
    #[serde(default = "default_signal_name")]
    signal: String,
}

fn default_signal_name() -> String {
    "default".to_owned()
}

async fn recv_message(
    mut cx: WflowCtx,
    args: RecvMessageArgs,
) -> Result<serde_json::Value, WflowError> {
    let value: serde_json::Value = cx.recv(&args.signal).await?;
    Ok(value)
}

#[derive(Debug, Serialize, Deserialize)]
struct RecvMessageThenEffectArgs {
    #[serde(default = "default_signal_name")]
    signal: String,
}

async fn recv_message_then_effect(
    mut cx: WflowCtx,
    args: RecvMessageThenEffectArgs,
) -> Result<serde_json::Value, WflowError> {
    let value: serde_json::Value = cx.recv(&args.signal).await?;
    let out: serde_json::Value = cx
        .run("after_recv", || async {
            Ok(serde_json::json!({ "ok": true, "received": value }))
        })
        .await?;
    Ok(out)
}

#[derive(Debug, Serialize, Deserialize)]
struct SleepThenEffectArgs {
    millis: u64,
}

async fn sleep_then_effect(
    mut cx: WflowCtx,
    args: SleepThenEffectArgs,
) -> Result<serde_json::Value, WflowError> {
    cx.sleep(Duration::from_millis(args.millis)).await;
    let out: serde_json::Value = cx
        .run("after_sleep", || async {
            Ok(serde_json::json!({ "slept": true }))
        })
        .await?;
    Ok(out)
}

#[derive(Debug, Serialize, Deserialize)]
struct PromiseThenEffectArgs {
    promise: String,
}

async fn promise_then_effect(
    mut cx: WflowCtx,
    args: PromiseThenEffectArgs,
) -> Result<serde_json::Value, WflowError> {
    let value: serde_json::Value = cx.promise(&args.promise).await?;
    let out: serde_json::Value = cx
        .run("after_promise", || async {
            Ok(serde_json::json!({ "promised": value }))
        })
        .await?;
    Ok(out)
}
