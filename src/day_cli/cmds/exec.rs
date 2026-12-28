use std::io::Write;
use std::process::ExitCode;

use method_core::HttpMethod;
use serde_json::json;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::client::Raw;
use crate::lazy;
use crate::out::out;

/// Executes one operation through the node's dispatch router and prints the JSON answer. The
/// input is the JSON body of a procedure, or with `get` the query string of a query (the node
/// holds the verb to the method's kind, as atproto does). An operation whose body is bytes
/// (ADR 042) takes `body`, a file streamed as the request body, and the input is its parameters;
/// one that answers bytes writes them to `output`, and `range` asks for part of them. The
/// answer is printed whether it is the operation's output or its XRPC error envelope; an error
/// status also fails the command, as `curl --fail-with-body` does.
pub async fn run(
    nsid: String,
    input: Option<String>,
    get: bool,
    body: Option<std::path::PathBuf>,
    range: Option<String>,
    output: Option<std::path::PathBuf>,
) -> Res<ExitCode> {
    eyre::ensure!(
        !crate::client::carries_invite_link(&nsid),
        "use `day invite` for operations that carry a bearer link"
    );
    let mut out = out();
    let input: serde_json::Value = match input {
        Some(text) => serde_json::from_str(&text).wrap_err("the input is not valid JSON")?,
        None => json!({}),
    };
    let verb = if get {
        HttpMethod::Get
    } else {
        HttpMethod::Post
    };
    let node = lazy::node().await?;
    let reply = if body.is_some() || range.is_some() || output.is_some() {
        node.call_untyped_bytes(
            &nsid,
            verb,
            &input,
            Raw {
                upload: body.as_deref(),
                range: range.as_deref(),
                download: output.as_deref(),
            },
        )
        .await?
    } else {
        node.call_untyped(&nsid, verb, &input).await?
    };
    writeln!(out, "{}", serde_json::to_string_pretty(&reply.body)?)?;
    if !reply.is_success() {
        eyre::bail!(
            "the node refused the call to {nsid} (status {})",
            reply.status
        );
    }
    Ok(ExitCode::SUCCESS)
}
