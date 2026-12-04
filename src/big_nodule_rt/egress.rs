//! What a guest's outgoing `wasi:http` requests reach.

use async_trait::async_trait;
use big_dispatch_core::DispatchProtocol;
use big_nodule_exec::egress;
use big_nodule_exec::egress::WorkloadCaller;
use bytes::Bytes;
use futures::StreamExt;
use http::HeaderMap;
use http::Method;
use http::StatusCode;
use method_core::ByteBody;
use service_client_core_rs::transport::Client;
use service_client_core_rs::xrpc::XrpcBody;
use std::sync::Arc;
use wasm_rt::Egress;

use crate::materialize;
use crate::mount::Mount;
use crate::net::NetClient;
use crate::net::NetError;

/// The authority a guest addresses dispatch at. It resolves nowhere: the executor answers it.
const DISPATCH_AUTHORITY: &str = "dispatch.local";

/// Where a workload's calls to `dispatch.local` go. Whose call it is the executor decides, never
/// the guest ([`WorkloadCaller`]).
#[async_trait]
pub trait NoduleEgress: Send + Sync + 'static {
    async fn call(
        &self,
        caller: &WorkloadCaller,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: XrpcBody,
    ) -> (StatusCode, XrpcBody);
}

/// [`NoduleEgress`] through dispatch, as the wasmtime executor does it: every call is
/// authorized by [`egress::call`].
pub struct DispatchEgress(pub Client<DispatchProtocol>);

#[async_trait]
impl NoduleEgress for DispatchEgress {
    async fn call(
        &self,
        caller: &WorkloadCaller,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: XrpcBody,
    ) -> (StatusCode, XrpcBody) {
        egress::call(&self.0, Some(caller), method, path, headers, body).await
    }
}

/// One workload's egress: the shared [`NoduleEgress`] and the workload's own identity.
#[derive(Clone)]
pub(crate) struct WorkloadEgress {
    egress: Arc<dyn NoduleEgress>,
    caller: WorkloadCaller,
    /// The workload's own `#net` client and connection pool.
    net: Arc<NetClient>,
    /// The workload's working directory, which `materialize` places blobs in.
    mount: Option<Arc<dyn Mount>>,
}

impl WorkloadEgress {
    pub(crate) fn new(
        egress: Arc<dyn NoduleEgress>,
        caller: WorkloadCaller,
        allow_host_loopback: bool,
        mount: Option<Arc<dyn Mount>>,
    ) -> Self {
        Self {
            egress,
            caller,
            net: Arc::new(NetClient::new(allow_host_loopback)),
            mount,
        }
    }
}

/// A response a refusal or an answer from dispatch is, as the bytes the guest reads.
async fn response_of(
    (status, body): (StatusCode, XrpcBody),
) -> Result<http::Response<Bytes>, String> {
    let mut response = http::Response::builder().status(status);
    let bytes = match body {
        XrpcBody::Json(body) => {
            response = response.header(http::header::CONTENT_TYPE, "application/json");
            Bytes::from(body)
        }
        XrpcBody::Bytes(mut body) => {
            if let Some(mime) = body.mime.clone() {
                response = response.header(http::header::CONTENT_TYPE, mime);
            }
            let mut whole = Vec::new();
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|error| format!("a response body failed: {error}"))?;
                if whole.len() + chunk.len() > crate::MAX_BODY_OCTETS {
                    return Err(format!(
                        "a response body over {} bytes",
                        crate::MAX_BODY_OCTETS
                    ));
                }
                whole.extend_from_slice(&chunk);
            }
            Bytes::from(whole)
        }
    };
    response
        .header(http::header::CONTENT_LENGTH, bytes.len())
        .body(bytes)
        .map_err(|error| format!("a malformed response: {error}"))
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl Egress for WorkloadEgress {
    async fn send(&self, request: http::Request<Bytes>) -> Result<http::Response<Bytes>, String> {
        let this = self.clone();
        {
            let (mut parts, body) = request.into_parts();
            if parts.uri.authority().map(|authority| authority.as_str()) != Some(DISPATCH_AUTHORITY)
            {
                // Anything but dispatch is a `#net` request: authorized by `authorize_net`
                // (shared with the wasmtime executor), then performed by this workload's own
                // client, which re-checks every address it dials (see `net`).
                if let Err(refusal) = egress::authorize_net(
                    Some(&this.caller),
                    &parts.method,
                    &parts.uri,
                    &parts.headers,
                ) {
                    return response_of(refusal).await;
                }
                egress::strip_node_headers(&mut parts.headers);
                return match this
                    .net
                    .send(
                        http::Request::from_parts(parts, body),
                        crate::MAX_BODY_OCTETS,
                    )
                    .await
                {
                    Ok(response) => Ok(response),
                    // A destination in a refused range is answered as an undeclared host is.
                    Err(NetError::Refused(refused)) => {
                        tracing::warn!(%refused, "refused a network destination");
                        response_of(egress::net_refused()).await
                    }
                    Err(NetError::Transport(message)) => Err(message),
                };
            }
            let is_json = parts.method == Method::GET
                || parts
                    .headers
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(method_core::is_json_content_type);
            let body = if is_json {
                XrpcBody::Json(body.to_vec())
            } else {
                let mime = parts
                    .headers
                    .get(http::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                let length = body.len() as u64;
                let mut body = ByteBody::new(futures::stream::once(async move {
                    Ok::<_, std::io::Error>(body)
                }))
                .with_length(length);
                if let Some(mime) = mime {
                    body = body.with_mime(mime);
                }
                XrpcBody::Bytes(body)
            };
            // The one method served here and not through dispatch: its destination is the
            // workload's own working mount.
            if parts.method == Method::POST
                && parts.uri.path().strip_prefix("/xrpc/") == Some(materialize::NSID)
            {
                return response_of(
                    materialize::serve(
                        this.mount.as_deref(),
                        this.caller.signer,
                        &parts.headers,
                        body,
                    )
                    .await,
                )
                .await;
            }
            egress::strip_node_headers(&mut parts.headers);
            let answer = this
                .egress
                .call(
                    &this.caller,
                    &parts.method,
                    parts
                        .uri
                        .path_and_query()
                        .map_or(parts.uri.path(), |target| target.as_str()),
                    &parts.headers,
                    body,
                )
                .await;
            response_of(answer).await
        }
    }
}
