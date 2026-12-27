//! What a guest's outgoing `wasi:http` requests reach.

use std::sync::Arc;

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
use wasm_rt::Egress;

use crate::materialize;
use crate::mount::Mount;
use crate::net::NetClient;
use crate::net::NetError;
use crate::net::Sent;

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

/// What performs a workload's `#net` requests: natively the workload's own HTTP client
/// ([`NetClient`]), in a browser the worker's `fetch`. It answers a redirect as it came or
/// follows it itself, and says which.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub(crate) trait NetTransport: Send + Sync + 'static {
    /// Sends `request`, which `authorize_net` allowed, and reads the response whole, at most
    /// `max_body_octets` of body.
    async fn send(
        &self,
        request: http::Request<Bytes>,
        max_body_octets: usize,
    ) -> Result<Sent, NetError>;

    /// Whether the client follows a `3xx` itself. Such a client never shows the hop, so the
    /// egress authorizes the URL the answer came from instead of each hop before it is made, and
    /// cannot host a native-profile request, which promises the guest the redirect itself.
    fn follows_redirects(&self) -> bool;
}

/// One workload's egress: the shared [`NoduleEgress`] and the workload's own identity.
#[derive(Clone)]
pub(crate) struct WorkloadEgress {
    egress: Arc<dyn NoduleEgress>,
    caller: WorkloadCaller,
    /// The client this node performs `#net` requests with (see [`egress::NetPlatform`]).
    platform: egress::NetPlatform,
    /// What performs the workload's `#net` requests.
    net: Arc<dyn NetTransport>,
    /// The workload's working directory, which `materialize` places blobs in.
    mount: Option<Arc<dyn Mount>>,
}

impl WorkloadEgress {
    pub(crate) fn new(
        egress: Arc<dyn NoduleEgress>,
        caller: WorkloadCaller,
        platform: egress::NetPlatform,
        allow_host_loopback: bool,
        mount: Option<Arc<dyn Mount>>,
    ) -> Self {
        Self {
            egress,
            caller,
            platform,
            net: Arc::new(NetClient::new(allow_host_loopback)),
            mount,
        }
    }

    /// Performs a `#net` request, which [`egress::authorize_net`] decides hop by hop: a
    /// browser-workable permbind's request is followed through its redirects, as a browser would,
    /// and never shows the guest a `3xx`; any other permbind's is sent once and answered as it
    /// came, the guest following a redirect itself.
    async fn send_net(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<Bytes>, String> {
        let mut node = HeaderMap::new();
        egress::carry_node_headers(request.headers(), &mut node);
        let mut request = request;
        let mut redirects = 0;
        loop {
            let profile = match egress::authorize_net(
                Some(&self.caller),
                self.platform,
                request.method(),
                request.uri(),
                request.headers(),
            ) {
                Ok(profile) => profile,
                Err(refusal) => return response_of(refusal).await,
            };
            if profile == egress::NetProfile::Native && self.net.follows_redirects() {
                return Err(
                    "this node performs `#net` requests with the page's `fetch`, which follows \
                     a redirect instead of answering it as a native-profile permbind requires"
                        .to_owned(),
                );
            }
            egress::strip_node_headers(request.headers_mut());
            // What the next hop is computed from: the request as it went out.
            let sent = (
                request.method().clone(),
                request.uri().clone(),
                request.headers().clone(),
            );
            let answer = match self.net.send(request, crate::MAX_BODY_OCTETS).await {
                Ok(answer) => answer,
                // A destination in a refused range is answered as an undeclared host is.
                Err(NetError::Refused(refused)) => {
                    tracing::warn!(%refused, "refused a network destination");
                    return response_of(egress::net_refused()).await;
                }
                Err(NetError::Transport(message)) => return Err(message),
            };
            if profile != egress::NetProfile::Browser {
                return Ok(answer.response);
            }
            let (mut parts, body) = answer.response.into_parts();
            if let Some(reached) = answer.reached {
                // The client followed the redirects itself, as a browser does without showing
                // the page a `3xx`: nothing was known about the hops, so the URL the answer came
                // from is put through the same check. The browser has already made that request;
                // what is withheld is its answer, which is all a guest could learn from it.
                let mut headers = sent.2.clone();
                egress::carry_node_headers(&node, &mut headers);
                let reached_under = |method: &Method| {
                    egress::authorize_net(
                        Some(&self.caller),
                        self.platform,
                        method,
                        &reached,
                        &headers,
                    )
                };
                let allowed = match reached_under(&sent.0) {
                    Ok(_) => Ok(()),
                    // A `301`, `302` or `303` answering a `POST` is a `GET` in the browser, which
                    // the routine's permbind may allow where it does not allow the verb that was
                    // sent: either way the answer comes from a host it may reach.
                    Err(_) if sent.0 != Method::GET && reached_under(&Method::GET).is_ok() => {
                        Ok(())
                    }
                    Err(refusal) => Err(refusal),
                };
                if let Err(refusal) = allowed {
                    return response_of(refusal).await;
                }
                egress::hide_browser_response_headers(&mut parts.headers);
                return Ok(http::Response::from_parts(parts, body));
            }
            let hop = egress::redirect_hop(
                &sent.0,
                &sent.1,
                &sent.2,
                parts.status,
                parts.headers.get(http::header::LOCATION),
            )?;
            let Some(hop) = hop else {
                egress::hide_browser_response_headers(&mut parts.headers);
                return Ok(http::Response::from_parts(parts, body));
            };
            redirects += 1;
            if redirects > egress::MAX_REDIRECTS {
                return Err(format!(
                    "the request followed more than {} redirects",
                    egress::MAX_REDIRECTS
                ));
            }
            let mut next = http::Request::new(if hop.keeps_body { body } else { Bytes::new() });
            *next.method_mut() = hop.method;
            *next.uri_mut() = hop.uri;
            *next.headers_mut() = hop.headers;
            egress::carry_node_headers(&node, next.headers_mut());
            request = next;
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
                return this.send_net(http::Request::from_parts(parts, body)).await;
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

#[cfg(test)]
#[path = "egress_tests.rs"]
mod tests;
