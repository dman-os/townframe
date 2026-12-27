//! One client type over the ways to reach a node (ADR 033 section 5).
//!
//! Whoever holds the node lock serves the node's Unix socket for as long as it holds it, so a
//! node has one process and every other `day` is a client of it.
//!
//! - **Socket:** another process holds the node; calls are `POST /xrpc/<nsid>` over its socket,
//!   and the kernel's peer credentials make this process the operator. If that process is still
//!   booting, the client blocks on the node's boot lock until its socket is up, bounded by the
//!   connect deadline.
//! - **Holder:** nothing holds the node, so this process boots it, serves the socket for other
//!   `day`s, and serves the same XRPC router to itself without a socket. The request goes
//!   through the very router and `Anonymous::Acts(operator)` admission the listener uses, so
//!   routing, admission and the error mapping are not reimplemented here. After its command the
//!   holder stays up until the last client has disconnected.
//!
//! Commands see only [`NodeClient::call`], which is typed by the method it calls; the mode is a
//! fact they can report, not a branch they take. The untyped calls exist for `day exec`, which
//! takes any NSID and JSON from its caller, and for tests of the wire itself.

use std::sync::Arc;

use big_cabinet_core::authority::Authorization;
use big_dispatch::Anonymous;
use big_dispatch::Edge;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Invoke;
use day_node::Booted;
use day_node::LockRole;
use day_node::NodeDir;
use day_node::Reached;
use day_node::SocketState;
use method_core::HttpMethod;
use method_core::Unary;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
#[cfg(unix)]
use service_client_native_rs::DescriptorClient;
use service_utils_rs::Body;
use service_utils_rs::xrpc::DOMAIN_ERROR_FIELD;
use tower::ServiceExt;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

/// Raw exec takes JSON on argv and prints the entire result, both unsafe for these
/// methods. Even a schema mismatch diagnostic can quote the offending JSON value.
pub(crate) fn carries_invite_link(nsid: &str) -> bool {
    use big_cabinet_core::drawer::service::IssueInvite;
    use big_cabinet_core::drawer::service::OpenInvite;
    use big_cabinet_core::drawer::service::SubmitInviteBid;
    use method_core::Method;
    [IssueInvite::XRPC, OpenInvite::XRPC, SubmitInviteBid::XRPC]
        .iter()
        .any(|method| method.nsid == nsid)
}

/// The bound on one request or response body, the same as the listener's.
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// `day` supplies no extra datum schemas when it boots a node for a command or a server.
pub fn empty_schemas() -> Res<Arc<big_cabinet::SchemaRepo>> {
    Ok(Arc::new(big_cabinet::SchemaRepo::open(std::iter::empty())?))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// The node is held by `day node start`, with the peers service its `node.json` asks for.
    Serving,
    /// The node is held by a command (this one, or another running at the same time), which
    /// attaches no peers service.
    InProcess,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Serving => "serving",
            Self::InProcess => "in-process",
        }
    }

    /// Why a node reached this way may report no peers service.
    pub fn peers_note(self) -> &'static str {
        match self {
            Self::Serving => "the server's node.json has no peers section",
            Self::InProcess => "only a server attaches peers",
        }
    }
}

/// The byte body of a call, and what it asks of the answer (ADR 042): for a method whose body is
/// bytes, which moves neither as JSON.
#[derive(Debug, Default, Clone, Copy)]
pub struct Raw<'a> {
    /// A file streamed as the raw request body, so a procedure's input is never held whole.
    pub upload: Option<&'a std::path::Path>,
    /// The value of a `Range` request header, for a method that serves part of its answer.
    pub range: Option<&'a str>,
    /// Where an answer that is bytes is streamed to. An answer that is JSON, such as a method's
    /// own error, is returned as the [`Reply`] whatever this says.
    pub download: Option<&'a std::path::Path>,
}

/// What the node answered: the HTTP status and the JSON body, whatever the transport. A
/// non-success status is the operation's own XRPC error envelope, not a failure of the client.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
}

impl Reply {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Why a typed [`NodeClient::call`] did not return the method's output.
#[derive(Debug, thiserror::Error)]
pub enum CallError<E> {
    /// The method ran and failed with its own declared error.
    #[error("{name}: {error}")]
    Method {
        status: u16,
        /// The error's name as the node's XRPC envelope states it (the Lexicon's `errors` entry).
        name: String,
        error: E,
    },
    /// The node refused before the method could answer (an unclaimed NSID, input that is not the
    /// method's, a denial): an XRPC error envelope that carries no typed error of the method.
    #[error("{}: {}", body["error"].as_str().unwrap_or("unnamed error"), body["message"].as_str().unwrap_or_default())]
    Refused { status: u16, body: Value },
    /// The node could not be reached or answered something that is not XRPC.
    #[error("{0:#}")]
    Transport(eyre::Report),
}

impl<E> CallError<E> {
    /// The HTTP status of an answer, if the node answered.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Method { status, .. } | Self::Refused { status, .. } => Some(*status),
            Self::Transport(_) => None,
        }
    }
}

enum Transport {
    /// The one connection to the holder's socket, kept for every call (see
    /// [`day_node::Attached::http`]). Commands call one operation at a time.
    Socket(reqwest::Client),
    /// The booted node and the router that serves it. They are dropped together on stop: the
    /// router holds the dispatch client, which must not outlive the node it calls.
    Holder {
        booted: Box<Booted>,
        router: axum::Router,
    },
}

pub struct NodeClient {
    transport: Transport,
    mode: Mode,
    #[cfg(unix)]
    // The descriptor client API is shared by commands added on top of NodeClient.
    #[expect(
        dead_code,
        reason = "descriptor socket is used by native command integrations"
    )]
    fd_socket: Option<std::path::PathBuf>,
    socket: SocketState,
}

impl NodeClient {
    /// Reaches the node in `dir` ([`NodeDir::find_or_hold`]): through the socket of the process
    /// that holds it, or, if none does, by booting it here and serving its router to ourselves.
    pub async fn connect(dir: &NodeDir, deadline: std::time::Duration) -> Res<Self> {
        match dir
            .find_or_hold(LockRole::Command, empty_schemas()?, deadline)
            .await?
        {
            Reached::Held { booted, found } => {
                let router = big_dispatch::xrpc_router(
                    booted.node().core.dispatch.client.clone(),
                    Anonymous::Acts(Authorization::identity(booted.node().core.authority.root)),
                    Edge::Embedded,
                )
                .into_router();
                Ok(Self {
                    transport: Transport::Holder { booted, router },
                    mode: Mode::InProcess,
                    socket: found,
                    #[cfg(unix)]
                    fd_socket: None,
                })
            }
            Reached::Attached(attached) => Ok(Self {
                transport: Transport::Socket(attached.http),
                mode: if attached.role == Some(LockRole::Serve) {
                    Mode::Serving
                } else {
                    Mode::InProcess
                },
                #[cfg(unix)]
                fd_socket: Some(attached.fd_socket),
                socket: SocketState::Live,
            }),
        }
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// The socket's state when the client connected: for an in-process client, whether it found
    /// no socket or a stale one.
    pub fn socket_state(&self) -> SocketState {
        self.socket
    }

    /// Calls method `M` through the node's router, decoding its output, or its declared error from
    /// the XRPC error envelope's `operationError` detail.
    pub async fn call<M: Unary>(&self, input: M) -> Result<M::Output, CallError<M::Error>> {
        let input = serde_json::to_value(input).expect("a method input serializes");
        let reply = self
            .call_untyped(M::XRPC.nsid, M::XRPC.method, &input)
            .await
            .map_err(CallError::Transport)?;
        let unexpected = |shape: &str, error: serde_json::Error| -> ! {
            if carries_invite_link(M::XRPC.nsid) {
                panic!("{} answered an unexpected {shape}", M::XRPC.nsid);
            }
            panic!("{} answered an unexpected {shape}: {error}", M::XRPC.nsid)
        };
        if reply.is_success() {
            return Ok(serde_json::from_value(reply.body)
                .unwrap_or_else(|error| unexpected("shape", error)));
        }
        let name = reply.body["error"].as_str().unwrap_or_default().to_owned();
        match reply.body.get(DOMAIN_ERROR_FIELD) {
            Some(typed) => Err(CallError::Method {
                status: reply.status,
                name,
                error: serde_json::from_value(typed.clone())
                    .unwrap_or_else(|error| unexpected("error shape", error)),
            }),
            None => Err(CallError::Refused {
                status: reply.status,
                body: reply.body,
            }),
        }
    }

    /// The untyped escape hatch: calls the operation `nsid` through the node's router. A procedure (`HttpMethod::Post`)
    /// takes `input` as its JSON body; a query (`HttpMethod::Get`) takes it as its query string,
    /// so `input` must be an object of primitives (or arrays of them), the shape a query's
    /// Lexicon `parameters` take. The node holds the verb to the method's kind.
    pub async fn call_untyped(&self, nsid: &str, verb: HttpMethod, input: &Value) -> Res<Reply> {
        ensure_nsid(nsid)?;
        match &self.transport {
            Transport::Socket(http) => {
                let url = format!("http://localhost/xrpc/{nsid}");
                let request = match verb {
                    HttpMethod::Post => http.post(url).json(input),
                    HttpMethod::Get => http.get(url).query(&query_pairs(input)?),
                };
                let response = request.send().await?;
                Ok(Reply {
                    status: response.status().as_u16(),
                    body: response.json().await?,
                })
            }
            Transport::Holder { router, .. } => {
                let request = match verb {
                    HttpMethod::Post => http::Request::post(format!("/xrpc/{nsid}"))
                        .header(http::header::CONTENT_TYPE, "application/json")
                        .body(axum::body::Body::from(serde_json::to_vec(input)?))?,
                    HttpMethod::Get => http::Request::get(format!(
                        "/xrpc/{nsid}?{}",
                        serde_urlencoded::to_string(query_pairs(input)?)?
                    ))
                    .body(axum::body::Body::empty())?,
                };
                let response = router
                    .clone()
                    .oneshot(request)
                    .await
                    .unwrap_or_else(|never| match never {});
                let status = response.status().as_u16();
                let bytes = axum::body::to_bytes(response.into_body(), MAX_BODY_BYTES).await?;
                Ok(Reply {
                    status,
                    body: serde_json::from_slice(&bytes)?,
                })
            }
        }
    }

    /// [`Self::call_untyped`] for a method whose body is bytes (ADR 042). `params` is an object of
    /// primitives and is the query string for either verb, since the body is the file. An answer
    /// that is JSON is the [`Reply`]; one that is bytes is streamed to `raw.download` and the
    /// reply describes it (`contentType`, `contentRange` and `octets`).
    pub async fn call_untyped_bytes(
        &self,
        nsid: &str,
        verb: HttpMethod,
        params: &Value,
        raw: Raw<'_>,
    ) -> Res<Reply> {
        use futures::StreamExt;
        use tokio::io::AsyncWriteExt;
        ensure_nsid(nsid)?;
        let query = query_pairs(params)?;
        let upload = match raw.upload {
            Some(path) => Some(
                tokio::fs::File::open(path)
                    .await
                    .wrap_err_with(|| format!("opening {}", path.display()))?,
            ),
            None => None,
        };
        let header = |headers: &http::HeaderMap, name: http::HeaderName| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let (status, content_type, content_range, mut chunks) = match &self.transport {
            Transport::Socket(http) => {
                let url = format!("http://localhost/xrpc/{nsid}");
                let mut request = match verb {
                    HttpMethod::Post => http.post(url),
                    HttpMethod::Get => http.get(url),
                }
                .query(&query);
                if let Some(file) = upload {
                    request = request
                        .header(http::header::CONTENT_TYPE, "application/octet-stream")
                        .body(reqwest::Body::wrap_stream(
                            tokio_util::io::ReaderStream::new(file),
                        ));
                }
                if let Some(range) = raw.range {
                    request = request.header(http::header::RANGE, range);
                }
                let response = request.send().await?;
                (
                    response.status().as_u16(),
                    header(response.headers(), http::header::CONTENT_TYPE),
                    header(response.headers(), http::header::CONTENT_RANGE),
                    response
                        .bytes_stream()
                        .map(|chunk| chunk.map_err(eyre::Report::from))
                        .boxed(),
                )
            }
            Transport::Holder { router, .. } => {
                let mut request = http::Request::builder()
                    .method(match verb {
                        HttpMethod::Post => http::Method::POST,
                        HttpMethod::Get => http::Method::GET,
                    })
                    .uri(format!(
                        "/xrpc/{nsid}?{}",
                        serde_urlencoded::to_string(&query)?
                    ));
                if let Some(range) = raw.range {
                    request = request.header(http::header::RANGE, range);
                }
                let body = match upload {
                    Some(file) => {
                        request =
                            request.header(http::header::CONTENT_TYPE, "application/octet-stream");
                        axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(file))
                    }
                    None => axum::body::Body::empty(),
                };
                let response = router
                    .clone()
                    .oneshot(request.body(body)?)
                    .await
                    .unwrap_or_else(|never| match never {});
                (
                    response.status().as_u16(),
                    header(response.headers(), http::header::CONTENT_TYPE),
                    header(response.headers(), http::header::CONTENT_RANGE),
                    response
                        .into_body()
                        .into_data_stream()
                        .map(|chunk| chunk.map_err(eyre::Report::from))
                        .boxed(),
                )
            }
        };
        if content_type
            .as_deref()
            .is_some_and(method_core::is_json_content_type)
        {
            let mut body = Vec::new();
            while let Some(chunk) = chunks.next().await {
                body.extend_from_slice(&chunk?);
                eyre::ensure!(
                    body.len() <= MAX_BODY_BYTES,
                    "the node's JSON answer is over {MAX_BODY_BYTES} octets"
                );
            }
            return Ok(Reply {
                status,
                body: serde_json::from_slice(&body)?,
            });
        }
        let Some(download) = raw.download else {
            eyre::bail!(
                "the node answered bytes ({}); pass an output file to receive them",
                content_type.as_deref().unwrap_or("no content type")
            );
        };
        let mut file = tokio::fs::File::create(download)
            .await
            .wrap_err_with(|| format!("creating {}", download.display()))?;
        let mut octets = 0u64;
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            octets += chunk.len() as u64;
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        Ok(Reply {
            status,
            body: json!({
                "contentType": content_type,
                "contentRange": content_range,
                "octets": octets,
            }),
        })
    }
    /// Sends a descriptor batch to `blobs.importFile`, preserving one result per path.
    #[cfg(unix)]
    // The descriptor import entry point is consumed by command integrations.
    #[expect(
        dead_code,
        reason = "descriptor import is used by native command integrations"
    )]
    pub async fn import_files(
        &self,
        operation: &str,
        parameters: &Value,
        paths: &[std::path::PathBuf],
    ) -> Res<Vec<Value>> {
        if let Transport::Socket(_) = &self.transport {
            let socket = self
                .fd_socket
                .as_ref()
                .expect("socket clients have a descriptor socket");
            return DescriptorClient::unix(socket)
                .call_files(operation, parameters, paths)
                .await
                .map_err(Into::into);
        }

        let descriptors = paths
            .iter()
            .map(std::fs::File::open)
            .map(|file| file.map(Into::into))
            .collect::<Result<Vec<std::os::fd::OwnedFd>, _>>()?;
        let Transport::Holder { booted, .. } = &self.transport else {
            unreachable!("transport was checked above");
        };
        let envelope = service_utils_rs::Envelope::with_metadata(
            service_utils_rs::RequestContext::root(),
            Authorization::identity(booted.node().core.authority.root).metadata(),
            Invoke::json(operation, parameters.clone(), InvocationContext::default()),
        )
        .with_body(Body::Descriptors(
            service_utils_rs::descriptor::DescriptorBody::from_fds(descriptors),
        ));
        let response = booted
            .node()
            .core
            .dispatch
            .client
            .call_with_metadata(envelope)
            .await?;
        match response.output.body {
            Body::Json(value) => value
                .as_array()
                .cloned()
                .ok_or_else(|| eyre::eyre!("descriptor call did not return an array")),
            _ => Err(eyre::eyre!("descriptor call returned a non-JSON body")),
        }
    }

    /// Stops the node this client booted, once no other client is connected to it. A client of
    /// another process's node has nothing to stop.
    pub async fn stop(self) -> Res<()> {
        match self.transport {
            Transport::Socket(_) => Ok(()),
            Transport::Holder { booted, router } => {
                drop(router);
                // No new client is accepted from here on; the ones already connected finish.
                #[cfg(unix)]
                booted
                    .node()
                    .fd_clients
                    .as_ref()
                    .expect("a holder boots with its descriptor socket attached")
                    .drain()
                    .await?;
                booted
                    .node()
                    .unix_clients
                    .as_ref()
                    .expect("a holder boots with its socket attached")
                    .drain()
                    .await?;
                booted.stop().await
            }
        }
    }
}

/// The node's XRPC surface as a typed service client takes it (`service_client_core_rs::Client`),
/// for a command that drives a library written against that client rather than calling one method.
/// It carries the request as encoded, headers included, which [`NodeClient::call`] does not.
///
/// A type of its own, which such a library can clone. Implementing the trait on `&NodeClient`
/// instead makes rustc stop reporting dead code among `NodeClient`'s own methods.
#[derive(Clone)]
pub struct NodeXrpc(pub Arc<NodeClient>);

impl HttpTransport for NodeXrpc {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let XrpcBody::Json(body) = request.body else {
            unimplemented!("a byte body goes through `call_untyped_bytes`");
        };
        let failed = |message: String| HttpTransportError { message };
        match &self.0.transport {
            Transport::Socket(http) => {
                let response = http
                    .request(request.method, format!("http://localhost/{}", request.path))
                    .headers(request.headers)
                    .body(body)
                    .send()
                    .await
                    .map_err(|error| failed(error.to_string()))?;
                Ok(XrpcResponse {
                    status: response.status(),
                    headers: response.headers().clone(),
                    body: XrpcBody::json(
                        response
                            .bytes()
                            .await
                            .map_err(|error| failed(error.to_string()))?,
                    ),
                })
            }
            Transport::Holder { router, .. } => {
                let mut outgoing = http::Request::builder()
                    .method(request.method)
                    .uri(format!("/{}", request.path));
                *outgoing
                    .headers_mut()
                    .expect("a method and a path make a request") = request.headers;
                let response = router
                    .clone()
                    .oneshot(
                        outgoing
                            .body(axum::body::Body::from(body))
                            .expect("a method and a path make a request"),
                    )
                    .await
                    .unwrap_or_else(|never| match never {});
                let (parts, body) = response.into_parts();
                Ok(XrpcResponse {
                    status: parts.status,
                    headers: parts.headers,
                    body: XrpcBody::json(
                        axum::body::to_bytes(body, MAX_BODY_BYTES)
                            .await
                            .map_err(|error| failed(error.to_string()))?,
                    ),
                })
            }
        }
    }
}

/// Refuses text that cannot be an NSID or an NSID prefix (an authority): what the router is
/// keyed by.
pub fn ensure_nsid(nsid: &str) -> Res<()> {
    eyre::ensure!(
        !nsid.is_empty()
            && nsid
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-'),
        "`{nsid}` is not an NSID (dot-separated letters, digits and hyphens)"
    );
    Ok(())
}

/// The query string pairs of a query's `input`: each property a pair, an array a pair per item
/// (atproto's `parameters` are primitives or arrays of them), `null` omitted.
fn query_pairs(input: &Value) -> Res<Vec<(String, String)>> {
    let Value::Object(object) = input else {
        eyre::bail!("a query's input is an object of parameters, not {input}");
    };
    let scalar = |name: &str, value: &Value| -> Res<String> {
        match value {
            Value::String(text) => Ok(text.clone()),
            Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
            other => eyre::bail!("parameter `{name}` is not a primitive: {other}"),
        }
    };
    let mut pairs = Vec::new();
    for (name, value) in object {
        match value {
            Value::Null => {}
            Value::Array(items) => {
                for item in items {
                    pairs.push((name.clone(), scalar(name, item)?));
                }
            }
            value => pairs.push((name.clone(), scalar(name, value)?)),
        }
    }
    Ok(pairs)
}
