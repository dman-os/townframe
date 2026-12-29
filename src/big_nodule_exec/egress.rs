//! The `dispatch.local` egress, independent of what hosts the handler: the only outgoing request
//! a nodule's handler can make.
//!
//! `GET /xrpc/<nsid>?<params>` (a query) or `POST /xrpc/<nsid>` (a procedure), as the typed
//! client sends them, with `authorization: Bearer <capability id>`, is invoked through dispatch
//! with the calling workload's nodule actor as the signer. A GET reaches dispatch as the same
//! [`HttpForm::Get`] the node's XRPC listener (`big_dispatch::xrpc_router`) hands it, so the
//! query string is decoded by the method's Lexicon `parameters` in one place, and a verb that
//! is not the method's kind is refused by dispatch as it is for the listener. A guest's bodies
//! carry either application/json bytes or pull-based wasi:http byte streams (ADR 042 §2). Byte
//! methods receive their parameters from the query string beside the stream, and byte answers
//! preserve their MIME and known length. The call's origin is [`Origin::Remote`], never inherited
//! from whoever the nodule is serving, so a local-only method is refused (ADR 042 §3). Dispatch then admits the call as it
//! admits any other: the capability must be live, permit the NSID and be bound to that actor, so
//! a handler that presents another nodule's capability id is denied there. Nothing else the
//! handler says (headers, body) is trusted as identity. The trace and `x-timeout-ms` budget
//! continue into the nested call, so it stays inside the outer call's budget; its request id is
//! new. An executor adapts its transport to [`call`] and supplies the signer from its own table,
//! so every executor authorizes a handler's calls the same way.
//!
//! A request to any other URL is network access, which only a `#net` permbind opens (ADR 049
//! §2). [`authorize_net`] is the one check of it, as [`call`] is of dispatch: the routine, named
//! by the capability it presents in `x-nodule-capability` (never forwarded; it is the node's, not
//! the destination's), must take a `#net` permbind that matches the scheme's port, host and
//! method, and the cartridge must hold the matching `grant/net`. The executor then performs the
//! request itself with its own HTTP client.
//!
//! What a `#net` permbind allows is the same on every node, but how a node performs it is not: a
//! native node dials addresses itself, while a webnode has nothing but the page's `fetch`. So the
//! permbind says which of the two it needs ([`big_cartridges_core::PermbindNet::browser`]), and
//! [`authorize_net`] answers with the [`NetProfile`] the request is held to. A
//! [`NetProfile::Browser`] request is held to what a browser's `fetch` can perform on every
//! platform: HTTPS only, no forbidden request header, no forbidden verb, redirects followed by
//! the host (a browser never shows a page a `3xx` or its `Location`) and `Set-Cookie` hidden from
//! the guest. A [`NetProfile::Native`] request is whatever the permbind and the grant allow, and
//! on a [`NetPlatform::Browser`] node a permbind that states `browser: false` is not a way out at
//! all: a request is answered as if the routine took only its browser-workable permbinds, and is
//! refused as unperformable when it takes none that match.

use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cartridges_core::PermbindNet;
use big_dispatch_core::Body;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::HttpForm;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Invoke;
use big_dispatch_core::Origin;
use bytes::Bytes;
use futures::StreamExt;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use http::Uri;
use http_body::Frame;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::Limited;
use http_body_util::StreamBody;
use http_body_util::combinators::UnsyncBoxBody;
use method_core::ByteBody;
use method_core::ContextError;
use method_core::Method as _;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::transport::Client;
use service_client_core_rs::xrpc::XrpcBody;
use service_core_rs::ClientError;
use service_core_rs::HttpMetadata;
use service_core_rs::RequestContext;
use service_core_rs::xrpc::NODULE_CAPABILITY_HEADER;
use service_core_rs::xrpc::bearer_token;
use service_core_rs::xrpc::domain_error_envelope;
use service_core_rs::xrpc::request_context;
use url::Url;

use crate::authority::MissingAuthorityLookup;
use crate::authority::NetRefusal;

/// Message bodies larger than this fail the call, in both directions: a handler's response and a
/// guest's outgoing request into dispatch. Either is a JSON value held in memory (several times
/// its encoded size once parsed) and carried over a service call, so it is capped at 4 MiB;
/// anything bigger belongs in a blob that the operation passes or returns an id for.
pub const MAX_MESSAGE_OCTETS: usize = 4 * 1024 * 1024;

/// The body of a guest's request or of dispatch's answer, as an executor's transport carries it.
pub type HttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

fn json_response(status: StatusCode, body: Value) -> (StatusCode, XrpcBody) {
    (
        status,
        XrpcBody::json(serde_json::to_vec(&body).expect("a JSON value serializes")),
    )
}

/// [`call`] for an executor whose transport speaks `http` types: reads `request`'s body (a JSON
/// body in full, under [`MAX_MESSAGE_OCTETS`]; any other as the pull-based byte stream ADR 042 §2
/// describes) and takes its method, target and headers. Every executor adapts its request this
/// one way, so the body rules are not restated per transport.
pub async fn call_http<B>(
    dispatch: &Client<DispatchProtocol>,
    caller: Option<&WorkloadCaller>,
    request: http::Request<B>,
) -> (StatusCode, XrpcBody)
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let (parts, body) = request.into_parts();
    let content_type = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let is_json =
        parts.method == Method::GET || content_type.is_some_and(method_core::is_json_content_type);
    let body = if is_json {
        let Ok(body) = Limited::new(body, MAX_MESSAGE_OCTETS).collect().await else {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({
                    "error": "InvalidRequest",
                    "message": "the request body failed or is too large"
                }),
            );
        };
        XrpcBody::Json(body.to_bytes().to_vec())
    } else {
        let mut bytes = ByteBody::new(
            body.into_data_stream()
                .map(|chunk| chunk.map_err(|error| std::io::Error::other(format!("{error:?}")))),
        );
        if let Some(mime) = content_type {
            bytes = bytes.with_mime(mime.to_owned());
        }
        if let Some(length) = parts
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
        {
            bytes = bytes.with_length(length);
        }
        XrpcBody::Bytes(bytes)
    };
    call(
        dispatch,
        caller,
        &parts.method,
        parts
            .uri
            .path_and_query()
            .map_or(parts.uri.path(), |target| target.as_str()),
        &parts.headers,
        body,
    )
    .await
}

/// [`call`]'s answer as an `http` response: a JSON answer in full, a byte answer as a stream
/// that keeps its MIME and known length.
pub fn http_response(status: StatusCode, body: XrpcBody) -> http::Response<HttpBody> {
    let (body, mime, length) = match body {
        XrpcBody::Json(body) => {
            let length = body.len() as u64;
            (
                Full::new(Bytes::from(body))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
                Some("application/json".to_owned()),
                Some(length),
            )
        }
        XrpcBody::Bytes(body) => {
            let (mime, length) = (body.mime.clone(), body.length);
            (
                StreamBody::new(body.map(|chunk| chunk.map(Frame::data))).boxed_unsync(),
                mime,
                length,
            )
        }
    };
    let mut builder = http::Response::builder().status(status);
    if let Some(mime) = mime {
        builder = builder.header(http::header::CONTENT_TYPE, mime);
    }
    if let Some(length) = length {
        builder = builder.header(http::header::CONTENT_LENGTH, length);
    }
    builder.body(body).expect("a well-formed response")
}

/// Who a handler's outgoing calls are made as, from the executor's table: never anything the
/// handler said.
#[derive(Clone)]
pub struct WorkloadCaller {
    /// The calling workload's own actor capability.
    pub signer: CapId,
    /// What refines a refused call of one of its routines (see [`call`]). `None` for a workload
    /// that is not a cartridge's routine (an interim non-cartridge Clay micro): it has no `uses`
    /// to refine against, so its refusals go out as dispatch gave them, and it has no `#net`
    /// permbinds, so every non-dispatch request is refused as undeclared.
    pub missing_authority: Option<MissingAuthorityLookup>,
}

/// Runs a handler's outgoing request through dispatch. A malformed request is answered like an
/// XRPC server would, not refused as a transport failure.
///
/// `caller` is the calling workload's identity, from the executor's table. `None` means the workload has been stopped (its nodule disabled,
/// upgraded or retired) while one of its requests was still running, so it has no identity left
/// to call with. That is a lifecycle race, not a broken invariant, and is answered the way a
/// proxy answers a call from a drained upstream rather than crashing the node.
///
/// A call dispatch refuses as [`DispatchError::Denied`] is refined by `missing_authority`: when
/// the routine's `uses` declare the method and no grant covers it yet, the answer is the
/// cartridge's `MissingAuthority`, which the guest's typed client decodes (ADR 049 §4.3).
pub async fn call(
    dispatch: &Client<DispatchProtocol>,
    caller: Option<&WorkloadCaller>,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body: XrpcBody,
) -> (StatusCode, XrpcBody) {
    let bad = |status: StatusCode, error: &str, message: &str| {
        json_response(status, json!({ "error": error, "message": message }))
    };
    let Some(target) = path.strip_prefix("/xrpc/") else {
        return bad(
            StatusCode::NOT_FOUND,
            "NotFound",
            "dispatch.local serves GET and POST /xrpc/<nsid> only",
        );
    };
    // The query string stays percent-encoded: dispatch decodes it, as it does for the listener.
    let (operation, query) = target.split_once('?').unwrap_or((target, ""));
    let http = match *method {
        Method::GET => {
            if !matches!(&body, XrpcBody::Json(body) if body.is_empty()) {
                return bad(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    "query operations must not carry a request body",
                );
            }
            HttpForm::Get {
                query: query.to_owned(),
            }
        }
        Method::POST => HttpForm::Post {
            query: query.to_owned(),
        },
        _ => {
            return bad(
                StatusCode::METHOD_NOT_ALLOWED,
                "InvalidRequest",
                "dispatch.local serves GET and POST /xrpc/<nsid> only",
            );
        }
    };
    let operation = operation.to_owned();
    // The same parser every XRPC server hop uses: trace, the budget from the relative
    // `x-timeout-ms`, `authorization` and `idempotency-key`. The nested call is a hop of its
    // own: a fresh request id (the handler's id is the delivery hop's, and the outer call is
    // still in flight under its own) and a child span of the incoming trace.
    let (request_context, metadata) = match request_context(headers) {
        Ok((parsed, metadata)) => (parsed.next_hop(), metadata),
        Err(message) => return bad(StatusCode::BAD_REQUEST, "InvalidRequest", &message),
    };
    // The token is the bare capability id the handler was delivered. Never the
    // `<authority>.<signer>` form: the signer is the workload's own.
    let Some(authority) = metadata
        .authorization
        .as_deref()
        .and_then(bearer_token)
        .and_then(|id| serde_json::from_value::<CapId>(Value::String(id.to_owned())).ok())
    else {
        return bad(
            StatusCode::UNAUTHORIZED,
            "AuthRequired",
            "an `authorization: Bearer <capability id>` header is required",
        );
    };
    let idempotency_key = metadata.idempotency_key;
    let input = match &body {
        XrpcBody::Json(body) if body.is_empty() => Value::Null,
        XrpcBody::Json(body) => match serde_json::from_slice(body) {
            Ok(input) => input,
            Err(_) => {
                return bad(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    "the request body is not JSON",
                );
            }
        },
        XrpcBody::Bytes(_) => Value::Null,
    };
    let Some(caller) = caller else {
        return bad(
            StatusCode::SERVICE_UNAVAILABLE,
            "WorkloadStopped",
            "the calling handler has been stopped",
        );
    };
    let invocation = InvocationContext {
        idempotency_key: idempotency_key.clone(),
        http: Some(http),
        range: None,
        origin: Origin::Remote,
    };
    // `Invoke` takes the operation, which a refusal is attributed by.
    let called = operation.clone();
    let invoke = match body {
        XrpcBody::Json(_) => Invoke::json(operation, input, invocation),
        XrpcBody::Bytes(body) => Invoke {
            operation,
            parameters: Value::Null,
            body: Body::Bytes(body),
            context: invocation,
        },
    };
    let result = dispatch
        .call_with(
            request_context.clone(),
            HttpMetadata {
                idempotency_key: idempotency_key.clone(),
                ..Authorization {
                    authority,
                    signer: caller.signer,
                }
                .metadata()
            },
            invoke,
        )
        .await;
    match result {
        Ok(output) => match output.body {
            Body::Json(output) => {
                if called == CreateDrawer::XRPC.nsid
                    && let Err(refusal) =
                        grant_created_drawer(caller, &request_context, &output).await
                {
                    return refusal;
                }
                json_response(StatusCode::OK, output)
            }
            Body::Bytes(body) => (StatusCode::OK, XrpcBody::Bytes(body)),
            #[cfg(unix)]
            Body::Descriptors(_) => bad(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "descriptor bodies are native-only",
            ),
        },
        Err(ClientError::Method(error)) => {
            dispatch_error_response(match &caller.missing_authority {
                Some(lookup) => lookup.refine(authority, &called, error),
                None => error,
            })
        }
        Err(ClientError::Transport { message, .. }) => {
            panic!("in-process dispatch transport failed: {message}")
        }
    }
}

/// A drawer the routine just created (`output` is `createDrawer`'s answer) is the service's actor's,
/// because the routine called with a handle the service minted. The runtime grants it down to the
/// cartridge before the routine hears of it, so the routine's next invocation reaches it. `Err` is
/// the answer to give the routine instead.
async fn grant_created_drawer(
    caller: &WorkloadCaller,
    request_context: &RequestContext,
    output: &Value,
) -> Result<(), (StatusCode, XrpcBody)> {
    let Some(lookup) = &caller.missing_authority else {
        return Ok(());
    };
    let created: DrawerHandle = serde_json::from_value(output.clone())
        .expect("dispatch validated createDrawer's output against its Lexicon");
    match lookup
        .drawer_created(request_context, DocId::new(created.drawer.node().0))
        .await
    {
        Ok(true) => Ok(()),
        Ok(false) => Err(json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "WorkloadStopped", "message": "the nodule service is shutting down" }),
        )),
        Err(error) => Err(json_response(
            StatusCode::BAD_GATEWAY,
            json!({
                "error": "BadGateway",
                "message": format!("the created drawer could not be granted: {error}"),
            }),
        )),
    }
}

/// The client that performs a `#net` request on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetPlatform {
    /// The node's own HTTP client, which resolves and dials every address itself.
    Native,
    /// The page's `fetch`, in a worker: the only client a webnode has.
    Browser,
}

/// The rules one `#net` request is held to, from the permbind that allows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetProfile {
    /// A permbind that states `browser: false`: whatever its host, port and verbs allow, and the
    /// guest itself follows any redirect.
    Native,
    /// A permbind that states `browser: true`: what a browser's `fetch` can perform, enforced on
    /// every platform so that such a permbind means the same thing on each.
    Browser,
}

/// How many redirects a [`NetProfile::Browser`] request may follow before it fails, as a browser's
/// `fetch` does: a request whose redirect count passes twenty is a network error.
pub const MAX_REDIRECTS: usize = 20;

/// The request-header names a browser's `fetch` never lets a page set (WHATWG fetch, "forbidden
/// request-header"): the user agent stays in control of them, so on the web a guest's value is
/// dropped without a word. Every node refuses such a request instead of sending something the
/// guest did not write.
const FORBIDDEN_REQUEST_HEADERS: &[&str] = &[
    "accept-charset",
    "accept-encoding",
    "access-control-request-headers",
    "access-control-request-method",
    "connection",
    "content-length",
    "cookie",
    "cookie2",
    "date",
    "dnt",
    "expect",
    "host",
    "keep-alive",
    "origin",
    "referer",
    "set-cookie",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "via",
];

/// The response-header names a browser's `fetch` never exposes to a page (WHATWG fetch, "forbidden
/// response-header name").
const FORBIDDEN_RESPONSE_HEADERS: &[&str] = &["set-cookie", "set-cookie2"];

/// The header names that describe a request's body, which a redirect that turns the request into
/// a `GET` drops with it (WHATWG fetch, "request-body-header name").
const REQUEST_BODY_HEADERS: &[&str] = &[
    "content-encoding",
    "content-language",
    "content-location",
    "content-type",
];

/// The header names that carry a method override, which a browser refuses only when the method
/// they name is a forbidden one.
const METHOD_OVERRIDE_HEADERS: &[&str] = &[
    "x-http-method",
    "x-http-method-override",
    "x-method-override",
];

/// Whether the workload's handler may send `method` to `uri`, a URL that is not `dispatch.local`
/// (see the module docs), and the [`NetProfile`] it may do so under. `Err` is the answer to give
/// the handler instead of sending: a declared but ungranted request is the cartridge's
/// `MissingAuthority` (403, decoded by the guest's typed client), an undeclared one `Denied`
/// (403), and a URL that is not `http` or `https` with a host is a 400. `caller` is `None` when
/// the workload has been stopped (see [`call`]). On a [`NetPlatform::Browser`] node a request that
/// only a `browser: false` permbind allows is `Denied` too, and the message says why.
///
/// Every hop of a redirect chain is put through this again: a browser follows a redirect without
/// showing it to the page, so a hop the routine has no permbind or grant for must never be made.
pub fn authorize_net(
    caller: Option<&WorkloadCaller>,
    platform: NetPlatform,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<NetProfile, (StatusCode, XrpcBody)> {
    let Some(caller) = caller else {
        return Err(json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "WorkloadStopped", "message": "the calling handler has been stopped" }),
        ));
    };
    let invalid = |message: &str| {
        json_response(
            StatusCode::BAD_REQUEST,
            json!({ "error": "InvalidRequest", "message": message }),
        )
    };
    let default_port = match uri.scheme_str() {
        Some("http") => 80,
        Some("https") => 443,
        _ => return Err(invalid("a network request must be to an http or https URL")),
    };
    let Some(host) = uri.host() else {
        return Err(invalid("a network request must name a host"));
    };
    let port = uri.port_u16().unwrap_or(default_port);
    // Without a routine's capability there is no `uses` to check: refused as undeclared.
    let Some(capability) = headers
        .get(NODULE_CAPABILITY_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|id| serde_json::from_value::<CapId>(Value::String(id.to_owned())).ok())
    else {
        return Err(dispatch_error_response(DispatchError::Denied));
    };
    let Some(lookup) = &caller.missing_authority else {
        return Err(dispatch_error_response(DispatchError::Denied));
    };
    let profile = lookup
        .authorize_net(platform, capability, method.as_str(), host, port)
        .map_err(|refusal| match refusal {
            NetRefusal::MissingAuthority(error) => dispatch_error_response(error),
            NetRefusal::Denied => net_refused(),
            // A node whose only client is the page's `fetch` never performs what a native-profile
            // permbind allows, granted or not: it says so here rather than answering
            // `MissingAuthority` for a grant nobody could give on this node.
            NetRefusal::Unperformable => net_denied(
                "this node reaches the network only through the page's `fetch`, and the `#net` \
                 permbind that allows this request states `browser: false`",
            ),
        })?;
    if profile == NetProfile::Browser
        && let Some(reason) = browser_cannot_send(method, uri, headers)
    {
        return Err(net_denied(&reason));
    }
    Ok(profile)
}

/// The answer for a request [`authorize_net`] allowed but whose destination the executor refused
/// when it resolved it (loopback, link-local, metadata, unspecified, multicast, documentation or
/// a private range): the same `Denied` as an undeclared host, since no grant could change it.
pub fn net_refused() -> (StatusCode, XrpcBody) {
    dispatch_error_response(DispatchError::Denied)
}

/// The answer for a request no grant could make sendable: a browser-workable permbind does not
/// reach plain HTTP, and a node with only the page's `fetch` does not perform a native-profile
/// permbind at all.
fn net_denied(message: &str) -> (StatusCode, XrpcBody) {
    json_response(
        StatusCode::FORBIDDEN,
        json!({ "error": "Denied", "message": message }),
    )
}

/// Why a browser's `fetch` cannot perform this request as it stands, or `None` when it can.
fn browser_cannot_send(method: &Method, uri: &Uri, headers: &HeaderMap) -> Option<String> {
    if uri.scheme_str() != Some("https") {
        return Some("a browser-workable `#net` permbind reaches HTTPS only".to_owned());
    }
    // `fetch` refuses to construct a request from a URL that carries credentials, so what a
    // native client would turn into a Basic `authorization` header is a request the web cannot
    // make at all.
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Some("a browser never sends the credentials in a URL".to_owned());
    }
    if !PermbindNet::browser_allows_method(method.as_str()) {
        return Some(format!("a browser never sends `{method}`"));
    }
    for name in headers.keys() {
        let name = name.as_str();
        if FORBIDDEN_REQUEST_HEADERS
            .iter()
            .any(|forbidden| name.eq_ignore_ascii_case(forbidden))
            || name.starts_with("proxy-")
            || name.starts_with("sec-")
        {
            return Some(format!(
                "a browser never sends the `{name}` header, so a browser-workable `#net` \
                 permbind does not reach a request that sets it"
            ));
        }
        if METHOD_OVERRIDE_HEADERS
            .iter()
            .any(|override_name| name.eq_ignore_ascii_case(override_name))
            && headers
                .get_all(name)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(','))
                .any(|method| !PermbindNet::browser_allows_method(method.trim()))
        {
            return Some(format!(
                "the `{name}` header names a verb a browser never sends"
            ));
        }
    }
    None
}

/// What a `3xx` answer means for the next hop of a [`NetProfile::Browser`] request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedirectHop {
    /// The verb of the next request.
    pub method: Method,
    /// Where the next request goes, resolved against the request the answer came from.
    pub uri: Uri,
    /// The headers of the next request.
    pub headers: HeaderMap,
    /// Whether the body is carried to the next hop; a redirect that turns the request into a
    /// `GET` drops it.
    pub keeps_body: bool,
}

/// The next hop of a [`NetProfile::Browser`] request after `status` answered it, as a browser's
/// `fetch` would make it (WHATWG fetch, "HTTP-redirect fetch"), or `None` when the answer is not a
/// redirect to follow: another status, or a redirect with no `Location`. `Err` is why the hop
/// cannot be made, which fails the request as a transport failure.
///
/// `method`, `uri` and `headers` are those of the request the answer came from, with the node's
/// own headers already removed. A `301` or `302` answering a `POST`, and a `303` answering
/// anything but a `GET` or a `HEAD`, become a `GET` with the body and its headers dropped; a hop
/// to another origin loses its `Authorization`, as the moment another origin is seen does.
pub fn redirect_hop(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    status: StatusCode,
    location: Option<&HeaderValue>,
) -> Result<Option<RedirectHop>, String> {
    if !matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
        return Ok(None);
    }
    let Some(location) = location else {
        return Ok(None);
    };
    let location = location
        .to_str()
        .map_err(|_| "the redirect's `Location` is not text a URL can be made of".to_owned())?;
    // The browser's own URL parser resolves the reference, so a relative `Location` lands where a
    // page's `fetch` would send it and nowhere else.
    let from = Url::parse(&uri.to_string())
        .map_err(|error| format!("the request's URL cannot be redirected from: {error}"))?;
    let to = from
        .join(location)
        .map_err(|error| format!("the redirect's `Location` is not a URL: {error}"))?;
    let target: Uri = to.as_str().parse().map_err(|error| {
        format!("the redirect's target `{to}` is not a request target: {error}")
    })?;
    let mut headers = headers.clone();
    let mut method = method.clone();
    let mut keeps_body = true;
    if (matches!(status.as_u16(), 301 | 302) && method == Method::POST)
        || (status == StatusCode::SEE_OTHER && method != Method::GET && method != Method::HEAD)
    {
        method = Method::GET;
        keeps_body = false;
        for name in REQUEST_BODY_HEADERS {
            headers.remove(*name);
        }
    }
    if !same_origin(&from, &to) {
        headers.remove(http::header::AUTHORIZATION);
    }
    Ok(Some(RedirectHop {
        method,
        uri: target,
        headers,
        keeps_body,
    }))
}

/// Removes from a response to a [`NetProfile::Browser`] request what a browser never exposes to a
/// page: `Set-Cookie` and `Set-Cookie2`. The guest sees what a page's `fetch` would hand it.
pub fn hide_browser_response_headers(headers: &mut HeaderMap) {
    for name in FORBIDDEN_RESPONSE_HEADERS {
        headers.remove(*name);
    }
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// Copies the node's own headers — the routine's capability, which [`authorize_net`] names the
/// routine by — from `from` onto `to`, the hop a redirect produced, so that hop is authorized as
/// the same routine's. [`strip_node_headers`] takes them off again before the hop is sent: they
/// are the node's and never the destination's.
pub fn carry_node_headers(from: &HeaderMap, to: &mut HeaderMap) {
    if let Some(value) = from.get(NODULE_CAPABILITY_HEADER) {
        to.insert(NODULE_CAPABILITY_HEADER, value.clone());
    }
}

/// Removes from the headers of a request [`authorize_net`] allowed what is the node's and never
/// the destination's: the routine's capability. Nothing else of the node's reaches a guest, so
/// nothing else of it can be sent; the guest's own headers (an `authorization` for the
/// destination included) go as they are.
pub fn strip_node_headers(headers: &mut HeaderMap) {
    headers.remove(NODULE_CAPABILITY_HEADER);
}

/// The HTTP form of a dispatch failure, which is the inverse of
/// [`crate::wire::provider_result`]'s mapping of a handler's response onto dispatch's errors:
/// denied 403, unknown operation 404, not ready 503, invalid input 400 and an output off its Lexicon 500 as an XRPC
/// `{ error, message }`, a provider's own error as it came, a deadline 504. The failures of the
/// services behind dispatch are gateway errors.
fn dispatch_error_response(error: DispatchError) -> (StatusCode, XrpcBody) {
    let named = |status: StatusCode, name: &str| {
        json_response(
            status,
            json!({ "error": name, "message": error.to_string() }),
        )
    };
    match &error {
        DispatchError::Denied => named(StatusCode::FORBIDDEN, "Denied"),
        // Whole under `operationError`, so a guest's typed client decodes it as the method's
        // error (every method error wraps `ContextError`) and a routine can match it.
        DispatchError::Context(ContextError::MissingAuthority { .. }) => json_response(
            StatusCode::FORBIDDEN,
            serde_json::to_value(domain_error_envelope(&error))
                .expect("an XRPC error envelope serializes"),
        ),
        DispatchError::LocalOnly => named(StatusCode::FORBIDDEN, "LocalOnly"),
        DispatchError::BodyMismatch { .. } => json_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            json!({ "error": "InvalidRequest", "message": error.to_string() }),
        ),
        DispatchError::TooLarge { .. } => json_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({ "error": "InvalidRequest", "message": error.to_string() }),
        ),
        DispatchError::UnknownOperation => named(StatusCode::NOT_FOUND, "UnknownOperation"),
        DispatchError::NotReady { .. } => named(StatusCode::SERVICE_UNAVAILABLE, "NotReady"),
        DispatchError::InvalidInput(message) => json_response(
            StatusCode::BAD_REQUEST,
            json!({ "error": "InvalidRequest", "message": message }),
        ),
        DispatchError::InvalidOutput(_) => {
            named(StatusCode::INTERNAL_SERVER_ERROR, "InternalServerError")
        }
        DispatchError::Context(ContextError::DeadlineExceeded) => {
            named(StatusCode::GATEWAY_TIMEOUT, "DeadlineExceeded")
        }
        DispatchError::Provider { status, body } => json_response(
            StatusCode::from_u16(*status).expect("a provider answered a valid status"),
            body.clone(),
        ),
        DispatchError::AuthorityUnavailable(_) => {
            named(StatusCode::SERVICE_UNAVAILABLE, "AuthorityUnavailable")
        }
        DispatchError::Context(_) | DispatchError::Authority(_) => {
            named(StatusCode::BAD_GATEWAY, "BadGateway")
        }
    }
}

#[cfg(test)]
#[path = "egress_tests.rs"]
mod tests;
