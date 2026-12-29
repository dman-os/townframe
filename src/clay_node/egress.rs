//! Answers a Clay micro's `dispatch.local` requests through the node's dispatch, as the micro's
//! own actor (Clay on the node §3).
//!
//! A micro calls node methods with `wasi:http/client`, the nodule transport byte for byte. Its
//! engine admits only the `dispatch.local` authority and hands every such request to a
//! [`DispatchEgress`], which this crate implements over [`big_nodule_exec::egress`] (in-process)
//! or a guest-origin [`RemoteXrpc`] transport (browser MessagePort): the capability must be live,
//! permit the NSID and be bound to the signer's actor, and the call is
//! [`big_dispatch_core::Origin::Remote`].
//!
//! The identity and domain handles are the composition's, never the guest's. Every `Drawers` and
//! `Docs` request strips any guest `authorization` header, rejects any guest-supplied `capability`
//! query parameter or JSON field with HTTP `400`, and injects the micro's live `handles.drawers`
//! or `handles.docs` capability before forwarding.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::OpenedActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DrawerHandle;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::DrawersProtocol;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::protocol::RequestCartridgeGrant;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::MintDispatchCapability;
use big_nodule_exec::authority::AuthorityHost;
use big_nodule_exec::authority::MissingAuthorityLookup;
use big_nodule_exec::egress;
use big_nodule_exec::egress::WorkloadCaller;
use bytes::Bytes;
use clay_guest_session::egress::DispatchEgress;
use clay_guest_session::egress::EgressBody;
use futures::StreamExt;
use futures::future::BoxFuture;
use http::StatusCode;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::Limited;
use method_core::ByteBody;
use method_core::ContextError;
use method_core::HttpInput;
use method_core::Method as _;
use micros_nodule::MicroHandles;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_core_rs::xrpc::XrpcErrorEnvelope;
use service_core_rs::xrpc::bearer_header_value;
use service_core_rs::xrpc::domain_error_envelope;
use service_core_rs::xrpc::request_context;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;

#[derive(Clone)]
pub(crate) enum GuestTransport {
    InProcess(Client<DispatchProtocol>),
    Remote(Arc<dyn RemoteXrpc>),
}

/// Static and grant-derived authority metadata for one mounted cartridge micro, allowing
/// [`MicroEgress`] to distinguish declared-but-ungranted (`MissingAuthority`) from impossible
/// (`Denied`) when a domain handle is absent or a remote guest port returns an untyped 403.
#[derive(Clone, Default)]
pub(crate) struct MicroAuthority {
    pub(crate) cartridge_id: Option<CartridgeId>,
    pub(crate) host: Option<Arc<dyn AuthorityHost>>,
    pub(crate) lookup: Option<MissingAuthorityLookup>,
    pub(crate) covered_operations: BTreeSet<String>,
    pub(crate) drawers_permbind: Option<String>,
    pub(crate) docs_permbind: Option<String>,
    pub(crate) refresh_requests: Option<Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
}

impl MicroAuthority {
    async fn refresh(&self) {
        if let Some(refresh) = &self.refresh_requests {
            (refresh)().await;
        }
    }

    fn missing_response(&self, permbind: &str) -> Option<http::Response<EgressBody>> {
        let cartridge = self.cartridge_id.as_ref()?;
        let request = self
            .host
            .as_ref()
            .and_then(|host| host.pending_request(cartridge, permbind));
        let error = DispatchError::Context(ContextError::MissingAuthority {
            cartridge: cartridge.to_string(),
            permbind: permbind.to_owned(),
            request,
        });
        Some(*envelope_response(
            StatusCode::FORBIDDEN,
            &domain_error_envelope(&error),
        ))
    }
}

/// One mint's credentials. Read atomically per request so a call never mixes handles from
/// different mints and never exposes capability bytes to the guest.
#[derive(Clone)]
struct Binding {
    signer: CapId,
    dispatch: CapId,
    drawers: Option<CapId>,
    docs: Option<CapId>,
    authority: MicroAuthority,
}

/// One micro's `dispatch.local` egress. Its clones share a binding, read once per call,
/// so a running incarnation follows the node's re-mints without a guest-held capability.
#[derive(Clone)]
pub struct MicroEgress {
    transport: GuestTransport,
    binding: Arc<Mutex<Option<Binding>>>,
}

impl MicroEgress {
    /// A mount has no authority until the host binds the node's published handles to it.
    pub(crate) fn detached(transport: GuestTransport) -> Self {
        Self {
            transport,
            binding: Arc::default(),
        }
    }

    pub(crate) fn bind(&self, micro: Option<&MicroHandles>, authority: MicroAuthority) {
        *self.binding.lock().expect("binding lock") = micro.map(|micro| Binding {
            signer: micro.actor,
            dispatch: micro.handles.dispatch,
            drawers: micro.handles.drawers,
            docs: micro.handles.docs,
            authority,
        });
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn set_doc_capability(&self, docs: Option<CapId>) {
        if let Some(bound) = self.binding.lock().expect("binding lock").as_mut() {
            bound.docs = docs;
        }
    }

    /// Gives `actor` (the micro's actor, opened by the host) a capability for exactly `scope`,
    /// minted by `minter` and bound to the actor, so dispatch refuses it under any other. A scope
    /// that permits nothing mints nothing: the micro then can call nothing, and an empty scope is
    /// not a way to say "everything".
    ///
    /// INTERIM, for a micro that is in no cartridge (`MicroInstall`): a cartridge's micro is
    /// minted by the node and bound to the egress as one set of handles.
    pub async fn install(
        dispatch: Client<DispatchProtocol>,
        minter: Authorization,
        actor: &OpenedActor,
        scope: DispatchScope,
    ) -> Result<Self, ClientError<DispatchError>> {
        if scope.operations.is_empty() && scope.authorities.is_empty() {
            return Ok(Self::detached(GuestTransport::InProcess(dispatch)));
        }
        let minted = dispatch
            .call_with(
                RequestContext::root(),
                minter.metadata(),
                MintDispatchCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: Some(actor.actor.actor_id),
                },
            )
            .await?;
        Ok(Self {
            transport: GuestTransport::InProcess(dispatch),
            binding: Arc::new(Mutex::new(Some(Binding {
                signer: actor.capability,
                dispatch: minted.capability_id,
                drawers: None,
                docs: None,
                authority: MicroAuthority::default(),
            }))),
        })
    }

    /// The dispatch capability presented by the host, if one is bound.
    pub fn capability(&self) -> Option<CapId> {
        self.binding
            .lock()
            .expect("binding lock")
            .as_ref()
            .map(|bound| bound.dispatch)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Domain {
    Drawers,
    Docs,
}

#[derive(Clone, Copy)]
enum DomainTarget {
    Inject(Domain, HttpInput),
    MintOnly,
}

fn classify_domain(nsid: &str) -> Option<DomainTarget> {
    if nsid == MintHostCapability::XRPC.nsid || nsid == MintDocCapability::XRPC.nsid {
        return Some(DomainTarget::MintOnly);
    }
    if let Some(method) = DrawersProtocol::METHODS
        .unary
        .iter()
        .find(|method| method.nsid == nsid)
    {
        return Some(DomainTarget::Inject(Domain::Drawers, method.input));
    }
    if let Some(method) = DocsProtocol::METHODS
        .unary
        .iter()
        .find(|method| method.nsid == nsid)
    {
        return Some(DomainTarget::Inject(Domain::Docs, method.input));
    }
    None
}

/// Decodes one `application/x-www-form-urlencoded` key or value component (`'+' -> ' '` and
/// `%HH -> byte`), matching `serde_urlencoded` / WHATWG `form_urlencoded` so no percent-encoded
/// `capability` key can slip past the check.
fn decode_form_component(raw: &str) -> Result<String, ()> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let hi = (bytes[index + 1] as char).to_digit(16);
                let lo = (bytes[index + 2] as char).to_digit(16);
                if let (Some(hi), Some(lo)) = (hi, lo) {
                    out.push(((hi << 4) | lo) as u8);
                    index += 3;
                } else {
                    out.push(b'%');
                    index += 1;
                }
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

/// A guest request refused before dispatch sees it. Boxed because an `http::Response` is large
/// enough that the request-preparing functions below would otherwise return 128 bytes per
/// refusal.
type Refused = Box<http::Response<EgressBody>>;

fn validate_guest_query(operation: &str, raw_query: &str) -> Result<(), Refused> {
    if operation == ListDrawers::XRPC.nsid && !raw_query.is_empty() {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "listDrawers takes no guest parameters",
        ));
    }
    for segment in raw_query.split('&').filter(|segment| !segment.is_empty()) {
        let (raw_key, raw_value) = segment.split_once('=').unwrap_or((segment, ""));
        let (Ok(key), Ok(_value)) = (
            decode_form_component(raw_key),
            decode_form_component(raw_value),
        ) else {
            return Err(json_error(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "malformed query string",
            ));
        };
        if key == "capability" {
            return Err(json_error(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "guest requests must not carry capability",
            ));
        }
    }
    Ok(())
}

fn percent_encode_query_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn json_error(status: StatusCode, error: &str, message: &str) -> Refused {
    Box::new(egress::http_response(
        status,
        XrpcBody::json(
            serde_json::to_vec(&json!({ "error": error, "message": message }))
                .expect("an error envelope serializes"),
        ),
    ))
}

fn envelope_response(status: StatusCode, envelope: &XrpcErrorEnvelope) -> Refused {
    Box::new(egress::http_response(
        status,
        XrpcBody::json(serde_json::to_vec(envelope).expect("a domain error envelope serializes")),
    ))
}

fn domain_denied(domain: Domain) -> Refused {
    match domain {
        Domain::Drawers => envelope_response(
            StatusCode::FORBIDDEN,
            &domain_error_envelope(&DrawersError::Denied),
        ),
        Domain::Docs => envelope_response(
            StatusCode::FORBIDDEN,
            &domain_error_envelope(&DocsError::Denied),
        ),
    }
}

async fn missing_domain_handle(
    bound: Option<&Binding>,
    domain: Domain,
    operation: &str,
) -> Refused {
    let Some(bound) = bound else {
        return domain_denied(domain);
    };
    if !bound.authority.covered_operations.contains(operation) {
        return domain_denied(domain);
    }
    let domain_permbind = match domain {
        Domain::Drawers => bound.authority.drawers_permbind.as_deref(),
        Domain::Docs => bound.authority.docs_permbind.as_deref(),
    };
    let Some(domain_permbind) = domain_permbind else {
        return domain_denied(domain);
    };
    bound.authority.refresh().await;
    if let Some(lookup) = &bound.authority.lookup {
        let refined = lookup.refine(bound.dispatch, operation, DispatchError::Denied);
        if matches!(
            refined,
            DispatchError::Context(ContextError::MissingAuthority { .. })
        ) {
            return envelope_response(StatusCode::FORBIDDEN, &domain_error_envelope(&refined));
        }
    }
    bound
        .authority
        .missing_response(domain_permbind)
        .map(Box::new)
        .unwrap_or_else(|| domain_denied(domain))
}

async fn prepare_query_request(
    mut request: http::Request<EgressBody>,
    operation: &str,
    domain: Domain,
    bound: Option<&Binding>,
) -> Result<http::Request<EgressBody>, Refused> {
    if request.method() != http::Method::GET && request.method() != http::Method::POST {
        return Err(json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "InvalidRequest",
            "dispatch.local serves GET and POST /xrpc/<nsid> only",
        ));
    }
    if request.method() != http::Method::GET {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Incorrect HTTP method (POST) expected GET",
        ));
    }
    let raw_query = request.uri().query().unwrap_or("");
    validate_guest_query(operation, raw_query)?;
    let cap = bound.and_then(|bound| match domain {
        Domain::Drawers => bound.drawers,
        Domain::Docs => bound.docs,
    });
    let Some(cap) = cap else {
        return Err(missing_domain_handle(bound, domain, operation).await);
    };
    let encoded_cap = percent_encode_query_value(&Authorization::id_text(cap));
    let trimmed = raw_query.trim_matches('&');
    let new_uri = if trimmed.is_empty() {
        format!("/xrpc/{operation}?capability={encoded_cap}")
    } else {
        format!("/xrpc/{operation}?{trimmed}&capability={encoded_cap}")
    };
    *request.uri_mut() = new_uri.parse().expect("injected query URI parses");
    Ok(request)
}

async fn prepare_json_body_request(
    request: http::Request<EgressBody>,
    operation: &str,
    domain: Domain,
    bound: Option<&Binding>,
) -> Result<http::Request<EgressBody>, Refused> {
    if request.method() != http::Method::GET && request.method() != http::Method::POST {
        return Err(json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "InvalidRequest",
            "dispatch.local serves GET and POST /xrpc/<nsid> only",
        ));
    }
    if request.method() != http::Method::POST {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "Incorrect HTTP method (GET) expected POST",
        ));
    }
    validate_guest_query(operation, request.uri().query().unwrap_or(""))?;
    let (mut parts, body) = request.into_parts();
    let content_type = match parts.headers.get(http::header::CONTENT_TYPE) {
        Some(value) => match value.to_str() {
            Ok(text) if method_core::is_json_content_type(text) => Some(text),
            _ => {
                return Err(json_error(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    "InvalidRequest",
                    "procedure input requires application/json Content-Type",
                ));
            }
        },
        None => None,
    };
    let Ok(collected) = Limited::new(body, egress::MAX_MESSAGE_OCTETS)
        .collect()
        .await
    else {
        return Err(json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "InvalidRequest",
            "the request body failed or is too large",
        ));
    };
    let bytes = collected.to_bytes();
    if !bytes.is_empty() && content_type.is_none() {
        return Err(json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "InvalidRequest",
            "procedure input requires application/json Content-Type",
        ));
    }
    let parsed = if bytes.is_empty() {
        Ok(Value::Object(Default::default()))
    } else {
        serde_json::from_slice::<Value>(&bytes)
    };
    let Ok(Value::Object(mut map)) = parsed else {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "procedure input must be a JSON object",
        ));
    };
    if map.contains_key("capability") {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "guest requests must not carry capability",
        ));
    }
    let cap = bound.and_then(|bound| match domain {
        Domain::Drawers => bound.drawers,
        Domain::Docs => bound.docs,
    });
    let Some(cap) = cap else {
        return Err(missing_domain_handle(bound, domain, operation).await);
    };
    map.insert(
        "capability".to_owned(),
        Value::String(Authorization::id_text(cap)),
    );
    let encoded = serde_json::to_vec(&Value::Object(map)).expect("JSON object serializes");
    parts.headers.remove(http::header::CONTENT_LENGTH);
    parts.headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    let body: EgressBody = Full::new(Bytes::from(encoded))
        .map_err(|never| match never {})
        .boxed_unsync();
    Ok(http::Request::from_parts(parts, body))
}

/// Validates a `Drawers` or `Docs` request so no guest can smuggle a `capability`, and injects
/// the micro's live domain handle before dispatch sees the request.
async fn prepare_domain_request(
    request: http::Request<EgressBody>,
    operation: &str,
    target: DomainTarget,
    bound: Option<&Binding>,
) -> Result<http::Request<EgressBody>, Refused> {
    match target {
        DomainTarget::MintOnly => Err(json_error(
            StatusCode::FORBIDDEN,
            "Denied",
            "guests cannot mint domain capabilities",
        )),
        DomainTarget::Inject(domain, HttpInput::Query) => {
            prepare_query_request(request, operation, domain, bound).await
        }
        DomainTarget::Inject(domain, HttpInput::JsonBody) => {
            prepare_json_body_request(request, operation, domain, bound).await
        }
    }
}

async fn send_remote(
    remote: &dyn RemoteXrpc,
    bound: Option<&Binding>,
    operation: Option<&str>,
    request: http::Request<EgressBody>,
) -> (StatusCode, XrpcBody) {
    let Some(bound) = bound else {
        return (
            StatusCode::UNAUTHORIZED,
            XrpcBody::json(
                br#"{"error":"AuthRequired","message":"an `authorization: Bearer <capability id>` header is required"}"#
                    .as_slice(),
            ),
        );
    };
    let (mut parts, body) = request.into_parts();
    let parsed_context = request_context(&parts.headers)
        .map(|(cx, _)| cx.next_hop())
        .unwrap_or_else(|_| RequestContext::root());
    let auth = Authorization {
        authority: bound.dispatch,
        signer: bound.signer,
    }
    .header_value();
    parts.headers.insert(
        http::header::AUTHORIZATION,
        http::HeaderValue::from_str(&auth).expect("a compound bearer token is a valid header"),
    );
    let content_type = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    let is_json = parts.method == http::Method::GET
        || content_type.is_some_and(method_core::is_json_content_type);
    let body = if is_json {
        let Ok(collected) = Limited::new(body, egress::MAX_MESSAGE_OCTETS)
            .collect()
            .await
        else {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                XrpcBody::json(
                    br#"{"error":"InvalidRequest","message":"the request body failed or is too large"}"#
                        .as_slice(),
                ),
            );
        };
        XrpcBody::Json(collected.to_bytes().to_vec())
    } else {
        let mut stream = ByteBody::new(
            body.into_data_stream()
                .map(|chunk| chunk.map_err(|error| std::io::Error::other(error.to_string()))),
        );
        if let Some(mime) = content_type {
            stream = stream.with_mime(mime.to_owned());
        }
        if let Some(length) = parts
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
        {
            stream = stream.with_length(length);
        }
        XrpcBody::Bytes(stream)
    };
    let path = parts
        .uri
        .path_and_query()
        .map_or(parts.uri.path(), |pq| pq.as_str())
        .trim_start_matches('/')
        .to_owned();
    let xrpc = XrpcRequest {
        method: parts.method,
        path,
        headers: parts.headers,
        body,
    };
    match remote.send(xrpc).await {
        Ok(response) => {
            if response.status == StatusCode::OK
                && operation == Some(CreateDrawer::XRPC.nsid)
                && let XrpcBody::Json(bytes) = &response.body
                && let Some(lookup) = &bound.authority.lookup
            {
                let created: DrawerHandle = serde_json::from_slice(bytes)
                    .expect("dispatch validated createDrawer's output against its Lexicon");
                match lookup
                    .drawer_created(&parsed_context, DocId::new(created.drawer.node().0))
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            XrpcBody::json(
                                br#"{"error":"WorkloadStopped","message":"the composition is shutting down"}"#
                                    .as_slice(),
                            ),
                        );
                    }
                    Err(error) => {
                        return (
                            StatusCode::BAD_GATEWAY,
                            XrpcBody::json(
                                serde_json::to_vec(&json!({
                                    "error": "BadGateway",
                                    "message": format!("the created drawer could not be granted: {error}"),
                                }))
                                .expect("error JSON serializes"),
                            ),
                        );
                    }
                }
            }
            (response.status, response.body)
        }
        Err(error) => (
            StatusCode::BAD_GATEWAY,
            XrpcBody::json(
                serde_json::to_vec(&json!({
                    "error": "BadGateway",
                    "message": error.message,
                }))
                .expect("error JSON serializes"),
            ),
        ),
    }
}

impl DispatchEgress for MicroEgress {
    fn send(
        &self,
        mut request: http::Request<EgressBody>,
    ) -> BoxFuture<'static, http::Response<EgressBody>> {
        let transport = self.transport.clone();
        let binding = self.binding.lock().expect("binding lock").clone();
        Box::pin(async move {
            // The engine already drops a guest's credential; the composition owns the header
            // regardless, so no engine or direct caller can leak one through.
            request.headers_mut().remove(http::header::AUTHORIZATION);

            let operation = request
                .uri()
                .path()
                .strip_prefix("/xrpc/")
                .map(str::to_owned);
            let domain_target = operation.as_deref().and_then(classify_domain);
            if let (Some(op), Some(target)) = (operation.as_deref(), domain_target) {
                request = match prepare_domain_request(request, op, target, binding.as_ref()).await
                {
                    Ok(prepared) => prepared,
                    Err(refusal) => return *refusal,
                };
            }

            let (status, body) = match &transport {
                GuestTransport::InProcess(dispatch) => {
                    let caller = binding.as_ref().map(|bound| {
                        request.headers_mut().insert(
                            http::header::AUTHORIZATION,
                            http::HeaderValue::from_str(&bearer_header_value(
                                &Authorization::id_text(bound.dispatch),
                            ))
                            .expect("a bearer capability id is a valid header value"),
                        );
                        WorkloadCaller {
                            signer: bound.signer,
                            missing_authority: bound.authority.lookup.clone(),
                        }
                    });
                    egress::call_http(dispatch, caller.as_ref(), request).await
                }
                GuestTransport::Remote(remote) => {
                    send_remote(
                        remote.as_ref(),
                        binding.as_ref(),
                        operation.as_deref(),
                        request,
                    )
                    .await
                }
            };

            if status == StatusCode::OK
                && operation.as_deref() == Some(RequestCartridgeGrant::XRPC.nsid)
                && let Some(bound) = binding.as_ref()
            {
                bound.authority.refresh().await;
            }

            // Refine dispatch/router 403 refusals (`Denied`, `Forbidden`, or an in-process
            // `MissingAuthority` that needs the latest pending grant request id) into either
            // `MissingAuthority` or the domain's typed `Denied` error.
            if status == StatusCode::FORBIDDEN
                && let Some(op) = operation.as_deref()
                && let XrpcBody::Json(bytes) = &body
                && let Ok(envelope) = serde_json::from_slice::<XrpcErrorEnvelope>(bytes)
            {
                let untyped_denial = matches!(envelope.error(), "Denied" | "Forbidden")
                    && envelope.details().is_empty();
                if untyped_denial || envelope.error() == "MissingAuthority" {
                    if let Some(bound) = binding.as_ref()
                        && let Some(lookup) = &bound.authority.lookup
                    {
                        bound.authority.refresh().await;
                        let refined = lookup.refine(bound.dispatch, op, DispatchError::Denied);
                        if matches!(
                            refined,
                            DispatchError::Context(ContextError::MissingAuthority { .. })
                        ) {
                            return *envelope_response(
                                StatusCode::FORBIDDEN,
                                &domain_error_envelope(&refined),
                            );
                        }
                    }
                    if untyped_denial && let Some(DomainTarget::Inject(domain, _)) = domain_target {
                        return *domain_denied(domain);
                    }
                }
            }

            egress::http_response(status, body)
        })
    }
}

#[cfg(test)]
mod tests {
    use big_cabinet_core::doc::GetDocAvailability;
    use big_cabinet_core::drawer::service::ListInvites;

    use super::*;

    #[test]
    fn query_validator_rejects_plain_and_percent_encoded_capability_keys() {
        assert!(validate_guest_query(ListDrawers::XRPC.nsid, "").is_ok());
        assert!(validate_guest_query(ListDrawers::XRPC.nsid, "foo=bar").is_err());

        for nsid in [GetDocAvailability::XRPC.nsid, ListInvites::XRPC.nsid] {
            assert!(validate_guest_query(nsid, "docId=abc").is_ok());
            for forbidden in [
                "capability=abc",
                "capability",
                "docId=abc&capability=def",
                "%63apability=abc",
                "%63%61%70%61%62%69%6C%69%74%79=abc",
                "docId=abc&&%63apability=",
                "%FF=bad-utf8",
            ] {
                let err = validate_guest_query(nsid, forbidden)
                    .expect_err(&format!("{nsid} should reject `{forbidden}`"));
                assert_eq!(err.status(), StatusCode::BAD_REQUEST);
            }
        }
    }

    #[test]
    fn domain_classifier_covers_every_drawers_and_docs_unary_operation() {
        assert_eq!(DrawersProtocol::METHODS.unary.len(), 22);
        assert_eq!(DocsProtocol::METHODS.unary.len(), 12);
        for method in DrawersProtocol::METHODS.unary {
            let classified = classify_domain(method.nsid).expect(method.nsid);
            if method.nsid == MintHostCapability::XRPC.nsid {
                assert!(matches!(classified, DomainTarget::MintOnly));
            } else {
                assert!(matches!(
                    classified,
                    DomainTarget::Inject(Domain::Drawers, _)
                ));
            }
        }
        for method in DocsProtocol::METHODS.unary {
            let classified = classify_domain(method.nsid).expect(method.nsid);
            if method.nsid == MintDocCapability::XRPC.nsid {
                assert!(matches!(classified, DomainTarget::MintOnly));
            } else {
                assert!(matches!(classified, DomainTarget::Inject(Domain::Docs, _)));
            }
        }
    }
}
