//! The dispatch service: the node's XRPC reverse proxy (ADR 027 §3, §6; ADR 033 §4), hosted on
//! its own beside the services it fronts. It owns an operations namespace in the authority
//! service and knows nothing about nodules or any other provider: whoever owns providers (the
//! nodule reconciler, the node's built-in services through [`ServiceProvider`]) registers them in
//! the [`Router`] it is handed.
//!
//! One call: (1) the caller's [`Authorization`] (the request's `Authorization: Bearer` metadata) is verified and its scope must cover the NSID,
//! (2) the NSID resolves to a provider that is ready, (3) the provider is called under the
//! caller's deadline. Nothing is persisted and the routing lookup touches no database or disk.

mod router;
mod service;
mod xrpc;

pub use router::Caller;
pub use router::Contract;
pub use router::ContractError;
pub use router::LexiconSource;
pub use router::Operation;
pub use router::Provider;
pub use router::ProviderEntry;
pub use router::ProviderError;
pub use router::ProviderKind;
pub use router::ProviderState;
pub use router::Router;
pub use service::ServiceProvider;
pub use xrpc::Anonymous;
pub use xrpc::Edge;
pub use xrpc::xrpc_router;

use big_cabinet::authority::DomainAuthority;
use big_cabinet::capability::DomainCapabilities;
use big_cabinet::capability::Invocation;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::operation::OperationKind;
use big_dispatch_core::Body;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchMessage;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::HttpForm;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Invoke;
use big_dispatch_core::InvokeOutput;
use big_dispatch_core::MintDispatchCapability;
use big_dispatch_core::NotReadyReason;
use method_core::ByteBody;
use method_core::CollectError;
use method_core::ContextError;
use method_core::Encoding;
use method_lexicon::MethodContract;
use serde_json::Value;
use service_client_native_rs::Client;
use service_client_native_rs::Transport;
use service_utils_rs::CallOrigin;
use service_utils_rs::ClientError;
use service_utils_rs::Envelope;
use service_utils_rs::Handler;
use service_utils_rs::Host;
use service_utils_rs::RequestContext;
use service_utils_rs::ResponseEnvelope;
use service_utils_rs::StopToken;
use std::sync::Arc;
use std::time::Duration;

/// The prefix of every capability object this domain mints; the scope follows it as JSON.
const SCOPE_PREFIX: &str = "DispatchService/scope/v1/";

/// The most a JSON request body may be when dispatch gathers it from a raw HTTP body: JSON is a
/// whole value in memory, unlike a byte body, which is streamed and has no limit here.
pub const MAX_JSON_BODY_OCTETS: u64 = 16 * 1024 * 1024;

/// What the embedder hands the service: the authority it verifies and mints capabilities
/// through, the operations namespace it mints in.
pub struct DispatchConfig {
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
}

pub struct DispatchService {
    capabilities: DomainCapabilities,
    router: Arc<Router>,
}

type Res<T> = std::result::Result<T, DispatchError>;

fn authority_error(error: ClientError<AuthorityServiceError>) -> DispatchError {
    match error {
        ClientError::Method(AuthorityServiceError::Context(error)) => error.into(),
        ClientError::Method(
            AuthorityServiceError::InvalidCapability
            | AuthorityServiceError::Unauthorized
            | AuthorityServiceError::UnrecognizedActor,
        ) => DispatchError::Denied,
        ClientError::Method(error) => DispatchError::Authority(error),
        ClientError::Transport { message, .. } => DispatchError::AuthorityUnavailable(message),
    }
}

impl DispatchService {
    /// Verifies `authorization` through the authority service, the same path the nodule service
    /// uses, which also refuses a scoped handle presented by an actor it is not
    /// bound to. Cost per call: one `ResolveAuthority` for the presented handle, plus one
    /// `ResolveActor` for the actor it signs as. Each one that names an actor currently reads the
    /// actor's registry row on the authority's reader pool.
    async fn caller(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Res<Invocation<DispatchScope>> {
        let caller = self
            .capabilities
            .source::<DispatchScope>(context, authorization)
            .await
            .map_err(authority_error)?;
        if !caller.rights.contains(Rights::USE) {
            return Err(DispatchError::Denied);
        }
        Ok(caller)
    }

    /// What the caller may invoke: everything for the operator's root capability, the scope of a handle
    /// this domain minted, nothing for any other identity (this domain keeps no grant table).
    fn scope_of<'a>(
        &self,
        caller: &'a Invocation<DispatchScope>,
    ) -> Res<Option<&'a DispatchScope>> {
        match &caller.authority {
            DomainAuthority::Operator => Ok(None),
            DomainAuthority::Identity(_) => Err(DispatchError::Denied),
            DomainAuthority::Scoped(scope) => Ok(Some(scope)),
        }
    }

    async fn invoke(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        params: Invoke,
    ) -> Res<InvokeOutput> {
        // The caller's request budget. Like gRPC, which answers `DEADLINE_EXCEEDED` for a call whose deadline has already passed
        // without running the handler, an elapsed budget fails here, before admission, lookup
        // and readiness: no admission work is spent on it and the answer reveals nothing about
        // which operations exist.
        let budget = context.remaining_budget();
        if budget == Some(Duration::ZERO) {
            return Err(ContextError::DeadlineExceeded.into());
        }
        let verified = self.caller(context, authorization).await?;
        // The holder check ran in `source`: a scoped handle presented under another actor's
        // signer is already refused, which is what lets the Wasm egress hand a guest nothing but
        // the handle id (the signer is always the nodule's own actor there).
        let presenter = verified.signer.actor_id;
        let scope = self.scope_of(&verified)?;
        let Invoke {
            operation,
            parameters,
            body,
            context: invocation,
        } = params;
        // Denied is settled before the lookup so an unauthorized caller cannot probe which
        // operations exist.
        if let Some(scope) = scope
            && !scope.permits(&operation)
        {
            return Err(DispatchError::Denied);
        }
        let caller = Caller {
            authorization,
            actor: presenter,
            scope: scope.cloned(),
        };
        let entry = self.router.resolve(&operation)?;
        // Privilege is a property of the method's declaration, which only the resolved entry
        // knows, so it is checked here: a scope that names the method still needs
        // `privileged` to reach one that is.
        if let Some(scope) = scope
            && !scope.admits(&operation, entry.privileged)
        {
            return Err(DispatchError::Denied);
        }
        // Local-only is an exposure rule, not authority (ADR 042 §3): it follows admission, so a
        // caller dispatch would deny learns nothing, and it is read from the origin the edge
        // transport set, never from anything the caller sent.
        if entry.local_only && !invocation.origin.is_local() {
            return Err(DispatchError::LocalOnly);
        }
        let kind = match &entry.state {
            ProviderState::Ready(kind) => kind,
            ProviderState::NotReady(readiness) => {
                return Err(DispatchError::NotReady {
                    reason: NotReadyReason::Provider(*readiness),
                });
            }
        };
        let contract = entry.contract.as_deref().map(Contract::compiled);
        // Reading a raw HTTP body into JSON is part of the call, so it runs under the budget too.
        let admitted = admit_input(&invocation, parameters, body, &entry, contract);
        let (input, bytes) = match budget {
            Some(budget) => tokio::time::timeout(budget, admitted)
                .await
                .map_err(|_| DispatchError::from(ContextError::DeadlineExceeded))??,
            None => admitted.await?,
        };
        let call = kind
            .provider()
            .call(&caller, &operation, context, &invocation, input, bytes);
        let result = match budget {
            Some(budget) => tokio::time::timeout(budget, call)
                .await
                .map_err(|_| DispatchError::from(ContextError::DeadlineExceeded))?,
            None => call.await,
        };
        match result {
            Ok(Body::Json(output)) if entry.output == Encoding::Json => {
                // atproto's xrpc-server validates every response against the method's Lexicon
                // (unless `validateResponse` is turned off) and fails the call with
                // `InternalServerError` (500) when the handler's output departs from it: the
                // handler is the one in the wrong, not the caller. Here that is a provider bug,
                // so it is logged at error as well as answered.
                if let Some(contract) = contract
                    && let Err(violations) = contract.check_output(&output)
                {
                    let violations = violations.join("; ");
                    tracing::error!(
                        operation = %operation,
                        provider = %entry.provider_id,
                        %violations,
                        "a provider answered off its method's Lexicon"
                    );
                    return Err(DispatchError::InvalidOutput(format!(
                        "{operation} answered off its Lexicon: {violations}",
                    )));
                }
                Ok(InvokeOutput {
                    body: Body::Json(output),
                })
            }
            // A byte output has no Lexicon schema to check; its declared encoding is the contract.
            Ok(body @ Body::Bytes(_)) if entry.output.is_bytes() => Ok(InvokeOutput { body }),
            Ok(body) => {
                tracing::error!(
                    %operation,
                    provider = %entry.provider_id,
                    answered = body.case(),
                    declared = ?entry.output,
                    "a provider answered a body its method's output encoding does not declare"
                );
                Err(DispatchError::InvalidOutput(format!(
                    "{operation} answered a {} body, its method declares {:?}",
                    body.case(),
                    entry.output
                )))
            }
            Err(ProviderError::InvalidInput(reason)) => Err(DispatchError::InvalidInput(reason)),
            Err(ProviderError::Failed { status, body }) => {
                Err(DispatchError::Provider { status, body })
            }
        }
    }

    async fn mint(
        &self,
        context: &RequestContext,
        metadata: &service_utils_rs::HttpMetadata,
        params: MintDispatchCapability,
    ) -> Res<Capability> {
        // The mint's parent is the body `capability` when the request names one, so a nodule,
        // whose credential dispatch forwards as its own dispatch handle, mints from a handle it
        // holds for the purpose.
        let caller = self
            .capabilities
            .minter::<DispatchScope>(context, metadata, params.capability)
            .await
            .map_err(authority_error)?;
        if !caller.rights.contains(Rights::USE) {
            return Err(DispatchError::Denied);
        }
        if let Some(scope) = self.scope_of(&caller)?
            && !scope.covers(&params.scope)
        {
            return Err(DispatchError::Denied);
        }
        self.capabilities
            .mint(
                context,
                &caller,
                params.subject,
                params.scope,
                params.rights,
                Vec::new(),
            )
            .await
            .map_err(authority_error)
    }
}

/// The input a provider is called with: the JSON its typed request is built from, and the byte
/// body when the method's input encoding is bytes.
///
/// An HTTP call is first held to the method's kind, as atproto holds it
/// (`@atproto/xrpc-server` answers `InvalidRequest`, "Incorrect HTTP method (POST) expected GET",
/// for the wrong verb): a GET names a query and builds its input from the query string through
/// the Lexicon's `parameters` (undeclared names ignored, defaults applied), a POST names a
/// procedure. The edge cannot know what the procedure's body is, so a POST arrives with the raw
/// request body: for a JSON method it is read here, whole and bounded, as JSON (and must say
/// `application/json`); for a byte method it is the stream the provider reads, and the query
/// string carries the parameters. A call that did not come over HTTP already has the right case
/// and is refused when it does not.
///
/// Then the input must conform to the Lexicon's `input` (a query's, or a byte procedure's,
/// `parameters`): atproto's `InvalidRequest`, 400. A method with no Lexicon here (a foreign
/// contract no Lexicon states, a query like `getNodeInfo` that has none) is passed through as
/// given, with a GET's input empty.
async fn admit_input(
    invocation: &InvocationContext,
    parameters: Value,
    body: Body,
    entry: &ProviderEntry,
    contract: Option<&MethodContract>,
) -> Res<(Value, Option<Body>)> {
    let refuse = |message: String| Err(DispatchError::InvalidInput(message));
    let is_query = entry.operation_kind == Some(OperationKind::Query);
    let coerce = |query: &str| -> Res<Value> {
        let query: Vec<(String, String)> = serde_urlencoded::from_str(query).map_err(|error| {
            DispatchError::InvalidInput(format!("invalid query string: {error}"))
        })?;
        match contract {
            None => Ok(Value::Object(Default::default())),
            Some(contract) => {
                let query: Vec<(&str, &str)> = query
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                Ok(Value::Object(contract.coerce_query(&query).map_err(
                    |errors| {
                        DispatchError::InvalidInput(
                            errors
                                .iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join("; "),
                        )
                    },
                )?))
            }
        }
    };
    match &invocation.http {
        Some(HttpForm::Get { .. }) if !is_query => {
            return refuse("Incorrect HTTP method (GET) expected POST".to_owned());
        }
        Some(HttpForm::Post { .. }) if is_query => {
            return refuse("Incorrect HTTP method (POST) expected GET".to_owned());
        }
        _ => {}
    }
    let mismatch = |expected: &str, body: &Body| DispatchError::BodyMismatch {
        expected: expected.to_owned(),
        found: body.case().to_owned(),
    };
    let (input, body) = match (entry.input, &invocation.http, body) {
        (Encoding::Json, Some(HttpForm::Get { query }), _) => (coerce(query)?, None),
        (Encoding::Json, _, _) if !parameters.is_null() => {
            return refuse("a method with a JSON body takes no separate parameters".to_owned());
        }
        (Encoding::Json, Some(HttpForm::Post { .. }), Body::Bytes(raw)) => {
            (decode_json(raw).await?, None)
        }
        (Encoding::Json, _, Body::Json(input)) => (input, None),
        (Encoding::Json, _, body @ Body::Bytes(_)) => return Err(mismatch("JSON", &body)),
        #[cfg(unix)]
        (Encoding::Json, _, body @ Body::Descriptors(_)) => return Err(mismatch("JSON", &body)),
        (Encoding::Bytes { mime }, http, Body::Bytes(raw)) => {
            // A Lexicon-declared media type (a nodule's) is owned by the operation; a built-in
            // states its own as a static in the `Encoding`.
            let declared = entry.input_mime.as_deref().or(mime);
            if let (Some(declared), Some(sent)) = (declared, raw.mime.as_deref())
                && !method_core::content_type_essence(sent).eq_ignore_ascii_case(declared)
            {
                return Err(DispatchError::BodyMismatch {
                    expected: declared.to_owned(),
                    found: sent.to_owned(),
                });
            }
            let input = match http {
                Some(HttpForm::Post { query }) => coerce(query)?,
                _ if parameters.is_null() => Value::Object(Default::default()),
                _ => parameters,
            };
            (input, Some(Body::Bytes(raw)))
        }
        #[cfg(unix)]
        (Encoding::Descriptors, _, Body::Descriptors(descriptors)) => {
            let input = match &invocation.http {
                Some(HttpForm::Post { query }) => coerce(query)?,
                _ if parameters.is_null() => Value::Object(Default::default()),
                _ => parameters,
            };
            (input, Some(Body::Descriptors(descriptors)))
        }
        (Encoding::Descriptors, _, body) => return Err(mismatch("descriptors", &body)),
        (Encoding::Bytes { .. }, _, body @ Body::Json(_)) => return Err(mismatch("bytes", &body)),
        #[cfg(unix)]
        (Encoding::Bytes { .. }, _, body @ Body::Descriptors(_)) => {
            return Err(mismatch("bytes", &body));
        }
    };
    if let Some(contract) = contract
        && let Err(violations) = contract.check_request(&input)
    {
        return refuse(format!(
            "the input does not match the method's Lexicon: {}",
            violations.join("; ")
        ));
    }
    Ok((input, body))
}

/// A raw HTTP request body read as the JSON input of a procedure.
async fn decode_json(raw: ByteBody) -> Res<Value> {
    let Some(mime) = raw.mime.as_deref() else {
        return Err(DispatchError::BodyMismatch {
            expected: "application/json".to_owned(),
            found: "no Content-Type".to_owned(),
        });
    };
    if !method_core::is_json_content_type(mime) {
        return Err(DispatchError::BodyMismatch {
            expected: "application/json".to_owned(),
            found: mime.to_owned(),
        });
    }
    let bytes = raw
        .collect(MAX_JSON_BODY_OCTETS)
        .await
        .map_err(|error| match error {
            CollectError::TooLarge { limit } => DispatchError::TooLarge {
                limit_octets: limit,
            },
            CollectError::Io(error) => {
                DispatchError::InvalidInput(format!("the request body failed: {error}"))
            }
        })?;
    if bytes.is_empty() {
        return Err(DispatchError::InvalidInput(
            "procedure requires a JSON body".to_owned(),
        ));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| DispatchError::InvalidInput(format!("invalid JSON body: {error}")))
}

macro_rules! handlers {
    ($($request:ident => $method:ident : $output:ty;)*) => {$(
        impl Handler<$request> for DispatchService {
            async fn call(
                &self,
                request: Envelope<$request>,
            ) -> Res<ResponseEnvelope<$output>> {
                let authorization = Authorization::from_metadata(&request.metadata)?;
                Ok(self
                    .$method(&request.context, authorization, request.params)
                    .await?
                    .into())
            }
        }
    )*};
}
handlers! {
    Invoke => invoke: InvokeOutput;
}

impl Handler<MintDispatchCapability> for DispatchService {
    async fn call(
        &self,
        request: Envelope<MintDispatchCapability>,
    ) -> Res<ResponseEnvelope<Capability>> {
        Ok(self
            .mint(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}

service_utils_rs::bind_service_protocol! {
    pub struct DispatchBinding for DispatchProtocol => DispatchMessage {
        unary {
            Invoke(Invoke),
            MintDispatchCapability(MintDispatchCapability)
        }
        stream {}
    }
}

pub type DispatchHandler = Arc<DispatchService>;

/// A booted dispatch service: the host that fronts it, the client its callers use, and the
/// router providers register in.
pub struct Dispatch {
    pub host: Arc<Host<DispatchHandler>>,
    pub client: Client<DispatchProtocol>,
    pub router: Arc<Router>,
}

/// Host the dispatch service over an empty routing table. The returned token retires the
/// service's namespace after its host has drained.
pub fn boot(config: DispatchConfig) -> (Dispatch, StopToken) {
    let capabilities = DomainCapabilities::new(config.authority, config.namespace, SCOPE_PREFIX);
    let domain_stop = capabilities.stop_token();
    let router = Arc::new(Router::default());
    let service = Arc::new(DispatchService {
        capabilities,
        router: Arc::clone(&router),
    });
    let (host, host_stop) = Host::new(service);
    let client = Client::new(Transport::direct(
        DispatchBinding::new(Arc::clone(&host)),
        CallOrigin::LocalNode,
    ));
    (
        Dispatch {
            host,
            client,
            router,
        },
        host_stop.then(domain_stop),
    )
}

#[cfg(test)]
mod e2e;
