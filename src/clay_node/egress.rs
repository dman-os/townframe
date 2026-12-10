//! Answers a Clay micro's `dispatch.local` requests through the node's dispatch, as the micro's
//! own actor (Clay on the node §3).
//!
//! A micro calls node methods with `wasi:http/client`, the nodule transport byte for byte. Its
//! engine admits only the `dispatch.local` authority and hands every such request to a
//! [`DispatchEgress`], which this crate implements over [`big_nodule::egress`]: the same code that
//! answers a nodule's outgoing calls, so a micro and a nodule are authorized by one path (the
//! capability must be live, permit the NSID and be bound to the signer's actor, and the call is
//! [`big_dispatch_core::Origin::Remote`]).
//!
//! The identity is the composition's, never the guest's. A [`MicroEgress`] is built for one micro
//! from the actor and capability the host holds for it; whatever `authorization` the guest set is
//! replaced, so a guest neither holds capability bytes nor can present another's.

use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::OpenedActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::ListDrawers;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::MintDispatchCapability;
use big_nodule_exec::egress;
use big_nodule_exec::egress::WorkloadCaller;
use clay_guest_session::egress::DispatchEgress;
use clay_guest_session::egress::EgressBody;
use futures::future::BoxFuture;
use http::StatusCode;
use method_core::Method as _;
use micros_nodule::MicroHandles;
use service_client_core_rs::transport::Client;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::encode_request;
use service_core_rs::xrpc::XrpcErrorEnvelope;
use service_core_rs::xrpc::bearer_header_value;
use service_core_rs::xrpc::domain_error_envelope;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use std::sync::Arc;
use std::sync::Mutex;

/// One mint's credentials. The host prepares the scoped list target at bind time; it never
/// gives this URI to the guest, and a call cannot mix handles from different mints.
#[derive(Clone)]
struct Binding {
    signer: CapId,
    dispatch: CapId,
    list_drawers: Option<http::Uri>,
}

impl From<&MicroHandles> for Binding {
    fn from(micro: &MicroHandles) -> Self {
        Self {
            signer: micro.actor,
            dispatch: micro.handles.dispatch,
            list_drawers: micro.handles.drawers.map(|capability| {
                let scoped = encode_request(
                    ListDrawers::XRPC,
                    &RequestContext::root(),
                    &Default::default(),
                    &ListDrawers {
                        capability: Some(capability),
                    },
                )
                .expect("the node's typed list query encodes");
                format!("/{}", scoped.path)
                    .parse()
                    .expect("a list query URI")
            }),
        }
    }
}

/// One micro's `dispatch.local` egress. Its clones share a binding, read once per call,
/// so a running incarnation follows the node's re-mints without a guest-held capability.
#[derive(Clone)]
pub struct MicroEgress {
    dispatch: Client<DispatchProtocol>,
    binding: Arc<Mutex<Option<Binding>>>,
}

impl MicroEgress {
    /// A mount has no authority until the host binds the node's published handles to it.
    pub(crate) fn detached(dispatch: Client<DispatchProtocol>) -> Self {
        Self {
            dispatch,
            binding: Arc::default(),
        }
    }

    pub(crate) fn bind(&self, micro: Option<&MicroHandles>) {
        *self.binding.lock().expect("binding lock") = micro.map(Binding::from);
    }

    /// Gives `actor` (the micro's actor, opened by the host) a capability for exactly `scope`,
    /// minted by `minter` and bound to the actor, so dispatch refuses it under any other. A scope
    /// that permits nothing mints nothing: the micro then can call nothing, and an empty scope is
    /// not a way to say "everything".
    ///
    /// INTERIM, for a micro that is in no cartridge ([`crate::MicroInstall`]): a cartridge's micro
    /// is minted by the node and bound to the egress as one set of handles.
    pub async fn install(
        dispatch: Client<DispatchProtocol>,
        minter: Authorization,
        actor: &OpenedActor,
        scope: DispatchScope,
    ) -> Result<Self, ClientError<DispatchError>> {
        if scope.operations.is_empty() && scope.authorities.is_empty() {
            return Ok(Self::detached(dispatch));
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
            dispatch,
            binding: Arc::new(Mutex::new(Some(Binding {
                signer: actor.capability,
                dispatch: minted.capability_id,
                list_drawers: None,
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

fn drawers_denied() -> http::Response<EgressBody> {
    egress::http_response(
        StatusCode::FORBIDDEN,
        XrpcBody::json(
            serde_json::to_vec(&domain_error_envelope(&DrawersError::Denied))
                .expect("a drawer error envelope serializes"),
        ),
    )
}

impl DispatchEgress for MicroEgress {
    fn send(
        &self,
        mut request: http::Request<EgressBody>,
    ) -> BoxFuture<'static, http::Response<EgressBody>> {
        let dispatch = self.dispatch.clone();
        let binding = self.binding.lock().expect("binding lock").clone();
        Box::pin(async move {
            let listing = request.method() == http::Method::GET
                && request.uri().path().strip_prefix("/xrpc/") == Some(ListDrawers::XRPC.nsid);
            if listing {
                if request.uri().query().is_some_and(|query| !query.is_empty()) {
                    return egress::http_response(StatusCode::BAD_REQUEST, XrpcBody::json(
                        br#"{"error":"InvalidRequest","message":"listDrawers takes no guest parameters"}"#.as_slice(),
                    ));
                }
                let Some(target) = binding
                    .as_ref()
                    .and_then(|bound| bound.list_drawers.as_ref())
                else {
                    return drawers_denied();
                };
                // Substitute only the typed target. The original GET body, trace, and budget
                // still go through the same validation as any other guest request.
                *request.uri_mut() = target.clone();
            }
            // The engine already drops a guest's credential; the composition owns the header
            // regardless, so no engine can leak one through.
            request.headers_mut().remove(http::header::AUTHORIZATION);
            let caller = binding.map(|bound| {
                request.headers_mut().insert(
                    http::header::AUTHORIZATION,
                    http::HeaderValue::from_str(&bearer_header_value(&Authorization::id_text(
                        bound.dispatch,
                    )))
                    .expect("a bearer capability id is a valid header value"),
                );
                WorkloadCaller {
                    signer: bound.signer,
                    missing_authority: None,
                }
            });
            let (status, body) = egress::call_http(&dispatch, caller.as_ref(), request).await;
            // Shared dispatch reports a refused method as an untyped XRPC Denied. The scoped
            // list has a domain Denied for this; never turn other HTTP/transport failures into it.
            if listing
                && status == StatusCode::FORBIDDEN
                && let XrpcBody::Json(bytes) = &body
                && serde_json::from_slice::<XrpcErrorEnvelope>(bytes)
                    .is_ok_and(|error| error.error() == "Denied" && error.details().is_empty())
            {
                return drawers_denied();
            }
            egress::http_response(status, body)
        })
    }
}
