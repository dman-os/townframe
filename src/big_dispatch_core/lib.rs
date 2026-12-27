//! The dispatch wire contract (ADR 027 §3, §6; ADR 033 §4): the node's XRPC reverse proxy, seen
//! from its callers.
//!
//! A caller names an operation by NSID and hands dispatch a [`Body`] (JSON, or a byte stream for a
//! method that declares a byte encoding, ADR 042); dispatch admits the caller's
//! [`Authorization`], resolves the provider for the NSID and forwards. Like every service
//! operation, the caller's `Authorization` is not in the request body: it is the request's
//! `Authorization: Bearer` credential (the envelope's HTTP metadata). It is the operator's
//! root capability, or a handle minted through [`MintDispatchCapability`] that carries a
//! [`DispatchScope`]. Nothing here serves a provider; routing, readiness and the providers
//! themselves are the host's.

use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::Uuid7;

use method_core::ByteRange;
use method_core::ContextError;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use service_core_rs::declare_service_protocol;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

pub use service_core_rs::Body;

pub mod node;

/// The operations a minted dispatch handle may invoke: individual NSIDs, and authority
/// prefixes that cover every NSID at or under them (`org.example.photos` covers
/// `org.example.photos.list`, not `org.example.photosynthesis.list`). The authority
/// [`Self::ALL_AUTHORITIES`] covers every NSID. A scope reaches a privileged method (see
/// [`method_core::XrpcMethod::privileged`]) only when `privileged` names it, whatever the names
/// above cover: privilege is a set of the privileged methods the scope reaches, each of which
/// must also be permitted by `operations` or `authorities`, so a privileged grant covers exactly
/// its method (node-91's rule) and attenuation stays monotone (a scope covers another only when
/// it holds every method the other does).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DispatchScope {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub operations: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub authorities: BTreeSet<String>,
    /// The privileged methods this scope reaches, by NSID.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub privileged: BTreeSet<String>,
}

impl DispatchScope {
    /// The authority that owns every NSID.
    pub const ALL_AUTHORITIES: &'static str = "*";

    pub fn is_empty(&self) -> bool {
        self.operations.is_empty() && self.authorities.is_empty() && self.privileged.is_empty()
    }

    /// Whether `nsid` is `authority` itself or lives under `authority.`: the one NSID-prefix
    /// rule for authorities, whole segments only (`org.example.photos` owns
    /// `org.example.photos.list`, not `org.example.photosynthesis`).
    pub fn authority_owns(authority: &str, nsid: &str) -> bool {
        authority == Self::ALL_AUTHORITIES
            || nsid
                .strip_prefix(authority)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    }

    /// The provider `nsid` is routed to, if any route covers it (ADR 045): `routes` maps an exact
    /// NSID or an authority prefix (whole segments, as [`Self::authority_owns`] matches them) to a
    /// [`Route`], and the longest matching pattern decides, so an exact NSID beats the prefix
    /// over it. The router and whoever predicts what it will resolve share this one rule.
    pub fn route_target<'a>(routes: &'a BTreeMap<String, Route>, nsid: &str) -> Option<&'a Route> {
        routes
            .iter()
            .filter(|(pattern, _)| Self::authority_owns(pattern, nsid))
            .max_by_key(|(pattern, _)| pattern.len())
            .map(|(_, route)| route)
    }

    /// Whether this scope names `nsid`, ignoring privilege: what a nodule's grant is matched
    /// against its requests with, before any method is resolved.
    pub fn permits(&self, nsid: &str) -> bool {
        self.operations.contains(nsid)
            || self
                .authorities
                .iter()
                .any(|a| Self::authority_owns(a, nsid))
    }

    /// Whether a holder of this scope may invoke the method `nsid`, whose declaration says
    /// whether it is `privileged`: a privileged method must also be named in `privileged`.
    pub fn admits(&self, nsid: &str, privileged: bool) -> bool {
        self.permits(nsid) && (!privileged || self.privileged.contains(nsid))
    }

    /// Whether everything `other` permits is also permitted here: the attenuation check a mint
    /// applies, so a handle can only hand out a narrower scope than it holds.
    pub fn covers(&self, other: &Self) -> bool {
        other.privileged.is_subset(&self.privileged)
            && other.operations.iter().all(|nsid| self.permits(nsid))
            && other.authorities.iter().all(|authority| {
                self.authorities
                    .iter()
                    .any(|a| Self::authority_owns(a, authority))
            })
    }
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintDispatchCapability {
    /// The handle to mint from, a body capability like every resource method's: it must be live,
    /// bound to the presenting actor (ADR 037, #348) and carry `Rights::NARROW`, and the new scope
    /// must be covered by its own. `None` mints from the request's `Authorization` credential.
    /// A nodule's credential is its own dispatch handle (dispatch forwards it), so a nodule
    /// that mints names the handle to mint from here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub scope: DispatchScope,
    pub rights: Rights,
    /// The actor the new handle is bound to; `None` binds it to the presented handle's own
    /// subject. Naming another actor is an introduction: the presented handle needs
    /// `Rights::DELEGATE`, and the actor must be live and a strict descendant of the presented
    /// handle's subject in the actor tree (anyone else is `Escalation`).
    pub subject: Option<Uuid7>,
}

/// Whether a provider can serve a call, and if not the first reason in priority order. For a
/// nodule's handler (the nodule inventory's `InstalledNodule`) the order is: refused configuration, then disabled, then a required operation request no grant
/// covers, then a required operation request no provider satisfies, then missing handler
/// artifact bytes, then the
/// absence of a handler executor, then initialization. [`Self::Ready`] is the executor's word
/// that the handler can be called now and the node's word that every initializer of this
/// revision and start has succeeded.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Readiness {
    Ready,
    Refused,
    Disabled,
    /// A required operation request has no covering grant. Not a fault: configuration (granting
    /// the operation) makes the nodule ready. An optional request never causes this.
    NeedsConfiguration,
    /// A required operation request has no provider that satisfies it: none enabled, more than
    /// one, a revision older than the request's `minRevision`, or a different cartridge than the one
    /// the operator consented to. The record's `requests` say which and why. Not a fault: the
    /// nodule is enabled and waits (as a Kubernetes pod waits on a missing dependency, a systemd
    /// unit on `Requires=`), and becomes ready once a provider appears or the operator confirms.
    /// An optional request never causes this.
    ProviderMissing,
    ArtifactsUnavailable,
    ExecutorUnavailable,
    /// The handler is hosted but an initializer of this revision and start is still running or
    /// waiting on the provider of a foreign operation. Retryable: callers are not queued.
    Initializing,
    /// An initializer failed; the record carries the error. It runs again on the next reconcile
    /// of the node (boot, config change, enable).
    InitFailed,
}

impl Readiness {
    pub fn is_ready(self) -> bool {
        self == Self::Ready
    }
}

/// The state in a person's words (`ready`, `needs configuration`), not the wire's camelCase.
impl std::fmt::Display for Readiness {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Ready => "ready",
            Self::Refused => "refused",
            Self::Disabled => "disabled",
            Self::NeedsConfiguration => "needs configuration",
            Self::ProviderMissing => "provider missing",
            Self::ArtifactsUnavailable => "artifacts unavailable",
            Self::ExecutorUnavailable => "executor unavailable",
            Self::Initializing => "initializing",
            Self::InitFailed => "init failed",
        })
    }
}

/// Where a call came from, as the edge transport that accepted it knows (ADR 042 §3). Only an edge
/// transport sets it, and it is never inherited: a nodule's egress call, made while serving a
/// local caller, has the nodule as its origin, which is [`Self::Remote`]. It does not travel on
/// the wire (`InvocationContext` skips it), so a serialized `Invoke` can never claim to be local.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Origin {
    /// Anything that is not provably the node's own machine: a TCP peer, a remote peer, a
    /// nodule guest (also when it makes the call while serving a local one). The default, so a
    /// call that no edge vouched for is never local.
    #[default]
    Remote,
    /// A peer on one of the node's Unix sockets, whose uid the listener read with `SO_PEERCRED`.
    UnixPeer { uid: u32 },
    /// A native client embedded in the node's own process, such as `day` running the node itself.
    Embedded,
    /// A page (a tab of the node's own origin) on the browser message-port transport. Set only
    /// by that listener; the page is a local actor of the node, not a remote peer.
    Page,
}

impl Origin {
    pub fn is_local(self) -> bool {
        !matches!(self, Self::Remote)
    }
}

/// What travels with one call beside its body; providers receive it. The call's deadline,
/// request id and trace are not here: they are the [`service_core_rs::RequestContext`] the call
/// arrives with, and a hop re-derives the remaining budget from it (the `x-timeout-ms` header).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvocationContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// How the call arrived when it came over HTTP; `None` for a call that did not (a direct
    /// client call, a nodule's egress), whose `body` is already the method's JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpForm>,
    /// The part of a byte output the caller asks for (HTTP's `Range`). A method that serves
    /// ranges answers with a body whose span says what it is; any other answers the whole body,
    /// which HTTP allows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(skip))]
    pub range: Option<ByteRange>,
    /// Where the call came from; set by the edge transport that accepted it, never by the caller.
    #[serde(skip)]
    pub origin: Origin,
}

/// The HTTP form of a call through the `/xrpc/<nsid>` surface. Dispatch holds it to the method's
/// kind (a query is a GET, a procedure a POST, as in atproto) and builds the method's input from
/// it after admitting the caller, so what a method declares is not revealed to a caller dispatch
/// would refuse: a GET's query string is its parameters, typed by the method's Lexicon, and a
/// POST's body is the raw request body, which dispatch reads as JSON or passes on as bytes
/// according to the method's declared input encoding.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "camelCase")]
pub enum HttpForm {
    /// The request body is the call's `body`, as bytes the edge did not interpret; the query
    /// string, still percent-encoded, carries the parameters of a method whose body is bytes.
    Post { query: String },
    /// The call's `body` is ignored: the query string, still percent-encoded, is the request.
    Get { query: String },
}

/// Any JSON value, spelled in place as `serde_json::Value` is: the other cases have no schema, as
/// they have no serialized form.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Invoke {
    pub operation: String,
    /// The Lexicon `parameters` of a method whose body is bytes, which the body cannot carry;
    /// `Null` for every other method, whose JSON `body` is its query's parameters or its
    /// procedure's input. A byte body has no serialized form, so a serialized call never has
    /// these: they travel only with an in-process call.
    #[serde(skip)]
    pub parameters: Value,
    pub body: Body,
    #[serde(default)]
    pub context: InvocationContext,
}

impl Invoke {
    /// A call whose body is the JSON `input` (the query's parameters or the procedure's input).
    pub fn json(operation: impl Into<String>, input: Value, context: InvocationContext) -> Self {
        Self {
            operation: operation.into(),
            parameters: Value::Null,
            body: Body::Json(input),
            context,
        }
    }
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvokeOutput {
    pub body: Body,
}

/// Why an operation that is routed cannot be served right now. Provider readiness is the
/// [`Readiness`]; `Ambiguous` is dispatch's own, for an NSID that more than
/// one provider implements, which is never resolved by installation order (ADR 027 §5).
/// `RouteTargetMissing` is also dispatch's own: an operator's route (ADR 045) names a provider
/// that does not claim the operation, so the call is neither served by another claimant nor
/// refused for good, and is retried once the target registers.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NotReadyReason {
    Provider(Readiness),
    Ambiguous,
    RouteTargetMissing {
        provider: String,
    },
    /// A route covering the operation is damaged (it does not decode or validate), so the
    /// operation is refused rather than sent to whichever provider claims it; `reason` names the
    /// route and what is wrong with it.
    RouteInvalid {
        reason: String,
    },
}

/// What a route pattern resolves to, as the nodule service hands it to the router.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// Calls go to the provider with this id.
    Provider(String),
    /// The route's stored datum is damaged: calls it covers are refused, with this reason.
    Invalid(String),
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum DispatchError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    #[error("the presented capability does not permit this operation")]
    Denied,
    #[error("authority failed: {0}")]
    Authority(AuthorityServiceError),
    #[error("authority transport failed: {0}")]
    AuthorityUnavailable(String),
    #[error("no provider implements the operation")]
    UnknownOperation,
    /// Retryable: the provider exists but is not serving yet.
    #[error("the operation's provider is not ready: {reason:?}")]
    NotReady { reason: NotReadyReason },
    #[error("the input is refused: {0}")]
    InvalidInput(String),
    /// The call's body is the other case than the method declares: bytes for a JSON method (or a
    /// JSON body that is not application/json), JSON for a byte method.
    #[error("the method takes a {expected} body, not {found}")]
    BodyMismatch { expected: String, found: String },
    /// The method is local-only (ADR 042 §3) and the call did not come from the node's own
    /// machine through an edge transport.
    #[error("the operation is served only to local callers")]
    LocalOnly,
    /// A JSON body, which dispatch gathers whole, is over its limit.
    #[error("the body is over the {limit_octets} octet limit")]
    TooLarge { limit_octets: u64 },
    /// The provider answered with a body its method's Lexicon does not describe: a provider bug,
    /// as atproto's `InternalServerError`.
    #[error("the provider's answer is not what its method declares: {0}")]
    InvalidOutput(String),
    /// The provider's own XRPC error, passed through untouched.
    #[error("the provider failed with status {status}")]
    Provider { status: u16, body: Value },
}

method_core::methods! {
    error = DispatchError, nsid_prefix = "org.example.daybook.dispatch.";
    Invoke => InvokeOutput, procedure, "invoke";
    MintDispatchCapability => Capability, procedure, "mintCapability";
}

declare_service_protocol! {
    pub enum DispatchProtocol => DispatchMessage {
        unary {
            Invoke(Invoke),
            MintDispatchCapability(MintDispatchCapability)
        }
        stream {}
    }
}

#[cfg(test)]
mod contract;
#[cfg(test)]
mod tests {
    use super::*;

    fn scope(operations: &[&str], authorities: &[&str]) -> DispatchScope {
        DispatchScope {
            operations: operations.iter().map(|s| (*s).to_owned()).collect(),
            authorities: authorities.iter().map(|s| (*s).to_owned()).collect(),
            privileged: BTreeSet::new(),
        }
    }

    #[test]
    fn authority_prefixes_match_whole_segments_only() {
        let held = scope(&["org.example.search.query"], &["org.example.photos"]);
        assert!(held.permits("org.example.search.query"));
        assert!(held.permits("org.example.photos"));
        assert!(held.permits("org.example.photos.list"));
        assert!(!held.permits("org.example.photosynthesis.list"));
        assert!(!held.permits("org.example.search.other"));
    }

    #[test]
    fn the_all_authority_owns_every_nsid_and_only_it_covers_itself() {
        let all = scope(&[], &[DispatchScope::ALL_AUTHORITIES]);
        assert!(all.permits("org.example.photos.list"));
        assert!(all.covers(&scope(&[], &["org.example.photos"])));
        assert!(all.covers(&all));
        let some = scope(&[], &["org.example"]);
        assert!(!some.covers(&all));
    }

    #[test]
    fn privilege_is_a_set_of_methods_each_of_which_must_also_be_named() {
        const ADMIT: &str = "org.example.daybook.nodules.admitNodule";
        const OTHER: &str = "org.example.daybook.nodules.setMethodRoute";
        let all = scope(&[], &[DispatchScope::ALL_AUTHORITIES]);
        assert!(all.admits("org.example.daybook.blobs.put", false));
        assert!(!all.admits(ADMIT, true));
        let mut privileged = all.clone();
        privileged.privileged.insert(ADMIT.to_owned());
        assert!(privileged.admits(ADMIT, true));
        // It reaches exactly the method it names.
        assert!(!privileged.admits(OTHER, true));
        // Privilege alone names nothing.
        let bare = DispatchScope {
            privileged: [ADMIT.to_owned()].into(),
            ..Default::default()
        };
        assert!(!bare.admits(ADMIT, true));
        assert!(privileged.covers(&all));
        assert!(!all.covers(&privileged));
        // A scope covers another's privilege only as a subset.
        let mut both = privileged.clone();
        both.privileged.insert(OTHER.to_owned());
        assert!(both.covers(&privileged));
        assert!(!privileged.covers(&both));
    }

    #[test]
    fn covers_is_attenuation_only() {
        let held = scope(&["org.example.search.query"], &["org.example.photos"]);
        assert!(held.covers(&DispatchScope::default()));
        assert!(held.covers(&scope(&["org.example.photos.list"], &[])));
        assert!(held.covers(&scope(&[], &["org.example.photos.albums"])));
        assert!(held.covers(&held));
        assert!(!held.covers(&scope(&["org.example.search.other"], &[])));
        assert!(!held.covers(&scope(&[], &["org.example.search"])));
        // An operation scope never covers an authority prefix, even over the same name.
        assert!(!held.covers(&scope(&[], &["org.example.search.query"])));
        assert!(!held.covers(&scope(&[], &["org.example"])));
    }
}
