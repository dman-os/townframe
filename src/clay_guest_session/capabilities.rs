//! Host capability bank (ADR 029, ADR 030 §9, ADR 031 §§5-6): named publications of two kinds
//! (Call and Presentation), recipient-local references, and typed redemption. Authority stays
//! host-side; a [`CapabilityPublication`] stored in a collection value is only an `Arc` to the
//! host publication record, never a serializable ID, and a [`CapabilityRef`] is minted per
//! recipient incarnation.
//!
//! A reference is bound or lazy. A bound reference targets a live publication and never
//! activates anything: it is `Revoked` once its incarnation closes. A lazy reference names a
//! micro's publication; using it asks the supervisor (through an [`Activator`]) to start or
//! join that micro and holds the resulting [`Lease`] for as long as the use is strong: for the
//! duration of one `call`, and for the lifetime of a retained [`CallBinding`] or
//! [`PresentationComponent`]. Requests and responses are opaque bytes (CBOR by convention).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use clay_collection::LexRef;
use clay_collection::Nsid;
use clay_host::AccessError;
use clay_host::Activator;
use clay_host::ComponentRef;
use clay_host::Host;
use clay_host::Instance;
use clay_host::Lease;
use clay_host::Lifecycle;
use clay_host::MicroId;
use clay_host::MicroState;
use clay_surface::PropsFeed;
use clay_surface::PropsSnapshot;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::collections::CollectionValue;

mod inputs;
pub use inputs::InputContracts;

/// What a publication promises its redeemer (ADR 031 §5). A call is keyed by the NSID of the
/// Lexicon of its request and response, which many providers may implement. A presentation is
/// a runtime kind, not a schema: every presentation shares the WIT interface of a presentation
/// component, so no NSID stands for it and a call's NSID can never be mistaken for it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Contract {
    Presentation,
    Call(Nsid),
}

impl Contract {
    /// The kind of publication that can promise this contract.
    pub fn kind(&self) -> PublicationKind {
        match self {
            Self::Presentation => PublicationKind::Presentation,
            Self::Call(_) => PublicationKind::Call,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapabilityFailure {
    InvalidProps(&'static str),
    ContractMismatch,
    Revoked,
    LimitExceeded,
    /// A lazy reference's provider could not be activated, or does not publish the name.
    Unavailable,
}

/// Why a call failed: the reference was unusable, or the provider's handler rejected it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CallError {
    Capability(CapabilityFailure),
    Provider(String),
}

impl From<CapabilityFailure> for CallError {
    fn from(failure: CapabilityFailure) -> Self {
        Self::Capability(failure)
    }
}

/// What a reference reports without activating anything (ADR 030 §9 `ref-status`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefStatus {
    Live,
    Dormant,
    Disabled,
    Faulted,
    Unavailable,
    Revoked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationKind {
    Call,
    Presentation,
}

/// Runs a Call publication's handler inside the provider incarnation. The engine supplies
/// one that reaches the guest's exported `call` through the provider's own driver (a caller
/// must never touch the provider's store directly); it must be `Send` because it lives in the
/// publication record that recipients' engine state holds. It answers
/// [`CapabilityFailure::Revoked`] when the incarnation ended before the handler could run, and
/// [`CallError::Provider`] with the handler's own rejection.
pub trait CallTarget: Send + Sync {
    fn call(&self, request: Vec<u8>) -> BoxFuture<'static, Result<Vec<u8>, CallError>>;
}

/// A request to run one call publication's exported `call` inside its provider's own store.
/// Only the provider incarnation's driver ever touches that store: a foreign import (another
/// incarnation's store, or any bank user) queues one of these and awaits the reply. Shared by
/// every engine, each of which serves the queue with its own driver.
pub struct GuestCall {
    pub publication: String,
    pub request: Vec<u8>,
    pub reply: oneshot::Sender<Result<Vec<u8>, CallError>>,
}

/// The [`CallTarget`] of one call publication of one engine incarnation: it queues a
/// [`GuestCall`] into the incarnation's driver. A closed queue or a reply dropped unanswered
/// means the incarnation ended before the handler answered (a close, a forced close, or a trap
/// that dropped the store with the handler's task in it), which is exactly `Revoked`: a call
/// can race the provider's close after the liveness check, and the answer is never a hang.
pub struct GuestCallTarget {
    publication: String,
    calls: mpsc::UnboundedSender<GuestCall>,
}

impl GuestCallTarget {
    pub fn new(publication: String, calls: mpsc::UnboundedSender<GuestCall>) -> Self {
        Self { publication, calls }
    }
}

impl CallTarget for GuestCallTarget {
    fn call(&self, request: Vec<u8>) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let calls = self.calls.clone();
        let publication = self.publication.clone();
        async move {
            // Queued on the first poll, never at construction: a call future that is dropped
            // before it is polled must not run a guest handler. Queueing never enters the
            // guest, so a guest import that calls its own incarnation's publication (or is
            // reached through a cycle) is only served after the importing task suspends.
            let (reply, response) = oneshot::channel();
            let queued = calls.send(GuestCall {
                publication,
                request,
                reply,
            });
            if queued.is_err() {
                return Err(CapabilityFailure::Revoked.into());
            }
            response
                .await
                .unwrap_or_else(|_ended| Err(CapabilityFailure::Revoked.into()))
        }
        .boxed()
    }
}

/// How many call handlers are live in one incarnation's store, including those whose caller
/// gave up. The count is a watch value so [`Self::drained`] can be awaited: a handler ending
/// after its caller already got an answer is bookkeeping that has no other host-side event.
#[derive(Clone, Default)]
pub struct InFlightCalls(Arc<watch::Sender<usize>>);

impl InFlightCalls {
    /// Count one handler until the returned guard drops (when its task ends or the store drops
    /// it). Engines hold one in each call task.
    pub fn start(&self) -> InFlightCall {
        self.0.send_modify(|count| *count += 1);
        InFlightCall(self.clone())
    }

    pub fn count(&self) -> usize {
        *self.0.borrow()
    }

    /// Resolves once no handler is live.
    pub async fn drained(&self) {
        self.0
            .subscribe()
            .wait_for(|&count| count == 0)
            .await
            .expect("this value holds the sender");
    }
}

/// One live call handler counted in [`InFlightCalls`] until dropped.
pub struct InFlightCall(InFlightCalls);

impl Drop for InFlightCall {
    fn drop(&mut self) {
        self.0.0.send_modify(|count| *count -= 1);
    }
}

/// A publication the manifest declares: what an incarnation's returned publication of that
/// name must be (ADR 031 §8).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeclaredPublication {
    pub contract: Contract,
    pub props_schema: Option<clay_collection::LexRef>,
}

/// Check what an incarnation's `initialize` returned against what its manifest declares, and
/// key it by name. A returned publication that is undeclared, duplicated, or has a different
/// kind or contract is an initialization failure; a declared publication that is not returned
/// is simply not served by this incarnation. On failure every lease is dropped, revoking them.
pub fn admit_publications(
    declared: &BTreeMap<String, DeclaredPublication>,
    returned: impl IntoIterator<Item = (String, PublishedCapability)>,
) -> Result<BTreeMap<String, PublishedCapability>, String> {
    let mut admitted = BTreeMap::new();
    for (name, lease) in returned {
        let Some(declaration) = declared.get(&name) else {
            return Err(format!(
                "guest published {name:?}, which its manifest does not declare"
            ));
        };
        let publication = lease.publication();
        if publication.kind() != declaration.contract.kind() {
            return Err(format!(
                "guest published {name:?} as {:?}, but its manifest declares {:?}",
                publication.kind(),
                declaration.contract.kind()
            ));
        }
        if publication.inner.props_schema != declaration.props_schema {
            return Err(format!(
                "guest published {name:?} with a different input contract"
            ));
        }
        if *publication.contract() != declaration.contract {
            return Err(format!(
                "guest published {name:?} under {:?}, but its manifest declares {:?}",
                publication.contract(),
                declaration.contract
            ));
        }
        if admitted.insert(name.clone(), lease).is_some() {
            return Err(format!("guest published {name:?} twice"));
        }
    }
    Ok(admitted)
}

/// A weak, name-only reference to a micro's publication (ADR 031 §6), as stored in a durable
/// row. `contract` is what the row promises; it is checked before anything is activated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationEndpoint {
    pub micro: MicroId,
    pub publication: String,
    pub contract: Contract,
}

/// What one collection-value attachment slot holds. A bound attachment names a live
/// publication and exists only in memory; an endpoint names where to find a publication and is
/// the only form a durable row may store (ADR 031 §7: rows persist endpoints, never
/// references). Reading either mints a recipient-local [`CapabilityRef`]: bound for the first,
/// lazy for the second.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RowAttachment {
    Bound(CapabilityPublication),
    Endpoint(PublicationEndpoint),
}

#[derive(Clone, Copy, Debug)]
pub struct CapabilityLimits {
    pub publications: usize,
    pub references: usize,
    pub proxies: usize,
}

impl Default for CapabilityLimits {
    fn default() -> Self {
        Self {
            publications: 64,
            references: 1024,
            proxies: 1024,
        }
    }
}

enum Behavior {
    Call(Arc<dyn CallTarget>),
    Presentation(ComponentRef),
}

struct PublicationInner {
    id: u64,
    name: String,
    contract: Contract,
    props_schema: Option<LexRef>,
    behavior: Behavior,
    host: Host,
    /// The publishing incarnation. Until it commits initialization the publication is staged
    /// (ADR 030 §5): only the owner itself may redeem it.
    owner: Instance,
    revoked: AtomicBool,
}

impl PublicationInner {
    fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
    }
    fn live(&self, recipient: &Instance) -> Result<&Behavior, CapabilityFailure> {
        if self.revoked.load(Ordering::Acquire) || self.host.check(&self.owner).is_err() {
            return Err(CapabilityFailure::Revoked);
        }
        if *recipient != self.owner
            && !matches!(
                self.host.lifecycle(&self.owner),
                Lifecycle::Active | Lifecycle::Closing
            )
        {
            return Err(CapabilityFailure::Revoked);
        }
        if let Behavior::Presentation(component) = &self.behavior {
            self.host
                .check_component(*component)
                .map_err(|_| CapabilityFailure::Revoked)?;
        }
        Ok(&self.behavior)
    }
}

/// Cloneable handle to a host publication, stored in collection values.
/// Cloning conveys no new authority: redemption still requires a
/// recipient-local [`CapabilityRef`] minted for a live incarnation.
#[derive(Clone)]
pub struct CapabilityPublication {
    inner: Arc<PublicationInner>,
}

impl std::fmt::Debug for CapabilityPublication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapabilityPublication")
            .field("id", &self.inner.id)
            .field("name", &self.inner.name)
            .field("contract", &self.inner.contract)
            .finish_non_exhaustive()
    }
}

impl PartialEq for CapabilityPublication {
    fn eq(&self, other: &Self) -> bool {
        self.inner.id == other.inner.id
    }
}
impl Eq for CapabilityPublication {}

impl CapabilityPublication {
    pub fn id(&self) -> u64 {
        self.inner.id
    }
    pub fn contract(&self) -> &Contract {
        &self.inner.contract
    }
    pub fn name(&self) -> &str {
        &self.inner.name
    }
    pub fn kind(&self) -> PublicationKind {
        match self.inner.behavior {
            Behavior::Call(_) => PublicationKind::Call,
            Behavior::Presentation(_) => PublicationKind::Presentation,
        }
    }
    /// The host component reference a presentation publication renders as, or `None` for a
    /// call. A renderer attaches its mount factory to it (see `clay_dioxus`).
    pub fn component(&self) -> Option<ComponentRef> {
        match self.inner.behavior {
            Behavior::Presentation(component) => Some(component),
            Behavior::Call(_) => None,
        }
    }
    pub fn is_revoked(&self) -> bool {
        self.inner.revoked.load(Ordering::Acquire)
            || self.inner.host.check(&self.inner.owner).is_err()
            || matches!(&self.inner.behavior, Behavior::Presentation(component)
                if self.inner.host.check_component(*component).is_err())
    }
}

/// Owned publication lease. Dropping (or provider-incarnation closure)
/// revokes the publication and every proxy derived from it; the lease
/// captures its own publication record, so revoking a stale lease can
/// never revoke a replacement provider's publication.
pub struct PublishedCapability {
    publication: CapabilityPublication,
    session: Arc<SessionState>,
}

impl PublishedCapability {
    pub fn publication(&self) -> CapabilityPublication {
        self.publication.clone()
    }
    pub fn reference(&self) -> Result<CapabilityRef, CapabilityFailure> {
        self.session.mint(Target::Bound(self.publication.clone()))
    }
    pub fn revoke(&self) {
        self.publication.inner.revoke();
    }
}

impl Drop for PublishedCapability {
    fn drop(&mut self) {
        self.publication.inner.revoke();
        let mut counts = self.session.counts.lock().unwrap();
        counts.publications = counts.publications.checked_sub(1).unwrap();
    }
}

struct SessionState {
    host: Host,
    instance: Instance,
    limits: CapabilityLimits,
    counts: Mutex<Counts>,
    /// Reaches the supervisor, for the lazy references this session mints.
    activator: OnceLock<Activator<CapabilityPublication>>,
    /// The endpoints of the publications this incarnation's manifest declares, by name; see
    /// [`CapabilitySession::own_endpoint`].
    own: OnceLock<(MicroId, BTreeMap<String, DeclaredPublication>)>,
    inputs: OnceLock<Arc<InputContracts>>,
}

#[derive(Default)]
struct Counts {
    publications: usize,
    references: usize,
    proxies: usize,
}

impl SessionState {
    fn check(&self) -> Result<(), CapabilityFailure> {
        self.host
            .check(&self.instance)
            .map_err(|_| CapabilityFailure::Revoked)
    }
    fn mint(self: &Arc<Self>, target: Target) -> Result<CapabilityRef, CapabilityFailure> {
        self.check()?;
        let mut counts = self.counts.lock().unwrap();
        if counts.references >= self.limits.references {
            return Err(CapabilityFailure::LimitExceeded);
        }
        counts.references += 1;
        drop(counts);
        Ok(CapabilityRef(Arc::new(RefState {
            target,
            recipient: Arc::clone(self),
        })))
    }

    /// Count one retained proxy against the recipient's limit.
    fn take_proxy(self: &Arc<Self>) -> Result<(), CapabilityFailure> {
        let mut counts = self.counts.lock().unwrap();
        if counts.proxies >= self.limits.proxies {
            return Err(CapabilityFailure::LimitExceeded);
        }
        counts.proxies += 1;
        Ok(())
    }
}

/// Per-incarnation bank session: publishes as this instance, and mints /
/// redeems references for this instance as recipient.
#[derive(Clone)]
pub struct CapabilitySession {
    state: Arc<SessionState>,
}

static NEXT_PUBLICATION: AtomicU64 = AtomicU64::new(1);

impl CapabilitySession {
    pub fn new(host: Host, instance: Instance, limits: CapabilityLimits) -> Self {
        Self {
            state: Arc::new(SessionState {
                host,
                instance,
                limits,
                counts: Mutex::new(Counts::default()),
                activator: OnceLock::new(),
                own: OnceLock::new(),
                inputs: OnceLock::new(),
            }),
        }
    }

    /// Let this session mint lazy references, which activate their provider through
    /// `activator`. Attached once, when the incarnation is set up.
    pub fn attach_activator(&self, activator: Activator<CapabilityPublication>) {
        self.state
            .activator
            .set(activator)
            .unwrap_or_else(|_| panic!("a session's activator is attached once"));
    }

    /// Record which publications this incarnation's micro declares, so a row it writes can
    /// attach one by name (see [`Self::own_endpoint`]). Attached once, when the incarnation is
    /// set up.
    pub fn attach_own(&self, micro: &MicroId, declared: &BTreeMap<String, DeclaredPublication>) {
        self.state
            .own
            .set((micro.clone(), declared.clone()))
            .unwrap_or_else(|_| panic!("a session's own publications are attached once"));
    }

    /// The endpoint of the publication `name` that this incarnation's micro declares, which is
    /// what a durable row stores to attach it (ADR 031 §7). It names the micro's publication
    /// rather than this incarnation's, so it needs no live publication and stays valid when the
    /// row is written after `initialize` returned. `None` when the manifest declares no such
    /// publication, which a write reports as an invalid attachment.
    pub fn own_endpoint(&self, name: &str) -> Option<RowAttachment> {
        let (micro, own) = self.state.own.get()?;
        Some(RowAttachment::Endpoint(PublicationEndpoint {
            micro: micro.clone(),
            publication: name.to_owned(),
            contract: own.get(name)?.contract.clone(),
        }))
    }

    pub fn publication_count(&self) -> usize {
        self.state.counts.lock().unwrap().publications
    }
    pub fn reference_count(&self) -> usize {
        self.state.counts.lock().unwrap().references
    }
    pub fn proxy_count(&self) -> usize {
        self.state.counts.lock().unwrap().proxies
    }

    /// Publish a fresh presentation component, named `name`, owned by this incarnation.
    pub fn publish_presentation(
        &self,
        name: &str,
        props: Option<&str>,
    ) -> Result<PublishedCapability, CapabilityFailure> {
        let schema = props
            .map(clay_collection::LexRef::parse)
            .transpose()
            .map_err(|_| CapabilityFailure::ContractMismatch)?;
        let component = self
            .state
            .host
            .publish_component(&self.state.instance)
            .map_err(|_| CapabilityFailure::Revoked)?;
        self.publish_component(name, component, schema)
    }

    /// Deposit an existing component reference, named `name`, under the presentation
    /// contract. The component must belong to this session's host.
    pub fn publish_component(
        &self,
        name: &str,
        component: ComponentRef,
        props_schema: Option<clay_collection::LexRef>,
    ) -> Result<PublishedCapability, CapabilityFailure> {
        self.publish(
            name,
            Contract::Presentation,
            Behavior::Presentation(component),
            props_schema,
        )
    }

    /// Publish a call named `name` under the Lexicon `contract` that `target` serves inside
    /// this incarnation.
    pub fn publish_call(
        &self,
        name: &str,
        contract: Nsid,
        target: Arc<dyn CallTarget>,
    ) -> Result<PublishedCapability, CapabilityFailure> {
        self.publish(name, Contract::Call(contract), Behavior::Call(target), None)
    }

    fn publish(
        &self,
        name: &str,
        contract: Contract,
        behavior: Behavior,
        props_schema: Option<clay_collection::LexRef>,
    ) -> Result<PublishedCapability, CapabilityFailure> {
        self.state.check()?;
        if let Behavior::Presentation(component) = &behavior {
            self.state
                .host
                .check_component(*component)
                .map_err(|error| match error {
                    AccessError::Denied => CapabilityFailure::ContractMismatch,
                    AccessError::Revoked => CapabilityFailure::Revoked,
                })?;
        }
        {
            let mut counts = self.state.counts.lock().unwrap();
            if counts.publications >= self.state.limits.publications {
                return Err(CapabilityFailure::LimitExceeded);
            }
            counts.publications += 1;
        }
        let publication = CapabilityPublication {
            inner: Arc::new(PublicationInner {
                id: NEXT_PUBLICATION.fetch_add(1, Ordering::Relaxed),
                name: name.to_owned(),
                // Admission compares the implementation's claim to the installed sidecar.
                // Copying the sidecar here would admit even a parameterless implementation.
                props_schema,
                contract,
                behavior,
                host: self.state.host.clone(),
                owner: self.state.instance.clone(),
                revoked: AtomicBool::new(false),
            }),
        };
        // The owner identity includes its incarnation. Checking it on access avoids
        // registering a host cleanup (and retaining a target) per short-lived callback.
        Ok(PublishedCapability {
            publication,
            session: Arc::clone(&self.state),
        })
    }

    /// Mint a recipient-local reference to the live `publication` for this session's
    /// incarnation. Using it never activates anything.
    pub fn mint(
        &self,
        publication: &CapabilityPublication,
    ) -> Result<CapabilityRef, CapabilityFailure> {
        self.state.mint(Target::Bound(publication.clone()))
    }

    /// Mint a recipient-local reference that activates `endpoint`'s provider on use.
    pub fn mint_lazy(
        &self,
        endpoint: &PublicationEndpoint,
    ) -> Result<CapabilityRef, CapabilityFailure> {
        let activator = self
            .state
            .activator
            .get()
            .cloned()
            .expect("a session that mints lazy references is built with an activator");
        self.state.mint(Target::Lazy(endpoint.clone(), activator))
    }

    /// Mint the reference one stored attachment stands for: bound for a publication, lazy for
    /// an endpoint.
    pub fn mint_attachment(
        &self,
        attachment: &RowAttachment,
    ) -> Result<CapabilityRef, CapabilityFailure> {
        match attachment {
            RowAttachment::Bound(publication) => self.mint(publication),
            RowAttachment::Endpoint(endpoint) => self.mint_lazy(endpoint),
        }
    }

    pub fn same_recipient(&self, reference: &CapabilityRef) -> bool {
        Arc::ptr_eq(&self.state, &reference.0.recipient)
    }
}

enum Target {
    Bound(CapabilityPublication),
    Lazy(PublicationEndpoint, Activator<CapabilityPublication>),
}

/// Recipient-local, unforgeable reference. Guests hold this only as a
/// WIT resource; copying collection CBOR cannot fabricate one.
///
/// The reference is shared state behind an `Arc` so a host import can [`Self::share`] it
/// across an `.await` while the guest may drop its own handle meanwhile; the recipient's
/// reference count is released when the last share drops.
pub struct CapabilityRef(Arc<RefState>);

struct RefState {
    target: Target,
    recipient: Arc<SessionState>,
}

impl CapabilityRef {
    /// A second handle to the same reference. Conveys no new authority and counts once.
    pub fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
    }

    /// Equality for a supplier's local inputs, before converting to stored attachments.
    /// A different session's handle cannot substitute for this one, even for the same target.
    pub fn same_reference(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0.recipient, &other.0.recipient)
            && match (&self.0.target, &other.0.target) {
                (Target::Bound(a), Target::Bound(b)) => a == b,
                (Target::Lazy(a, _), Target::Lazy(b, _)) => a == b,
                _ => false,
            }
    }

    pub fn recipient_scope(&self) -> u64 {
        self.0.recipient.instance.scope_id().0
    }

    /// Inspect a lazy link without activating its provider or cloning its stored attachment.
    /// A bound publication has no durable endpoint identity.
    pub fn lazy_endpoint(&self) -> Option<&PublicationEndpoint> {
        match &self.0.target {
            Target::Lazy(endpoint, _) => Some(endpoint),
            Target::Bound(_) => None,
        }
    }

    /// What attaching this reference to a collection value stores: the live publication for a
    /// bound reference, the endpoint for a lazy one.
    pub fn attachment(&self) -> RowAttachment {
        match &self.0.target {
            Target::Bound(publication) => RowAttachment::Bound(publication.clone()),
            Target::Lazy(endpoint, _) => RowAttachment::Endpoint(endpoint.clone()),
        }
    }

    /// What the reference can report without activating anything.
    pub fn status(&self) -> RefStatus {
        if self.0.recipient.check().is_err() {
            return RefStatus::Revoked;
        }
        match &self.0.target {
            Target::Bound(publication) if publication.is_revoked() => RefStatus::Revoked,
            Target::Bound(_) => RefStatus::Live,
            Target::Lazy(endpoint, activator) => match activator.status(&endpoint.micro) {
                // An unconfigured micro is not startable until configuration changes.
                None | Some(MicroState::Blocked(_) | MicroState::Unconfigured(_)) => {
                    RefStatus::Unavailable
                }
                Some(MicroState::Active) => RefStatus::Live,
                Some(MicroState::Idle | MicroState::Initializing | MicroState::Closing) => {
                    RefStatus::Dormant
                }
                Some(MicroState::Disabled) => RefStatus::Disabled,
                Some(MicroState::Faulted(_)) => RefStatus::Faulted,
            },
        }
    }

    /// Ticks whenever the provider's recorded state may have changed, so a holder can re-read
    /// [`Self::status`] without polling. `None` for a bound reference: its status moves only
    /// once, to `Revoked`, when the publication or the recipient closes.
    pub fn status_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        match &self.0.target {
            Target::Bound(_) => None,
            Target::Lazy(_, activator) => Some(activator.changes()),
        }
    }

    /// Completes once [`Self::status`] differs from `seen`, at once if it already does. The
    /// receiver is taken before the status is read, so a change that lands in between still
    /// wakes the wait: it is level-triggered on the status, not on the ticks. A bound reference
    /// has no restarts to follow, so waiting on it never completes; neither does waiting once the
    /// supervisor that sends the ticks is gone (the incarnation is being torn down and drops
    /// this future).
    pub async fn status_changed(&self, seen: RefStatus) {
        let mut changes = self.status_changes();
        while self.status() == seen {
            match changes.as_mut() {
                Some(changes) => {
                    if changes.changed().await.is_err() {
                        std::future::pending().await
                    }
                }
                None => std::future::pending().await,
            }
        }
    }

    /// One call. A lazy reference holds its lease only until the response arrives.
    pub async fn call(&self, request: Vec<u8>) -> Result<Vec<u8>, CallError> {
        let (publication, _lease) = self.resolve(PublicationKind::Call).await?;
        publication
            .invoke(&self.0.recipient.instance, request)
            .await
    }

    /// A retained call binding: strong while held, inert once its publication closes.
    pub async fn retain_call(&self) -> Result<CallBinding, CapabilityFailure> {
        let (publication, lease) = self.resolve(PublicationKind::Call).await?;
        publication.inner.live(&self.0.recipient.instance)?;
        self.0.recipient.take_proxy()?;
        Ok(CallBinding(Arc::new(BindingState {
            publication,
            recipient: Arc::clone(&self.0.recipient),
            _lease: lease,
        })))
    }

    /// A retained presentation proxy: strong while held, inert once its publication closes.
    pub async fn redeem_presentation(
        &self,
        initial: Option<CollectionValue>,
    ) -> Result<PresentationComponent, CapabilityFailure> {
        let schema = self.input_schema()?;
        self.0.recipient.validate_input(schema, initial.as_ref())?;
        let (publication, lease) = self.resolve(PublicationKind::Presentation).await?;
        publication.inner.live(&self.0.recipient.instance)?;
        if publication.inner.props_schema.as_ref() != schema {
            return Err(CapabilityFailure::ContractMismatch);
        }
        if let Some(value) = &initial {
            self.0.recipient.check_links(value)?;
        }
        self.0.recipient.take_proxy()?;
        Ok(PresentationComponent {
            feed: initial.map(inputs::InputFeed::new),
            publication,
            recipient: Arc::clone(&self.0.recipient),
            changes: self.status_changes(),
            _lease: lease,
        })
    }

    /// The publication this use targets, with the lease that keeps a lazy one's provider
    /// live. A lazy endpoint's promised contract is checked against the kind being redeemed
    /// before anything is activated, and again against what the provider actually published.
    async fn resolve(
        &self,
        kind: PublicationKind,
    ) -> Result<(CapabilityPublication, Option<Lease<CapabilityPublication>>), CapabilityFailure>
    {
        self.0.recipient.check()?;
        match &self.0.target {
            Target::Bound(publication) if publication.kind() != kind => {
                Err(CapabilityFailure::ContractMismatch)
            }
            Target::Bound(publication) => Ok((publication.clone(), None)),
            Target::Lazy(endpoint, _) if endpoint.contract.kind() != kind => {
                Err(CapabilityFailure::ContractMismatch)
            }
            Target::Lazy(endpoint, activator) => {
                let lease = activator
                    .acquire(&endpoint.micro, &endpoint.publication)
                    .await
                    .map_err(|_| CapabilityFailure::Unavailable)?;
                // The recipient may have closed while its provider was starting.
                self.0.recipient.check()?;
                if lease.kind() != kind || *lease.contract() != endpoint.contract {
                    return Err(CapabilityFailure::ContractMismatch);
                }
                Ok(((*lease).clone(), Some(lease)))
            }
        }
    }
}

impl CapabilityPublication {
    async fn invoke(&self, recipient: &Instance, request: Vec<u8>) -> Result<Vec<u8>, CallError> {
        let Behavior::Call(target) = self.inner.live(recipient)? else {
            return Err(CapabilityFailure::ContractMismatch.into());
        };
        target.call(request).await
    }
}

impl Drop for RefState {
    fn drop(&mut self) {
        let mut counts = self.recipient.counts.lock().unwrap();
        counts.references = counts.references.checked_sub(1).unwrap();
    }
}

/// A retained call proxy. The consumer owns it and drops it normally; provider closure
/// makes it inert (`call` reports `Revoked`) without removing it from its owner.
///
/// Like [`CapabilityRef`] it is shared state behind an `Arc` so a host import can
/// [`Self::share`] it across a call; the lease and the proxy count are released with the last
/// share.
pub struct CallBinding(Arc<BindingState>);

struct BindingState {
    publication: CapabilityPublication,
    recipient: Arc<SessionState>,
    _lease: Option<Lease<CapabilityPublication>>,
}

impl CallBinding {
    /// A second handle to the same binding. Counts once and retains the provider once.
    pub fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
    pub async fn call(&self, request: Vec<u8>) -> Result<Vec<u8>, CallError> {
        self.0.recipient.check()?;
        self.0
            .publication
            .invoke(&self.0.recipient.instance, request)
            .await
    }
    pub fn is_revoked(&self) -> bool {
        self.0.publication.is_revoked()
    }
}

impl Drop for BindingState {
    fn drop(&mut self) {
        let mut counts = self.recipient.counts.lock().unwrap();
        counts.proxies = counts.proxies.checked_sub(1).unwrap();
    }
}

/// Typed consumer proxy. The consumer owns this handle and drops it
/// normally; provider closure makes it inert (`component()` reports
/// `Revoked`) without removing it from its owner.
pub struct PresentationComponent {
    feed: Option<inputs::InputFeed>,
    publication: CapabilityPublication,
    recipient: Arc<SessionState>,
    /// The provider's status ticks (lazy references), which is when its incarnation ends.
    changes: Option<tokio::sync::watch::Receiver<u64>>,
    _lease: Option<Lease<CapabilityPublication>>,
}

impl PresentationComponent {
    /// The incarnation that redeemed this proxy, on whose behalf its component is mounted.
    pub fn owner(&self) -> &Instance {
        &self.recipient.instance
    }

    pub fn component(&self) -> Result<clay_surface::MountTarget<ComponentRef>, CapabilityFailure> {
        self.recipient.check()?;
        match self.publication.inner.live(&self.recipient.instance)? {
            Behavior::Presentation(component) => Ok(clay_surface::MountTarget {
                component: *component,
                props: self.props(),
            }),
            Behavior::Call(_) => unreachable!("redeemed under the presentation contract"),
        }
    }
    pub fn is_revoked(&self) -> bool {
        self.publication.is_revoked()
    }

    /// An owned wait for [`Self::is_revoked`], so a host import can await it while the store
    /// (and the guest's own handle to this proxy) move on.
    pub fn revocation(&self) -> Revocation {
        Revocation {
            publication: self.publication.clone(),
            changes: self.changes.clone(),
        }
    }
}

/// Waits for a presentation proxy's provider incarnation to end. The supervisor records the end
/// as a status tick right after revoking the publication, so a lazy proxy is woken by the tick
/// and then re-checks revocation (level-triggered: a restart that races the wait cannot hide
/// the end). A proxy of a live publication has no tick source, so it never completes.
pub struct Revocation {
    publication: CapabilityPublication,
    changes: Option<tokio::sync::watch::Receiver<u64>>,
}

impl Revocation {
    pub async fn wait(mut self) {
        while !self.publication.is_revoked() {
            match self.changes.as_mut() {
                Some(changes) => {
                    if changes.changed().await.is_err() {
                        std::future::pending().await
                    }
                }
                None => std::future::pending().await,
            }
        }
    }
}

impl Drop for PresentationComponent {
    fn drop(&mut self) {
        let mut counts = self.recipient.counts.lock().unwrap();
        counts.proxies = counts.proxies.checked_sub(1).unwrap();
    }
}

#[cfg(test)]
mod lazy_tests;
#[cfg(test)]
mod tests;
