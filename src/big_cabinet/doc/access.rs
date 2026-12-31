//! Who may read, write, and create documents.
//!
//! DocsRepo does not know what a drawer is. It asks a [`DocAccess`] policy, owned above
//! it, whether an actor may act on a document, and how a document is founded in the drawer it is
//! created in.
//! Containment — "doc X is in drawer D, so write on D covers X" — is the policy's decision, because
//! the policy is the one that named D.
//!
//! [`LedgerAccess`] is the policy this crate ships: standing grants in the local domain ledger on
//! objects DocsRepo names itself (`read document <id>`, `write document <id>`,
//! `create document in <drawer>`). It is a complete policy for an embedding without drawers and
//! for tests, not a stand-in.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::DocEdit;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use service_client_core_rs::transport::Client;
use service_utils_rs::ClientError;
use service_utils_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use sqlite_rs::Database;
use sqlite_rs::SqlError;

use crate::authority::DomainAuthority;
use crate::authority::Holder;
use crate::doc::DocsService;
use crate::grants::GrantError;
use crate::grants::Grants;
use crate::hive::DocHandle;
use crate::index::datum_set::DatumSetStore;

pub type AccessFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, AccessError>> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessRequest<'a> {
    Read(&'a DocId),
    Write(&'a DocId),
    Create(DrawerId),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    #[error("access policy is unavailable: {0}")]
    Unavailable(String),
    #[error("access policy refused: {0}")]
    Refused(String),
}

/// How a document created in a drawer is founded: the drawer's node is its one root, and the
/// drawer's root roster lists it. Both commit in the plan that founds it
/// ([`found`](super::create::found)), so a document is never owned by a drawer that doesn't list it.
pub struct Creation {
    /// This node's seat in the drawer, which signs the founding and the listing.
    pub(crate) individual: IndividualId,
    pub(crate) root: Identifier,
    pub(crate) roster: DocId,
    pub(crate) handle: DocHandle,
    pub(crate) listing: DocEdit<(), SqlError>,
    /// Where the listing is projected in the same transaction, so that whoever is told of the
    /// document finds it in the drawer.
    pub(crate) index: Arc<DatumSetStore>,
}

pub trait DocAccess: Send + Sync + 'static {
    fn prove<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>>;

    /// Whether `holder` may perform `request`.
    fn check<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool>;

    /// How `document`, reserved and not founded yet, comes to be in `drawer`, or a refusal when it may
    /// not be created there. Asked on every create even for a scoped handle, because curation can
    /// lapse independently of the handle. `None` for a policy with no drawers: the document is then
    /// rooted in the individual that founds it.
    fn creation<'a>(
        &'a self,
        context: &'a RequestContext,
        actor: Option<Uuid7>,
        drawer: DrawerId,
        document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>>;

    /// Whether a write through `drawer` may change `doc`: this node's realm device in the drawer
    /// stands at Edit over the doc in the authority graph. The drawer's listing is membership,
    /// not authority, and is not consulted. A policy with no drawers has nothing to refuse.
    fn writes_in<'a>(&'a self, _doc: &'a DocId, _drawer: DrawerId) -> AccessFuture<'a, bool> {
        Box::pin(async { Ok(true) })
    }

    /// Every document in `drawer_id` that `holder` may read (`Read` or stronger) through that
    /// drawer, or `Ok(None)` when `holder` does not hold at least `Read` on `drawer_id`.
    fn readable_in_drawer<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        _drawer_id: &'a DocId,
    ) -> AccessFuture<'a, Option<BTreeSet<DocId>>> {
        Box::pin(async {
            Err(AccessError::Refused(
                "drawers are not configured on this repository".into(),
            ))
        })
    }

    /// Resolves the documents reachable through `drawers`. When `drawer_steward` is true, the
    /// policy instead considers every current drawer at the caller's actual standing. `needed`
    /// lets it include real drawer roots for reads without making those roots writable.
    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        _drawers: &'a BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>,
        _drawer_steward: bool,
        _documents: Option<&'a BTreeSet<DocId>>,
        _needed: big_cabinet_core::drawer::DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>> {
        Box::pin(async {
            Err(AccessError::Refused(
                "drawers are not configured on this repository".into(),
            ))
        })
    }

    /// A watch receiver that ticks whenever drawer membership or standing grants change, or `None`
    /// when the policy has no drawer membership changes to report.
    fn subscribe_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
}

pub struct LedgerAccess {
    pub grants: Arc<Grants>,
}

impl LedgerAccess {
    pub async fn open(
        sql: Database,
        authority: Client<AuthorityProtocol>,
        namespace: Namespace,
    ) -> Result<Self, AccessError> {
        Ok(Self {
            grants: Arc::new(
                Grants::open(sql, authority, namespace)
                    .await
                    .map_err(ledger_error)?,
            ),
        })
    }

    pub fn object(request: AccessRequest<'_>) -> String {
        match request {
            AccessRequest::Read(document) => format!("read document {document}"),
            AccessRequest::Write(document) => format!("write document {document}"),
            AccessRequest::Create(drawer) => format!("create document in {drawer}"),
        }
    }
}

fn ledger_error(error: GrantError) -> AccessError {
    match error {
        GrantError::Storage(error) => AccessError::Unavailable(error.to_string()),
        GrantError::Authority(ClientError::Method(error)) => {
            AccessError::Refused(error.to_string())
        }
        GrantError::Authority(ClientError::Transport { message, .. }) => {
            AccessError::Unavailable(message)
        }
    }
}

impl DocAccess for LedgerAccess {
    fn prove<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>> {
        Box::pin(async move {
            // Standing grants name actors, and the operator holds none: its authority is the
            // drawers' (see `Holder`), which this policy does not have.
            let Holder::Actor(actor) = holder else {
                return Err(AccessError::Refused("document scope is not granted".into()));
            };
            if scope.drawer_steward || !scope.drawers.is_empty() {
                return Err(AccessError::Refused(
                    "drawers are not configured on this repository".into(),
                ));
            }
            let write_docs: BTreeSet<_> = scope.write.keys().cloned().collect();
            let objects: Vec<_> = scope
                .read
                .keys()
                .chain(write_docs.iter())
                .map(|document| Self::object(AccessRequest::Read(document)))
                .chain(
                    scope
                        .write
                        .keys()
                        .map(|document| Self::object(AccessRequest::Write(document))),
                )
                .chain(
                    scope
                        .create
                        .iter()
                        .map(|drawer| Self::object(AccessRequest::Create(*drawer))),
                )
                .collect();
            let proofs = self
                .grants
                .matching(context, actor, &objects)
                .await
                .map_err(ledger_error)?;
            let mut dependencies = Vec::new();
            for proof in proofs {
                if !proof.rights.contains(Rights::USE) {
                    return Err(AccessError::Refused("document scope is not granted".into()));
                }
                dependencies.extend(proof.dependencies);
            }
            dependencies.sort_unstable_by_key(|capability| *capability.as_bytes());
            dependencies.dedup();
            Ok(dependencies)
        })
    }

    fn check<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool> {
        Box::pin(async move {
            let Holder::Actor(actor) = holder else {
                return Ok(false);
            };
            let proof = self
                .grants
                .matching(context, actor, &[Self::object(request)])
                .await
                .map_err(ledger_error)?
                .pop()
                .expect("one requested object has one grant proof");
            Ok(proof.rights.contains(Rights::USE))
        })
    }

    /// The grants precede the document. A crash between the two leaves grants on an id that names
    /// nothing, never a document its creator can't read.
    fn creation<'a>(
        &'a self,
        context: &'a RequestContext,
        actor: Option<Uuid7>,
        _drawer: DrawerId,
        document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>> {
        Box::pin(async move {
            let Some(actor) = actor else {
                return Ok(None);
            };
            for request in [
                AccessRequest::Read(document),
                AccessRequest::Write(document),
            ] {
                self.grants
                    .grant(context, actor, Self::object(request), Rights::USE, None)
                    .await
                    .map_err(ledger_error)?;
            }
            Ok(None)
        })
    }
}

impl DocsService {
    /// Refuse a write through `drawer` unless the handle reaches the drawer at write level (or holds
    /// the doc-addressed write grant) and the policy allows it ([`DocAccess::writes_in`]).
    pub(super) async fn authorize_drawer_write(
        &self,
        authority: &DomainAuthority<big_cabinet_core::doc::DocScope>,
        doc: &DocId,
        drawer: DrawerId,
    ) -> Result<(), DocsError> {
        if let DomainAuthority::Scoped(scope) = authority {
            let reaches = scope.drawer_steward
                || scope
                    .drawers
                    .get(&DocId::new(drawer.node().0))
                    .is_some_and(|reach| {
                        reach.access >= big_cabinet_core::drawer::DrawerAccess::Write
                    });
            if !reaches && !scope.write.contains_key(doc) {
                return Err(DocsError::Denied);
            }
        }
        if self
            .access
            .writes_in(doc, drawer)
            .await
            .map_err(super::access_error)?
        {
            Ok(())
        } else {
            Err(DocsError::Denied)
        }
    }

    async fn mint_capability(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        request: MintDocCapability,
    ) -> Result<big_cabinet_core::authority::Capability, DocsError> {
        // A body `capability` is a scoped handle, so the `Scoped` arm below is what bounds the
        // new scope: each drawer's reach (access and kinds) and each document must be covered by
        // the parent's own, which is the same rule as for a scoped credential.
        let caller = self
            .capabilities
            .minter::<big_cabinet_core::doc::DocScope>(context, metadata, request.capability)
            .await
            .map_err(super::authority_error)?;
        if !caller.rights.contains(Rights::NARROW) || !request.rights.is_subset_of(caller.rights) {
            return Err(DocsError::Denied);
        }
        // The scope is client-supplied and the Identity path hands it to the access policy
        // without a per-document `authorize`, so its ids are checked once here.
        request.scope.ensure_doc_ids()?;
        let dependencies = match &caller.authority {
            DomainAuthority::Operator | DomainAuthority::Identity(_) => self
                .access
                .prove(
                    context,
                    caller.authority.holder().expect("not a scoped authority"),
                    &request.scope,
                )
                .await
                .map_err(super::access_error)?,
            DomainAuthority::Scoped(scope) => {
                if request.scope.drawer_steward && !scope.drawer_steward {
                    return Err(DocsError::Denied);
                }
                let write_docs: BTreeSet<_> = request.scope.write.keys().cloned().collect();
                for doc in &write_docs {
                    self.authorize(context, &caller.authority, AccessRequest::Read(doc))
                        .await?;
                }
                // A document the caller reaches through a drawer is held at every kind, so
                // the kinds a narrower handle names are checked against what the caller
                // holds of it, not against the documents its scope lists.
                for (doc, requested) in &request.scope.read {
                    let held = self.authorize_read(context, &caller.authority, doc).await?;
                    if !held.covers(requested) {
                        return Err(DocsError::Denied);
                    }
                }
                for (doc, requested) in &request.scope.write {
                    let held = self
                        .authorize_write(context, &caller.authority, doc)
                        .await?;
                    if !held.covers(requested) {
                        return Err(DocsError::Denied);
                    }
                }
                for drawer in &request.scope.create {
                    self.authorize(context, &caller.authority, AccessRequest::Create(*drawer))
                        .await?;
                    // A bare create grant admits every kind, even if the parent reached
                    // this drawer with a narrower write ceiling.
                    Self::require_all(Self::create_kinds(&caller.authority, *drawer))?;
                }
                for (drawer, needed) in &request.scope.drawers {
                    // Access and kinds are both held: a minted reach never widens either.
                    if !scope.drawer_steward
                        && !scope
                            .drawers
                            .get(drawer)
                            .is_some_and(|held| held.covers(needed))
                    {
                        return Err(DocsError::Denied);
                    }
                }
                Vec::new()
            }
        };
        self.capabilities
            .mint(
                context,
                &caller,
                request.subject,
                request.scope,
                request.rights,
                dependencies,
            )
            .await
            .map_err(super::authority_error)
    }
}

impl service_utils_rs::Handler<MintDocCapability> for DocsService {
    async fn call(
        &self,
        request: service_utils_rs::Envelope<MintDocCapability>,
    ) -> Result<
        service_utils_rs::ResponseEnvelope<big_cabinet_core::authority::Capability>,
        DocsError,
    > {
        Ok(self
            .mint_capability(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
