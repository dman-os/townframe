//! The document access policy on Keyline ([`DocAccess`]): whether the acting individual may read,
//! write or create a document is a question of its standing in the authority graph, asked of
//! Keyline directly.
//!
//! What a drawer lists says which documents a request that names the drawer is about, and never what
//! may be done with one: that is the standing of this node's realm in the drawer over the document,
//! so a document listed without being shared is not reached.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_utils_rs::RequestContext;

use super::found::founded_under;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::host::repository;
use super::members::DrawerError;
use super::members::OpenDrawer;
use crate::authority::Holder;
use crate::doc::access::AccessError;
use crate::doc::access::AccessFuture;
use crate::doc::access::AccessRequest;
use crate::doc::access::Creation;
use crate::doc::access::DocAccess;
use crate::hive::Acting;
use crate::hive::Hive;

pub struct KeylineAccess {
    hive: Arc<Hive>,
    acting: Acting,
    drawers: Arc<KeylineDrawers>,
}

fn unavailable(error: impl std::fmt::Display) -> AccessError {
    AccessError::Unavailable(error.to_string())
}

fn drawer_of(id: &DocId) -> Result<DrawerId, AccessError> {
    DrawerId::of(id).ok_or_else(|| AccessError::Refused("not a drawer id".into()))
}

/// The keyline node a doc id names.
fn doc_node(doc: &DocId) -> Result<Identifier, AccessError> {
    Identifier::from_bytes(
        doc.to_bytes32()
            .map_err(|_| AccessError::Refused("not a document id".into()))?,
    )
    .map_err(|_| AccessError::Refused("not a document id".into()))
}

/// What an individual's standing in a drawer lets it do, in the vocabulary of a document scope.
pub(super) fn access_of(standing: Standing) -> Option<DrawerAccess> {
    match standing {
        Standing::Owner => Some(DrawerAccess::Admin),
        Standing::Member {
            level: MemberLevel::Edit,
        } => Some(DrawerAccess::Write),
        Standing::Member {
            level: MemberLevel::Read,
        } => Some(DrawerAccess::Read),
        Standing::Relay => Some(DrawerAccess::Relay),
        Standing::Lapsed => None,
    }
}

impl KeylineAccess {
    pub fn new(hive: Arc<Hive>, acting: Acting, drawers: Arc<KeylineDrawers>) -> Self {
        Self {
            hive,
            acting,
            drawers,
        }
    }

    /// The power the individual that acts on a document (the realm device of the drawer that lists
    /// it) holds over it now.
    async fn over_doc(&self, doc: &DocId) -> Result<Option<Power>, AccessError> {
        // no local individual reads the doc: it holds no power over it
        let Some(who) = self.acting.for_doc(&self.hive, doc).await else {
            return Ok(None);
        };
        Ok(self
            .hive
            .standing(doc_node(doc)?, &[Identifier::from(who)])
            .await[0])
    }

    /// The drawer, if this node's seat there may add documents to it.
    async fn curator(&self, drawer: DrawerId) -> Result<Option<OpenDrawer>, AccessError> {
        if self.in_drawer(drawer).await? < Some(DrawerAccess::Write) {
            return Ok(None);
        }
        let open = match self.drawers.open_drawer(drawer).await {
            Ok(open) => open,
            Err(HostError::Drawer(DrawerError::Denied { .. })) => return Ok(None),
            Err(error) => return Err(unavailable(error)),
        };
        match open.is_curator().await {
            Ok(true) => Ok(Some(open)),
            Ok(false) | Err(DrawerError::Denied { .. }) => Ok(None),
            Err(error) => Err(unavailable(error)),
        }
    }

    /// What this node's realm in the drawer lets it do: the standing of the realm's group.
    async fn in_drawer(&self, drawer: DrawerId) -> Result<Option<DrawerAccess>, AccessError> {
        self.drawers
            .standing_in(drawer)
            .await
            .map(|standing| standing.and_then(access_of))
            .map_err(unavailable)
    }
}

/// What a drawer entry gives whoever may use the drawer, when the seat there holds `power` over it.
pub(super) fn access_at(power: Option<Power>) -> Option<DrawerAccess> {
    match power? {
        Power::Relay => None,
        Power::Read => Some(DrawerAccess::Read),
        Power::Edit | Power::Admin => Some(DrawerAccess::Write),
    }
}

impl KeylineDrawers {
    /// What this node may do with each document `drawer` lists: at most `ceiling`, and no more than
    /// the realm device there holds over the document itself. One it can't read is left out, and so
    /// is one the drawer keeps about itself ([`founded_under`]): the seat reaches those as a member or
    /// a manager, whatever a roster says.
    pub(super) async fn reached(
        &self,
        drawer: DrawerId,
        ceiling: DrawerAccess,
        documents: Option<&BTreeSet<DocId>>,
    ) -> Result<Vec<(DocId, DrawerAccess)>, HostError> {
        let index = self.datum_set();
        let listed = match documents {
            Some(only) => index.listed_among(drawer, only).await,
            None => index.listed(drawer).await,
        }
        .map_err(repository)?;
        if listed.is_empty() {
            return Ok(Vec::new());
        }
        let device = Identifier::from(self.realm(drawer).await?.device);
        let Some(owners) = self.owners_of(drawer).await? else {
            return Ok(Vec::new());
        };
        // A name in a roster need not be a document's.
        let (docs, nodes): (Vec<_>, Vec<_>) = listed
            .into_iter()
            .filter_map(|doc| {
                let node = doc_node(&doc).ok()?;
                Some((doc, node))
            })
            .unzip();
        let asks: Vec<_> = nodes.iter().map(|node| (device, *node)).collect();
        let held = self.hive().standing_over(&asks).await;
        let about = self.hive().delegations_about(&nodes).await;
        Ok(docs
            .into_iter()
            .zip(nodes)
            .zip(held)
            .filter(|((_, node), _)| !founded_under(&about[node], owners))
            .filter_map(|((doc, _), power)| Some((doc, access_at(power)?.min(ceiling))))
            .collect())
    }
}

impl DocAccess for KeylineAccess {
    /// Check the scope against the graph. Keyline is the truth about standing, so there are no
    /// capability proofs to depend on.
    fn prove<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>> {
        Box::pin(async move {
            for (doc, needed) in scope
                .read
                .keys()
                .map(|doc| (doc, Power::Read))
                .chain(scope.write.keys().map(|doc| (doc, Power::Edit)))
            {
                if self.over_doc(doc).await? < Some(needed) {
                    return Err(AccessError::Refused("insufficient document access".into()));
                }
            }
            for drawer in &scope.create {
                if self.curator(*drawer).await?.is_none() {
                    return Err(AccessError::Refused("not a curator of the drawer".into()));
                }
            }
            for (drawer, reach) in &scope.drawers {
                if self.in_drawer(drawer_of(drawer)?).await? < Some(reach.access) {
                    return Err(AccessError::Refused("insufficient drawer access".into()));
                }
            }
            Ok(Vec::new())
        })
    }

    fn check<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool> {
        Box::pin(async move {
            Ok(match request {
                AccessRequest::Read(doc) => self.over_doc(doc).await? >= Some(Power::Read),
                AccessRequest::Write(doc) => self.over_doc(doc).await? >= Some(Power::Edit),
                AccessRequest::Create(drawer) => self.curator(drawer).await?.is_some(),
            })
        })
    }

    fn creation<'a>(
        &'a self,
        _context: &'a RequestContext,
        _actor: Option<Uuid7>,
        drawer: DrawerId,
        document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>> {
        Box::pin(async move {
            let open = self
                .curator(drawer)
                .await?
                .ok_or_else(|| AccessError::Refused("not a curator of the drawer".into()))?;
            self.drawers
                .creation(&open, document)
                .await
                .map(Some)
                .map_err(unavailable)
        })
    }

    fn writes_in<'a>(&'a self, doc: &'a DocId, drawer: DrawerId) -> AccessFuture<'a, bool> {
        Box::pin(async move {
            // A write through the drawer is signed by this node's realm device there
            // ([`crate::hive::Acting::for_drawer`]), so the authority question is that device's
            // standing over the doc, asked of keyline directly. The listing is drawer
            // membership, not authority: listing or removing a doc grants or revokes no
            // one's access, and a device may hold Edit through delegations the drawer knows
            // nothing about (it founded the doc, or was granted it elsewhere).
            let Some(realm) = self
                .drawers
                .realms()
                .get(drawer)
                .await
                .map_err(unavailable)?
            else {
                return Ok(false);
            };
            Ok(self
                .hive
                .standing(doc_node(doc)?, &[Identifier::from(realm.device)])
                .await[0]
                >= Some(Power::Edit))
        })
    }

    fn readable_in_drawer<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        drawer_id: &'a DocId,
    ) -> AccessFuture<'a, Option<BTreeSet<DocId>>> {
        Box::pin(async move {
            let drawer = drawer_of(drawer_id)?;
            if self.in_drawer(drawer).await? < Some(DrawerAccess::Read) {
                return Ok(None);
            }
            Ok(Some(
                self.drawers
                    .reached(drawer, DrawerAccess::Read, None)
                    .await
                    .map_err(unavailable)?
                    .into_iter()
                    .map(|(doc, _)| doc)
                    .collect(),
            ))
        })
    }

    fn subscribe_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.drawers.datum_set().subscribe_changes())
    }

    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        drawers: &'a BTreeMap<DocId, DrawerAccess>,
        drawer_steward: bool,
        documents: Option<&'a BTreeSet<DocId>>,
        needed: DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, DrawerAccess>> {
        Box::pin(async move {
            let every_drawer;
            let drawers = if drawer_steward {
                every_drawer = self
                    .drawers
                    .held_drawers()
                    .await
                    .map_err(unavailable)?
                    .into_iter()
                    .map(|held| (held.doc(), DrawerAccess::Admin))
                    .collect::<BTreeMap<_, _>>();
                &every_drawer
            } else {
                drawers
            };
            let mut docs: BTreeMap<DocId, DrawerAccess> = BTreeMap::new();
            for (drawer_id, asked) in drawers {
                let drawer = drawer_of(drawer_id)?;
                let Some(held) = self.in_drawer(drawer).await? else {
                    continue;
                };
                let level = held.min(*asked);
                if level < DrawerAccess::Read {
                    continue;
                }
                if needed == DrawerAccess::Read
                    && documents.is_none_or(|only| only.contains(drawer_id))
                {
                    // Whoever reads a drawer reads its descriptor, which is what the drawer's id names.
                    // The drawer doesn't list it, and writing it is an owner's act that no handle on
                    // the drawer covers.
                    docs.insert(drawer_id.clone(), DrawerAccess::Read);
                }
                for (doc, level) in self
                    .drawers
                    .reached(drawer, level, documents)
                    .await
                    .map_err(unavailable)?
                {
                    let best = docs.entry(doc).or_insert(level);
                    *best = (*best).max(level);
                }
            }
            Ok(docs)
        })
    }
}

/// A drawer whose local realm is an editor. The independent owner can grant or revoke
/// curation without changing that write standing during a hosted docs test.
#[cfg(test)]
pub(crate) async fn editor_fixture() -> (Arc<Hive>, Acting, Arc<KeylineDrawers>, OpenDrawer) {
    use super::found::NewDrawer;
    use super::found::Reserved;
    use super::found::found_drawer;
    use super::test_hive;
    let test = test_hive::node(1).await;
    let hive = test.hive;
    let reserved = Reserved::new(&hive);
    let founder = test.people[0].founder(&reserved);
    let founded = found_drawer(
        &hive,
        reserved,
        &founder,
        NewDrawer {
            realm_default: false,
            accepts: big_cabinet_core::drawer::node::DocKind::everything(),
        },
        super::descriptor_doc::stage,
    )
    .await
    .unwrap();
    let owner = OpenDrawer::open(&hive, founder).await.unwrap();
    let drawers = Arc::new(
        KeylineDrawers::open(
            &hive,
            test.db.clone(),
            test_hive::index(&test.db).await,
            test.secrets,
            test_hive::NODE,
            Arc::new(super::invites::NoopInviteNetwork),
        )
        .await
        .unwrap(),
    );
    let admission = drawers.prepare_admission(founded.drawer).await.unwrap();
    owner
        .admit(
            Identifier::from_bytes(admission.group.0).unwrap(),
            big_cabinet_core::invite::KnownInviteGrantRole::MemberEdit,
        )
        .await
        .unwrap();
    drawers.follow_admitted().await.unwrap();
    let acting = Acting::node(test.people[0].device);
    acting.bind(Arc::<KeylineDrawers>::clone(&drawers));
    (hive, acting, drawers, owner)
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
