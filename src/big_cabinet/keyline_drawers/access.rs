//! The document access policy on Keyline ([`DocAccess`]): whether the acting individual may read,
//! write or create a document is a question of its standing in the authority graph, asked of
//! Keyline directly, and placing a created document in a drawer is supplying it into the drawer.
//!
//! Every holder acts as an individual of the hive ([`Acting::for_holder`](crate::hive::Acting)), one
//! today. A drawer is named in a placement (`drawer <id>`) or a scope's `drawers` by its id, the
//! Drawer node's key, which is 32 bytes like a doc id and written the same way.
//!
//! A document created through the docs service is founded by the individual and then **placed**:
//! supplied into the drawer's Shared role, so it is a shared doc of the drawer even though the
//! drawer's member created it. A doc created by [`KeylineDrawers::add_doc`] without a doc is rooted
//! in the drawer's node (owned); making the docs service root it there takes a founding hook the
//! docs service does not have yet.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_utils_rs::RequestContext;

use super::host::KeylineDrawers;
use crate::authority::Holder;
use crate::doc::access::AccessError;
use crate::doc::access::AccessFuture;
use crate::doc::access::AccessRequest;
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

/// The drawer a placement names: `drawer <id>`.
pub(super) fn placement_drawer(placement: &str) -> Option<DrawerId> {
    let id: DocId = placement.strip_prefix("drawer ")?.parse().ok()?;
    Some(DrawerId::new(GroupKey(id.to_bytes32().ok()?)))
}

fn drawer_of(id: &DocId) -> Result<DrawerId, AccessError> {
    id.to_bytes32()
        .map(|bytes| DrawerId::new(GroupKey(bytes)))
        .map_err(|_| AccessError::Refused("not a drawer id".into()))
}

/// What an individual's standing in a drawer lets it do, in the old access vocabulary.
fn access_of(standing: Standing) -> Option<DrawerAccess> {
    match standing {
        Standing::Owner => Some(DrawerAccess::Admin),
        Standing::Member {
            level: MemberLevel::Edit,
        } => Some(DrawerAccess::Write),
        Standing::Member {
            level: MemberLevel::Read,
        } => Some(DrawerAccess::Read),
        Standing::Lapsed { .. } => None,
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
        let node = Identifier::from_bytes(
            doc.to_bytes32()
                .map_err(|_| AccessError::Refused("not a document id".into()))?,
        )
        .map_err(|_| AccessError::Refused("not a document id".into()))?;
        Ok(self.hive.standing(node, &[Identifier::from(who)]).await[0])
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
            if !scope.create.is_empty() || !scope.drawers.is_empty() {
                self.catch_up().await?;
            }
            for placement in &scope.create {
                let drawer = placement_drawer(placement)
                    .ok_or_else(|| AccessError::Refused("invalid drawer placement".into()))?;
                if self.in_drawer(drawer).await? < Some(DrawerAccess::Write) {
                    return Err(AccessError::Refused("insufficient placement access".into()));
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
            if matches!(request, AccessRequest::Create { .. }) {
                self.catch_up().await?;
            }
            Ok(match request {
                AccessRequest::Read(doc) => self.over_doc(doc).await? >= Some(Power::Read),
                AccessRequest::Write(doc) => self.over_doc(doc).await? >= Some(Power::Edit),
                AccessRequest::Create { placement } => match placement_drawer(placement) {
                    Some(drawer) => self.in_drawer(drawer).await? >= Some(DrawerAccess::Write),
                    None => false,
                },
            })
        })
    }

    /// Supply the created document into the drawer the placement names. Idempotent: a document the
    /// drawer's listing already holds is not supplied again.
    fn place<'a>(
        &'a self,
        _context: &'a RequestContext,
        _actor: Option<Uuid7>,
        document: &'a DocId,
        placement: &'a str,
    ) -> AccessFuture<'a, ()> {
        Box::pin(async move {
            let Some(drawer) = placement_drawer(placement) else {
                return Err(AccessError::Refused("invalid drawer placement".into()));
            };
            let reference = self
                .drawers
                .reference_of(drawer)
                .await
                .map_err(unavailable)?;
            let held = self
                .drawers
                .listing()
                .entries(drawer)
                .await
                .map_err(unavailable)?
                .iter()
                .any(|entry| entry.doc == *document);
            if !held {
                self.drawers
                    .add_doc(AddDoc {
                        drawer: reference,
                        doc: Some(document.clone()),
                    })
                    .await
                    .map_err(unavailable)?;
            }
            Ok(())
        })
    }

    fn writes_in<'a>(&'a self, doc: &'a DocId, drawer: DrawerId) -> AccessFuture<'a, bool> {
        Box::pin(async move {
            // Authorization must account for certificates already held locally, even if the
            // background listing worker has not projected them yet.
            let listing = self.drawers.listing();
            listing.catch_up().await.map_err(unavailable)?;
            if self.in_drawer(drawer).await? < Some(DrawerAccess::Write) {
                return Ok(false);
            }
            // the drawer lists the doc, or its descriptor names it as an inventory
            Ok(listing.is_listed(drawer, doc).await.map_err(unavailable)?
                || listing.inventory_drawer(doc).await.map_err(unavailable)? == Some(drawer))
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
            self.drawers
                .listing()
                .catch_up()
                .await
                .map_err(unavailable)?;
            Ok(Some(
                self.drawers
                    .listing()
                    .entries(drawer)
                    .await
                    .map_err(unavailable)?
                    .into_iter()
                    .filter(|entry| entry.state != EntryState::Delisted)
                    .map(|entry| entry.doc)
                    .collect(),
            ))
        })
    }

    fn catch_up<'a>(&'a self) -> AccessFuture<'a, ()> {
        Box::pin(async move { self.drawers.listing().catch_up().await.map_err(unavailable) })
    }

    fn subscribe_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.drawers.listing().subscribe())
    }

    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        drawers: &'a BTreeMap<DocId, DrawerAccess>,
        documents: Option<&'a BTreeSet<DocId>>,
    ) -> AccessFuture<'a, BTreeMap<DocId, DrawerAccess>> {
        Box::pin(async move {
            // A poll page that filters its events by this answer drops what the listing has not caught
            // up to, and the cursor moves on: the listing is read up to date, as `readable_in_drawer` does.
            self.drawers
                .listing()
                .catch_up()
                .await
                .map_err(unavailable)?;
            let mut docs: BTreeMap<DocId, DrawerAccess> = BTreeMap::new();
            for (drawer_id, asked) in drawers {
                let drawer = drawer_of(drawer_id)?;
                let Some(held) = self.in_drawer(drawer).await? else {
                    continue;
                };
                let level = held.min(*asked);
                for entry in self
                    .drawers
                    .listing()
                    .entries(drawer)
                    .await
                    .map_err(unavailable)?
                {
                    if entry.state == EntryState::Delisted
                        || documents.is_some_and(|only| !only.contains(&entry.doc))
                    {
                        continue;
                    }
                    let best = docs.entry(entry.doc).or_insert(level);
                    *best = (*best).max(level);
                }
            }
            Ok(docs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::test_hive::NODE;
    use crate::keyline_drawers::test_hive::node;
    use big_hive::NewDoc;

    #[tokio::test(flavor = "multi_thread")]
    async fn standing_in_the_graph_decides_access_and_placement_supplies_into_the_drawer() {
        let test = node(1).await;
        let (hive, db) = (test.hive, test.db);
        let drawers = Arc::new(
            KeylineDrawers::open(
                &hive,
                db.clone(),
                crate::keyline_drawers::test_hive::index(&db).await,
                test.secrets,
                NODE,
                Arc::new(crate::keyline_drawers::invites::NoopInviteNetwork),
            )
            .await
            .unwrap(),
        );
        let reference = drawers
            .create(big_cabinet_core::drawer::node::DocKind::everything(), false)
            .await
            .unwrap();
        // the node's docs are founded by its realm's device in the drawer
        let device = drawers.realm(reference.drawer).await.unwrap().device;
        let access = KeylineAccess::new(
            Arc::clone(&hive),
            Acting::node(device),
            Arc::clone(&drawers),
        );
        let placement = format!("drawer {}", DocId::new(reference.drawer.node().0));
        let context = RequestContext::root();

        // the node's realm owns the drawer, so it may create in it; a bad placement is refused
        assert!(
            access
                .check(
                    &context,
                    Holder::Operator,
                    AccessRequest::Create {
                        placement: &placement
                    }
                )
                .await
                .unwrap()
        );
        assert!(
            !access
                .check(
                    &context,
                    Holder::Operator,
                    AccessRequest::Create {
                        placement: "elsewhere"
                    }
                )
                .await
                .unwrap()
        );

        // a doc the individual founds is placed by supplying it into the drawer, and then listed
        let created = hive.create_doc(device, NewDoc::default()).await.unwrap();
        let doc = crate::hive::doc_id(created);
        assert!(
            access
                .check(&context, Holder::Operator, AccessRequest::Write(&doc))
                .await
                .unwrap()
        );
        access
            .place(&context, None, &doc, &placement)
            .await
            .unwrap();
        access
            .place(&context, None, &doc, &placement)
            .await
            .unwrap();
        let readable = access
            .readable_in_drawer(
                &context,
                Holder::Operator,
                &DocId::new(reference.drawer.node().0),
            )
            .await
            .unwrap()
            .expect("the owner reads the drawer");
        assert_eq!(readable, BTreeSet::from([doc.clone()]));

        // Commit graph changes directly, without the host's listing fence or a worker. A local
        // write authorization must see both the new listing and its later withdrawal.
        let pending = hive.create_doc(device, NewDoc::default()).await.unwrap();
        let pending_id = crate::hive::doc_id(pending);
        let open = drawers.get(reference.clone()).await.unwrap();
        let mut changes = access.subscribe_changes().unwrap();
        open.supply(pending, device).await.unwrap();
        assert!(
            drawers
                .listing()
                .drawers_listing(&pending_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            access
                .writes_in(&pending_id, reference.drawer)
                .await
                .unwrap()
        );
        assert_eq!(
            crate::hive::DocRealms::for_listed(drawers.as_ref(), &pending_id).await,
            Some(device)
        );
        assert!(changes.has_changed().unwrap());
        changes.borrow_and_update();
        open.delist(pending).await.unwrap();
        assert!(
            drawers
                .listing()
                .drawers_listing(&pending_id)
                .await
                .unwrap()
                .contains(&reference.drawer)
        );
        assert!(
            !access
                .writes_in(&pending_id, reference.drawer)
                .await
                .unwrap()
        );
        assert_eq!(
            crate::hive::DocRealms::for_listed(drawers.as_ref(), &pending_id).await,
            None
        );
        assert!(changes.has_changed().unwrap());
        drop(open);

        // a doc held for others is not its to write: no individual of this node has standing on a
        // doc founded in another node's hive (the people of one test hive are all local)
        let (elsewhere, strangers) = crate::keyline_drawers::test_hive::people(1).await;
        let other = elsewhere
            .create_doc(strangers[0].device, NewDoc::default())
            .await
            .unwrap();
        assert!(
            !access
                .check(
                    &context,
                    Holder::Operator,
                    AccessRequest::Write(&crate::hive::doc_id(other))
                )
                .await
                .unwrap()
        );
        drop((access, drawers));
        hive.shutdown().await;
    }
}
