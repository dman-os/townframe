//! The document access policy on Keyline ([`DocAccess`]): whether the acting individual may read,
//! write or create a document is a question of its standing in the authority graph, asked of
//! Keyline directly.
//!
//! Both `drawer <id>` and `owned <id>` name the Drawer node's key written as a document id.
//! A shared creation is rooted in the realm device and supplied into Shared. An owned creation
//! is rooted in the Drawer node from its first change; placement only adds a curator attestation.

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
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_utils_rs::RequestContext;

use super::host::KeylineDrawers;
use super::members::OpenDrawer;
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

fn target(placement: &str) -> Option<(EntryKind, DrawerId)> {
    let (kind, id) = crate::drawer::parse_placement(placement)?;
    Some((kind, drawer_of(&id).ok()?))
}

pub(super) fn placement_drawer(placement: &str) -> Option<DrawerId> {
    target(placement).map(|(_, drawer)| drawer)
}

fn drawer_of(id: &DocId) -> Result<DrawerId, AccessError> {
    id.to_bytes32()
        .map(|bytes| DrawerId::new(GroupKey(bytes)))
        .map_err(|_| AccessError::Refused("not a drawer id".into()))
}

/// The keyline node a doc id names.
fn doc_node(doc: &DocId) -> Result<Identifier, AccessError> {
    Identifier::from_bytes(
        doc.to_bytes32()
            .map_err(|_| AccessError::Refused("not a document id".into()))?,
    )
    .map_err(|_| AccessError::Refused("not a document id".into()))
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

    async fn curator(&self, drawer: DrawerId) -> Result<Option<OpenDrawer>, AccessError> {
        if self.in_drawer(drawer).await? < Some(DrawerAccess::Write) {
            return Ok(None);
        }
        let reference = self
            .drawers
            .reference_of(drawer)
            .await
            .map_err(unavailable)?;
        let open = self.drawers.get(reference).await.map_err(unavailable)?;
        Ok(open
            .is_curator()
            .await
            .map_err(unavailable)?
            .then_some(open))
    }

    async fn may_create(&self, placement: &str) -> Result<bool, AccessError> {
        match target(placement) {
            Some((EntryKind::Owned, drawer)) => Ok(self.curator(drawer).await?.is_some()),
            Some((EntryKind::Shared, drawer)) => {
                Ok(self.in_drawer(drawer).await? >= Some(DrawerAccess::Write))
            }
            None => Ok(false),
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
            if scope.drawer_steward || !scope.create.is_empty() || !scope.drawers.is_empty() {
                self.catch_up().await?;
            }
            for placement in &scope.create {
                if !self.may_create(placement).await? {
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
                AccessRequest::Create { placement } => self.may_create(placement).await?,
            })
        })
    }

    fn owned_founder<'a>(&'a self, drawer: &'a DocId) -> AccessFuture<'a, Option<IndividualId>> {
        Box::pin(async move {
            self.catch_up().await?;
            Ok(self
                .curator(drawer_of(drawer)?)
                .await?
                .map(|open| open.acting().device))
        })
    }

    /// Boot may replay after the graph commit but before the command was marked done. Catch the
    /// listing up first; a recorded placement (even one since delisted) is not performed twice.
    fn place<'a>(
        &'a self,
        _context: &'a RequestContext,
        _actor: Option<Uuid7>,
        document: &'a DocId,
        placement: &'a str,
    ) -> AccessFuture<'a, ()> {
        Box::pin(async move {
            let Some((kind, drawer)) = target(placement) else {
                return Err(AccessError::Refused("invalid drawer placement".into()));
            };
            self.catch_up().await?;
            let held = self
                .drawers
                .listing()
                .entry(drawer, document)
                .await
                .map_err(unavailable)?;
            if held.is_some() {
                return Ok(());
            }
            match kind {
                EntryKind::Shared => self
                    .drawers
                    .place_shared(AddDoc {
                        drawer: self
                            .drawers
                            .reference_of(drawer)
                            .await
                            .map_err(unavailable)?,
                        doc: document.clone(),
                    })
                    .await
                    .map_err(unavailable),
                EntryKind::Owned => {
                    let open = self.curator(drawer).await?.ok_or_else(|| {
                        AccessError::Refused("owned placement requires a curator".into())
                    })?;
                    let doc = crate::hive::document_id(document)
                        .map_err(|_| AccessError::Refused("not a document id".into()))?;
                    open.attest(doc).await.map_err(unavailable)?;
                    self.catch_up().await
                }
            }
        })
    }

    fn writes_in<'a>(&'a self, doc: &'a DocId, drawer: DrawerId) -> AccessFuture<'a, bool> {
        Box::pin(async move {
            // A write through the drawer is signed by this node's realm device there
            // ([`crate::hive::Acting::for_drawer`]), so the authority question is that device's
            // standing over the doc, asked of keyline directly. The listing is drawer
            // membership, not authority: supplying or delisting a doc grants or revokes no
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
        drawer_steward: bool,
        documents: Option<&'a BTreeSet<DocId>>,
        needed: DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, DrawerAccess>> {
        Box::pin(async move {
            // A poll page that filters its events by this answer drops what the listing has not caught
            // up to, and the cursor moves on: the listing is read up to date, as `readable_in_drawer` does.
            self.drawers
                .listing()
                .catch_up()
                .await
                .map_err(unavailable)?;
            let every_drawer;
            let drawers = if drawer_steward {
                every_drawer = self
                    .drawers
                    .list_drawers()
                    .await
                    .map_err(unavailable)?
                    .into_iter()
                    .map(|view| (DocId::new(view.drawer.drawer.node().0), DrawerAccess::Admin))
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
                let root = DocId::new(drawer.node().0);
                if needed == DrawerAccess::Read
                    && level >= DrawerAccess::Read
                    && documents.is_none_or(|only| only.contains(&root))
                {
                    // A root is not a listing member. Include it only when the drawer is real and
                    // readable, and never on a write reach.
                    docs.insert(root, level);
                }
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
    let owner = OpenDrawer::open(&hive, founder, founded.reference.clone())
        .await
        .unwrap();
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
    let admission = drawers.prepare_admission(founded.reference).await.unwrap();
    owner
        .add_member(
            Identifier::from_bytes(admission.group.0).unwrap(),
            MemberLevel::Edit,
        )
        .await
        .unwrap();
    drawers.follow_admitted().await.unwrap();
    let acting = Acting::node(test.people[0].device);
    acting.bind(Arc::<KeylineDrawers>::clone(&drawers));
    (hive, acting, drawers, owner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyline_drawers::test_hive::NODE;
    use crate::keyline_drawers::test_hive::node;
    use big_hive::NewDoc;

    #[tokio::test(flavor = "multi_thread")]
    async fn drawer_steward_scoped_docs_enumerate_drawers_and_read_only_real_roots() {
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
        let first = drawers
            .create(big_cabinet_core::drawer::node::DocKind::everything(), false)
            .await
            .unwrap();
        let second = drawers
            .create(big_cabinet_core::drawer::node::DocKind::everything(), false)
            .await
            .unwrap();
        let device = drawers.realm(first.drawer).await.unwrap().device;
        let access = KeylineAccess::new(
            Arc::clone(&hive),
            Acting::node(device),
            Arc::clone(&drawers),
        );
        let created = hive.create_doc(device, NewDoc::default()).await.unwrap();
        let member = crate::hive::doc_id(created);
        drawers
            .get(first.clone())
            .await
            .unwrap()
            .supply(created, device)
            .await
            .unwrap();
        access.catch_up().await.unwrap();
        let first_root = DocId::new(first.drawer.node().0);
        let second_root = DocId::new(second.drawer.node().0);
        let stranger = DocId::new([250; 32]);
        let candidates = BTreeSet::from([
            member.clone(),
            first_root.clone(),
            second_root.clone(),
            stranger,
        ]);
        let context = RequestContext::root();

        assert_eq!(
            access
                .scoped_docs(
                    &context,
                    &BTreeMap::new(),
                    true,
                    Some(&candidates),
                    DrawerAccess::Read,
                )
                .await
                .unwrap(),
            BTreeMap::from([
                (member.clone(), DrawerAccess::Admin),
                (first_root, DrawerAccess::Admin),
                (second_root, DrawerAccess::Admin),
            ])
        );
        assert_eq!(
            access
                .scoped_docs(
                    &context,
                    &BTreeMap::new(),
                    true,
                    Some(&candidates),
                    DrawerAccess::Write,
                )
                .await
                .unwrap(),
            BTreeMap::from([(member, DrawerAccess::Admin)]),
            "drawer roots remain read-only"
        );

        drop((access, drawers));
        hive.shutdown().await;
    }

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

        // Commit graph changes directly, without the host's listing fence or a worker. Write
        // authority is the device's keyline standing and needs no listing projection; the
        // listing is caught up explicitly to observe membership and the backlink writer.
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
        // the device founded the doc: it may write it before any listing exists
        assert!(
            access
                .writes_in(&pending_id, reference.drawer)
                .await
                .unwrap()
        );
        access.catch_up().await.unwrap();
        assert_eq!(
            crate::hive::DocRealms::for_listed(drawers.as_ref(), &pending_id).await,
            Some(device)
        );
        assert!(changes.has_changed().unwrap());
        changes.borrow_and_update();
        open.delist(pending).await.unwrap();
        access.catch_up().await.unwrap();
        // The projection holds the entry as delisted: hidden from the listing, not gone from the
        // drawer. `drawers_listing` answers the visible drawers, so it no longer names this one.
        assert!(
            drawers
                .listing()
                .entries(reference.drawer)
                .await
                .unwrap()
                .iter()
                .any(|entry| entry.doc == pending_id && entry.state == EntryState::Delisted)
        );
        assert!(
            drawers
                .listing()
                .drawers_listing(&pending_id)
                .await
                .unwrap()
                .is_empty()
        );
        // Delisting hides the doc from the drawer but removes no one's access: the device
        // still stands at Edit over what it founded.
        assert!(
            access
                .writes_in(&pending_id, reference.drawer)
                .await
                .unwrap()
        );
        // The backlink writer publishes into the drawer, so it still respects the listing.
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
