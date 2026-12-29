use big_cabinet_core::drawer::views::AddDoc;

use super::*;
use crate::keyline_drawers::access::editor_fixture;

struct Moderation {
    owner: OpenDrawer,
    curator: OpenDrawer,
    drawers: Arc<KeylineDrawers>,
    doc: DocumentId,
    kind: EntryKind,
}

impl Moderation {
    async fn listed(kind: EntryKind) -> Self {
        let (hive, _, drawers, owner) = editor_fixture().await;
        let curator = drawers.get(owner.reference().clone()).await.unwrap();
        owner
            .add_curator(node(curator.acting().group))
            .await
            .unwrap();
        assert!(curator.is_curator().await.unwrap());

        // The owner's positive signature survives either removal. The local
        // curator remains an ordinary member even when their seat is removed.
        let by = owner.acting().device;
        let doc = match kind {
            EntryKind::Shared => {
                let doc = hive.create_doc(by, NewDoc::default()).await.unwrap();
                owner.supply_at(doc, by, MemberLevel::Read).await.unwrap();
                doc
            }
            EntryKind::Owned => {
                let target = node(owner.reference().drawer.node());
                let doc = hive
                    .create_doc(
                        by,
                        NewDoc {
                            roots: Some(vec![(Principal::Id(target), Power::Edit)]),
                            ..NewDoc::default()
                        },
                    )
                    .await
                    .unwrap();
                owner.attest(doc).await.unwrap();
                doc
            }
        };
        let case = Self {
            owner,
            curator,
            drawers,
            doc,
            kind,
        };
        case.check(EntryState::Listed).await;
        case
    }

    async fn check(&self, state: EntryState) {
        let drawer = self.owner.reference().drawer;
        let listing = self.drawers.listing();
        listing.catch_up().await.unwrap();
        let entry = listing
            .entry(drawer, &crate::hive::doc_id(self.doc))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((entry.kind, entry.state), (self.kind, state));

        let hive = self.owner.hive();
        let shared = node(self.owner.role_node(RoleKind::Shared).unwrap());
        let delisted = node(self.owner.role_node(RoleKind::Delisted).unwrap());
        let owners = node(self.owner.role_node(RoleKind::Owners).unwrap());
        // Owners reach Delisted through Drawer at Read, not Edit or Admin.
        let owner = self.owner.acting();
        let keys = [owners, owner.steward.into(), owner.device.into()];
        assert_eq!(hive.standing(delisted, &keys).await, [Some(Power::Read); 3]);
        let target = node(drawer.node());
        let device = self.curator.acting().device.into();
        let access = hive
            .standing(self.doc.into(), &[target, device, shared, delisted])
            .await;
        let (power, supply) = match self.kind {
            EntryKind::Owned => (Power::Edit, None),
            EntryKind::Shared => (Power::Read, Some(Power::Read)),
        };
        assert_eq!(access[..3], [Some(power), Some(power), supply]);
        assert!(matches!(access[3], None | Some(Power::Relay)));

        // A redundant plaintext grant can leave today's standing unchanged.
        // Only the original Shared supply may grant plaintext beyond the roots.
        let subject = Identifier::from(self.doc);
        let edges = hive.delegations_about(&[subject]).await;
        let grants: Vec<_> = edges[&subject]
            .iter()
            .filter(|edge| edge.issuer != subject && edge.power.is_reader())
            .map(|edge| (edge.issuer, edge.audience, edge.power))
            .collect();
        match self.kind {
            EntryKind::Owned => assert!(grants.is_empty(), "{grants:?}"),
            EntryKind::Shared => assert_eq!(grants, [(owner.device.into(), shared, Power::Read)]),
        }
    }

    async fn remove_curator(&self, expected: EntryState) {
        self.owner
            .remove_curator(node(self.curator.acting().group))
            .await
            .unwrap();
        assert!(!self.curator.is_curator().await.unwrap());
        self.check(expected).await;
        // A stale pre-removal row cannot stand in for a carried decision.
        self.drawers
            .listing()
            .resync(self.owner.reference().drawer)
            .await
            .unwrap();
        self.check(expected).await;
    }

    async fn shutdown(self) {
        let hive = Arc::clone(self.owner.hive());
        drop(self);
        hive.shutdown().await;
    }
}

async fn reverse_and_delist_again(kind: EntryKind) {
    let case = Moderation::listed(kind).await;
    // The same signer must be able to hide it again after the first Add.
    for _ in 0..2 {
        case.owner.delist(case.doc).await.unwrap();
        case.check(EntryState::Delisted).await;
        let added = case
            .drawers
            .add_doc(AddDoc {
                drawer: case.owner.reference().drawer,
                doc: crate::hive::doc_id(case.doc),
            })
            .await
            .expect("a different curator can reverse the observed delisting");
        assert_eq!(added.kind, kind);
        case.check(EntryState::Listed).await;
    }
    // The delister stays; losing the only reversal signer must not hide it again.
    case.remove_curator(EntryState::Listed).await;
    case.shutdown().await;
}

async fn carry_delisting(kind: EntryKind) {
    let case = Moderation::listed(kind).await;
    case.curator.delist(case.doc).await.unwrap();
    case.check(EntryState::Delisted).await;
    case.remove_curator(EntryState::Delisted).await;
    case.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_projection_cannot_restore_a_delisting_after_add_caught_up() {
    let case = Moderation::listed(EntryKind::Owned).await;
    let listing = case.drawers.listing();
    let start = listing.head().await.unwrap();
    let follows = listing.follows().await.unwrap();
    case.owner.delist(case.doc).await.unwrap();
    let at = listing.head().await.unwrap();
    let drawer = case.owner.reference().drawer;
    let old = listing
        .judge(&drawer.node().0, case.doc.into())
        .await
        .unwrap()
        .unwrap();
    let stale_resync = listing.judge_drawer(&drawer.node().0).await.unwrap();
    assert!(!old.hidden.is_empty());
    case.drawers
        .add_doc(AddDoc {
            drawer,
            doc: crate::hive::doc_id(case.doc),
        })
        .await
        .unwrap();
    assert!(
        !listing
            .commit(vec![old], follows, at, Some(start))
            .await
            .unwrap()
    );
    assert!(
        !listing
            .commit(stale_resync, follows, at, None)
            .await
            .unwrap()
    );
    assert_eq!(
        sqlite::position(&listing.db).await.unwrap(),
        Some(listing.head().await.unwrap() as i64)
    );
    case.check(EntryState::Listed).await;
    case.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_surviving_replica_follows_the_successor_before_judging_curator_removal() {
    let mut case = Moderation::listed(EntryKind::Owned).await;
    let device = case.curator.acting().device;
    let hive = case.curator.hive();
    let shared = hive.create_doc(device, NewDoc::default()).await.unwrap();
    case.curator.supply(shared, device).await.unwrap();
    let state = async || {
        let drawers = case.drawers.list_drawers().await.unwrap();
        drawers
            .iter()
            .find(|d| d.drawer == case.curator.reference().drawer)
            .unwrap()
            .docs
            .iter()
            .find(|entry| entry.doc == crate::hive::doc_id(shared))
            .unwrap()
            .state
    };
    assert_eq!(state().await, EntryState::Listed);
    // The independent owner rotates without going through this node's host service.
    let manager = hive
        .create_group_with_parents(case.owner.acting().steward, vec![])
        .await
        .unwrap();
    case.owner.add_member_manager(manager.into()).await.unwrap();
    case.owner.rotate(manager.into()).await.unwrap();
    case.owner
        .remove_curator(node(case.curator.acting().group))
        .await
        .unwrap();
    // A slow reader saw all the new certificates but was still tracking the
    // old seats. Its cursor is *identical* to that of the refreshed reader.
    let listing = case.drawers.listing();
    let follows = listing.follows().await.unwrap();
    let at = listing.head().await.unwrap();
    let stale = listing
        .judge_drawer(&case.owner.reference().drawer.node().0)
        .await
        .unwrap();
    assert!(
        stale
            .iter()
            .any(|v| v.doc == Identifier::from(shared) && v.listed.is_some())
    );
    assert_eq!(state().await, EntryState::Lapsed);
    assert!(!listing.commit(stale, follows, at, None).await.unwrap());
    assert_eq!(state().await, EntryState::Lapsed);
    case.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_redundant_seat_does_not_duplicate_surviving_decisions() {
    let case = Moderation::listed(EntryKind::Owned).await;
    let group = node(case.curator.acting().group);
    case.owner.add_member_manager(group).await.unwrap();
    case.curator.delist(case.doc).await.unwrap();
    let subject = Identifier::from(case.doc);
    let hive = case.owner.hive();
    let before = hive.delegations_about(&[subject]).await;
    case.owner.remove_curator(group).await.unwrap();
    assert!(case.curator.is_curator().await.unwrap(), "still a manager");
    case.check(EntryState::Delisted).await;
    assert_eq!(hive.delegations_about(&[subject]).await, before);
    case.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remaining_editor_cannot_hide_or_reverse_after_losing_curation() {
    let case = Moderation::listed(EntryKind::Owned).await;
    case.owner.delist(case.doc).await.unwrap();
    case.remove_curator(EntryState::Delisted).await;
    let hive = case.owner.hive();
    let before = hive.certificate_version().await;
    assert!(matches!(
        case.curator.delist(case.doc).await,
        Err(crate::keyline_drawers::members::DrawerError::Denied { .. })
    ));
    assert!(matches!(
        case.drawers
            .add_doc(AddDoc {
                drawer: case.owner.reference().drawer,
                doc: crate::hive::doc_id(case.doc),
            })
            .await,
        Err(crate::keyline_drawers::host::HostError::Drawer(
            crate::keyline_drawers::members::DrawerError::Denied { .. }
        ))
    ));
    assert_eq!(hive.certificate_version().await, before);
    case.check(EntryState::Delisted).await;
    case.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_add_reverses_each_delisting_and_survives_removal_of_the_adder() {
    reverse_and_delist_again(EntryKind::Shared).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owned_add_reverses_each_delisting_and_survives_removal_of_the_adder() {
    reverse_and_delist_again(EntryKind::Owned).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_delisting_survives_removal_of_the_delister() {
    carry_delisting(EntryKind::Shared).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn owned_delisting_survives_removal_of_the_delister() {
    carry_delisting(EntryKind::Owned).await;
}
