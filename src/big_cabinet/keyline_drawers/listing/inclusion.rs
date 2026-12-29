use std::convert::Infallible;

use big_cabinet_core::drawer::node::DocKind;
use big_hive::MembershipBatch;
use big_hive::NewDoc;
use big_hive::Plan;
use big_hive::Principal;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;

use super::*;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::placement::Placement;
use crate::keyline_drawers::test_hive;

mod moderation;

async fn drawer(test: &test_hive::TestNode) -> (Placement, OpenDrawer) {
    let drawers = KeylineDrawers::open(
        &test.hive,
        test.db.clone(),
        test_hive::index(&test.db).await,
        Arc::clone(&test.secrets),
        test_hive::NODE,
        Arc::new(NoopInviteNetwork),
    )
    .await
    .unwrap();
    let reference = drawers.create(DocKind::everything(), false).await.unwrap();
    let open = drawers.get(reference.clone()).await.unwrap();
    (Placement::new(Arc::new(drawers), reference), open)
}

async fn commit(hive: &Arc<Hive>, by: IndividualId, batch: MembershipBatch) {
    let mut plan = Plan::<_, Infallible>::new(hive);
    plan.memberships(by, batch);
    hive.write_docs(plan).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn moderation_conveys_only_ciphertext_and_cannot_list_a_private_document() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let target = node(open.reference().drawer.node());
    let delisted = node(open.role_node(RoleKind::Delisted).unwrap());
    // Both signing keys can edit through their own proxy, independently of the drawer.
    let doc = hive
        .create_doc(
            open.acting().device,
            NewDoc {
                roots: Some(vec![(
                    Principal::Id(node(open.acting().group)),
                    Power::Edit,
                )]),
                ..NewDoc::default()
            },
        )
        .await
        .unwrap();
    let subject = Identifier::from(doc);
    assert_eq!(hive.standing(subject, &[target]).await, [None]);
    open.attest(doc).await.unwrap();
    assert_eq!(
        hive.standing(subject, &[target]).await,
        [Some(Power::Relay)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    open.delist(doc).await.unwrap();
    assert_eq!(
        hive.standing(subject, &[target, delisted]).await,
        [Some(Power::Relay); 2]
    );
    let listing = placement.drawers().listing();
    listing.catch_up().await.unwrap();
    assert!(
        listing
            .entries(open.reference().drawer)
            .await
            .unwrap()
            .is_empty()
    );
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_curators_relay_supply_is_not_evidence_of_read_access() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let device = open.acting().device;
    let doc = test
        .hive
        .create_doc(device, NewDoc::default())
        .await
        .unwrap();
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    let mut batch = MembershipBatch::new();
    batch.add(shared, doc, Power::Relay);
    commit(&test.hive, device, batch).await;
    assert_eq!(
        test.hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Relay)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    open.attest(doc).await.unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn neither_a_relay_root_nor_an_old_read_attestation_proves_inclusion() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let device = open.acting().device;
    let target = node(open.reference().drawer.node());
    let doc = test
        .hive
        .create_doc(
            device,
            NewDoc {
                roots: Some(vec![
                    (Principal::Id(node(open.acting().group)), Power::Edit),
                    (Principal::Id(target), Power::Relay),
                ]),
                ..NewDoc::default()
            },
        )
        .await
        .unwrap();
    open.attest(doc).await.unwrap();
    assert!(placement.listed().await.unwrap().is_empty());

    // Earlier versions signed Read to Drawer. It grants plaintext, but is
    // neither the document's own Edit root nor a supply into Shared.
    let mut batch = MembershipBatch::new();
    batch.add(target, doc, Power::Read);
    commit(&test.hive, device, batch).await;
    assert_eq!(
        test.hive.standing(doc.into(), &[target]).await,
        [Some(Power::Read)]
    );
    assert!(placement.listed().await.unwrap().is_empty());

    assert_upgrade_lapses(&placement, &open, doc, "owned").await;
    drop((open, placement));
    test.hive.shutdown().await;
}

// Simulate a stale positive row with the cursor already at the head. Replay
// only the migrations newer than the version that could have listed it.
async fn assert_upgrade_lapses(
    placement: &Placement,
    open: &OpenDrawer,
    doc: DocumentId,
    kind: &str,
) {
    let drawer = open.reference().drawer;
    let id = crate::hive::doc_id(doc);
    let listing = placement.drawers().listing();
    let signer = Identifier::from(open.acting().device);
    sqlite::put_entry(
        &listing.db,
        bytes(node(drawer.node())),
        bytes(doc.into()),
        id.to_string(),
        kind.into(),
        "listed".into(),
        bytes(signer),
        None,
    )
    .await
    .unwrap();
    listing.catch_up().await.unwrap();
    assert!(listing.is_listed(drawer, &id).await.unwrap());
    let version = if kind == "shared" { 9 } else { 8 };
    let migration = sqlite::MIGRATIONS
        .iter()
        .find(|m| m.version == version)
        .expect("the listing migration is registered");
    listing.db.execute_batch(migration.sql).await.unwrap();
    listing.catch_up().await.unwrap();
    let entry = listing.entry(drawer, &id).await.unwrap().unwrap();
    assert_eq!(entry.state, EntryState::Lapsed);
    assert_eq!(entry.signer, signer);
}

#[tokio::test(flavor = "multi_thread")]
async fn add_attests_an_owned_root_without_supplying_it_into_shared() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let target = node(open.reference().drawer.node());
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    let doc = hive
        .create_doc(
            open.acting().device,
            NewDoc {
                roots: Some(vec![(Principal::Id(target), Power::Edit)]),
                ..NewDoc::default()
            },
        )
        .await
        .unwrap();
    let id = crate::hive::doc_id(doc);
    assert!(placement.listed().await.unwrap().is_empty());
    placement.supply(&id).await.unwrap();
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    let subject = Identifier::from(doc);
    let about = hive.delegations_about(&[subject]).await;
    assert!(!about[&subject].iter().any(|edge| edge.audience == shared));
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn add_can_sign_a_new_supply_and_reverse_the_delisting_in_one_action() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let device = open.acting().device;
    let doc = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    placement.supply(&id).await.unwrap();
    open.delist(doc).await.unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    hive.revoke_doc_access(device, doc, shared).await.unwrap();
    assert_eq!(hive.standing(doc.into(), &[shared]).await, [None]);
    placement.supply(&id).await.unwrap();
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Edit)]
    );
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_grant_activates_an_observed_supply_without_a_listing_row() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let supplier = test.people[0].device;
    let doc = hive.create_doc(supplier, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let device = open.acting().device;
    hive.grant_doc_access(supplier, doc, device.into(), Power::Read)
        .await
        .unwrap();
    open.supply_at(doc, device, MemberLevel::Read)
        .await
        .unwrap();
    // Walk the supply for the first time without a live backing route, as on a
    // replica which saw the signed supply before its issuer's grant.
    let mut cut = MembershipBatch::new();
    cut.revoke(device, doc, false);
    commit(hive, supplier, cut).await;
    let listing = placement.drawers().listing();
    listing.catch_up().await.unwrap();
    assert!(
        listing
            .entry(open.reference().drawer, &id)
            .await
            .unwrap()
            .is_none()
    );
    hive.grant_doc_access(supplier, doc, device.into(), Power::Read)
        .await
        .unwrap();
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Read)]
    );
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    drop((open, placement));
    test.hive.shutdown().await;
}

/// The device signs as a curator through its proxy group, which is no node of the drawer. A replica
/// may learn of the device's seat in the group after everything the device signed.
#[tokio::test(flavor = "multi_thread")]
async fn a_signature_counts_while_its_signer_is_in_a_curating_group() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let acting = *open.acting();
    let owned = placement.create_doc("Owned").await.unwrap();
    assert_eq!(
        placement.listed().await.unwrap(),
        BTreeSet::from([owned.clone()])
    );

    let group = keyhive_core::principal::group::id::GroupId::from(node(acting.group));
    let mut leave = MembershipBatch::new();
    leave.revoke(acting.device, group, false);
    commit(hive, acting.steward, leave).await;
    assert!(placement.listed().await.unwrap().is_empty());

    let mut join = MembershipBatch::new();
    join.add(acting.device, group, Power::Edit);
    commit(hive, acting.steward, join).await;
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([owned]));
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_add_without_a_new_route_cannot_reverse_a_surviving_delisting() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let supplier = test.people[0].device;
    let doc = hive.create_doc(supplier, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let device = open.acting().device;
    hive.grant_doc_access(supplier, doc, device.into(), Power::Read)
        .await
        .unwrap();
    placement.supply(&id).await.unwrap();
    open.delist(doc).await.unwrap();
    // revoke_doc_access adopts the device's Shared grant, which would leave
    // the device a reader through this drawer. Cut without adoption here.
    let mut cut = MembershipBatch::new();
    cut.revoke(device, doc, false);
    commit(hive, supplier, cut).await;
    let before = placement.drawers().listing().head().await.unwrap();
    assert!(hive.standing(doc.into(), &[device.into()]).await[0] < Some(Power::Read));
    let outcome = placement.supply(&id).await;
    assert!(
        matches!(
            outcome,
            Err(crate::keyline_drawers::host::HostError::NotListed(_))
        ),
        "{outcome:?}"
    );
    assert_eq!(placement.drawers().listing().head().await.unwrap(), before);
    // A later grant can restore access without reversing moderation.
    hive.grant_doc_access(supplier, doc, device.into(), Power::Read)
        .await
        .unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    placement.supply(&id).await.unwrap();
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_drawer_add_requires_the_target_device_to_read_before_it_signs() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let drawers = placement.drawers();
    let source = drawers.create(DocKind::everything(), false).await.unwrap();
    let source_device = drawers.realm(source.drawer).await.unwrap().device;
    let doc = hive
        .create_doc(source_device, NewDoc::default())
        .await
        .unwrap();
    let id = crate::hive::doc_id(doc);
    let subject = Identifier::from(doc);
    let before = hive.delegations_about(&[subject]).await;
    let device = Identifier::from(open.acting().device);
    assert_eq!(hive.standing(subject, &[device]).await, [None]);
    assert!(matches!(
        placement.supply(&id).await,
        Err(crate::keyline_drawers::host::HostError::NotListed(_))
    ));
    assert_eq!(hive.delegations_about(&[subject]).await, before);
    assert!(placement.listed().await.unwrap().is_empty());

    hive.grant_doc_access(source_device, doc, device, Power::Read)
        .await
        .unwrap();
    placement.supply(&id).await.unwrap();
    let entry = drawers
        .listing()
        .entry(open.reference().drawer, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (entry.kind, entry.state, entry.signer),
        (EntryKind::Shared, EntryState::Listed, device)
    );
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    let edges = hive.delegations_about(&[subject]).await;
    let supplies: Vec<_> = edges[&subject]
        .iter()
        .filter(|edge| edge.audience == shared)
        .map(|edge| (edge.issuer, edge.power))
        .collect();
    assert_eq!(supplies, [(device, Power::Read)]);
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_read_delisting_is_not_silently_exposed_or_cut_by_add() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let device = open.acting().device;
    let doc = hive.create_doc(device, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    placement.supply(&id).await.unwrap();
    let delisted = node(open.role_node(RoleKind::Delisted).unwrap());
    hive.grant_doc_access(device, doc, delisted, Power::Read)
        .await
        .unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    let before = hive.certificate_version().await;
    assert!(matches!(
        placement.supply(&id).await,
        Err(crate::keyline_drawers::host::HostError::NotListed(_))
    ));
    assert_eq!(hive.certificate_version().await, before);
    assert_eq!(
        hive.standing(doc.into(), &[delisted]).await,
        [Some(Power::Read)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_document_admin_cannot_override_drawer_moderation() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let outsider = test.people[0].device;
    let doc = hive.create_doc(outsider, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let delisted = node(open.role_node(RoleKind::Delisted).unwrap());
    hive.grant_doc_access(outsider, doc, open.acting().device.into(), Power::Read)
        .await
        .unwrap();
    placement.supply(&id).await.unwrap();
    open.delist(doc).await.unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    // The admin can kill the Relay route, not undo another drawer's decision.
    assert_eq!(
        hive.standing(delisted, &[outsider.into(), doc.into()])
            .await,
        [None, None]
    );
    hive.revoke_doc_access(outsider, doc, delisted)
        .await
        .unwrap();
    assert_eq!(hive.standing(doc.into(), &[delisted]).await, [None]);
    assert!(placement.listed().await.unwrap().is_empty());
    placement.supply(&id).await.unwrap();
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn add_signs_a_curator_read_supply_without_widening_the_existing_route() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let supplier = test.people[0].device;
    let doc = hive.create_doc(supplier, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    let mut batch = MembershipBatch::new();
    batch.add(shared, doc, Power::Read);
    commit(hive, supplier, batch).await;
    assert!(placement.listed().await.unwrap().is_empty());
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Read)]
    );

    placement.supply(&id).await.unwrap();
    assert_eq!(
        placement.listed().await.unwrap(),
        BTreeSet::from([id.clone()])
    );
    let device = Identifier::from(open.acting().device);
    let subject = Identifier::from(doc);
    let edges = hive.delegations_about(&[subject]).await;
    let signed: Vec<_> = edges[&subject]
        .iter()
        .filter(|edge| edge.issuer == device)
        .collect();
    assert_eq!(signed.len(), 1);
    let edge = signed[0];
    assert_eq!(
        (edge.audience, edge.power, edge.conveys),
        (shared, Power::Read, Some(Power::Read))
    );
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Read)]
    );
    placement.supply(&id).await.unwrap();
    assert_eq!(hive.delegations_about(&[subject]).await, edges);
    // The curator read only through Shared. The new signature cannot sustain
    // that route by itself once the original supplier withdraws.
    let mut batch = MembershipBatch::new();
    batch.revoke(shared, doc, false);
    commit(hive, supplier, batch).await;
    assert!(placement.listed().await.unwrap().is_empty());
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_live_curator_supply_lists_even_with_an_independent_attestation() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let hive = &test.hive;
    let supplier = test.people[0].device;
    let doc = hive.create_doc(supplier, NewDoc::default()).await.unwrap();
    let id = crate::hive::doc_id(doc);
    let drawer = open.reference().drawer;
    let target = node(drawer.node());
    let shared = node(open.role_node(RoleKind::Shared).unwrap());
    let device = open.acting().device;
    let mut batch = MembershipBatch::new();
    batch
        .add(device, doc, Power::Read)
        .add(shared, doc, Power::Read);
    commit(hive, supplier, batch).await;
    assert!(
        placement.listed().await.unwrap().is_empty(),
        "no curator yet"
    );
    open.attest(doc).await.unwrap();
    assert!(placement.listed().await.unwrap().is_empty());
    let listing = placement.drawers().listing();
    listing.resync(drawer).await.unwrap();
    assert!(listing.entry(drawer, &id).await.unwrap().is_none());
    assert_eq!(
        hive.standing(doc.into(), &[target]).await,
        [Some(Power::Read)]
    );

    assert_upgrade_lapses(&placement, &open, doc, "shared").await;

    // Even with independent Edit standing, Add must respect the prior Read ceiling.
    hive.grant_doc_access(supplier, doc, device.into(), Power::Edit)
        .await
        .unwrap();
    placement.supply(&id).await.unwrap();
    assert_eq!(
        placement.listed().await.unwrap(),
        BTreeSet::from([id.clone()])
    );
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Read)]
    );
    // Withdraw the curator's supply only. The original grant and the curator's
    // attestation both survive; neither can keep the entry listed.
    let mut batch = MembershipBatch::new();
    batch.revoke(shared, doc, false);
    commit(hive, device, batch).await;
    assert_eq!(
        hive.standing(doc.into(), &[target, device.into()]).await,
        [Some(Power::Read), Some(Power::Edit)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    let entry = listing.entry(drawer, &id).await.unwrap().unwrap();
    assert_eq!(entry.state, EntryState::Lapsed, "{entry:?}");
    assert_eq!(entry.signer, Identifier::from(device));
    listing.resync(drawer).await.unwrap();
    assert_eq!(listing.entry(drawer, &id).await.unwrap(), Some(entry));
    // Once the original supplier also withdraws, the live attestation alone
    // leaves only Relay, even though its signer still has personal access.
    let mut batch = MembershipBatch::new();
    batch.revoke(shared, doc, false);
    commit(hive, supplier, batch).await;
    assert_eq!(
        hive.standing(doc.into(), &[target, device.into()]).await,
        [Some(Power::Relay), Some(Power::Edit)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    drop((open, placement));
    test.hive.shutdown().await;
}

/// Whoever reads a drawer from the moment it is followed finds what it lists: the follower of
/// admissions and a caller judge the same drawer at once, and either may read it first.
#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_is_never_followed_before_its_documents_are_listed() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let drawer = open.reference().drawer;
    let owned = placement
        .drawers()
        .create_owned(drawer, "Owned")
        .await
        .unwrap();
    // Another view of the same graph, which follows nothing yet.
    let db = test_hive::SQLITE.ephemeral(&[]).unwrap();
    let index = test_hive::index(&db).await;
    let listing = Listing::open(&test.hive, db, index).await.unwrap();
    listing.catch_up().await.unwrap();
    let (tracked, entry) = tokio::join!(listing.track(&open), async {
        while !listing.is_tracked(drawer).await.unwrap() {
            tokio::task::yield_now().await;
        }
        listing.entry(drawer, &owned).await.unwrap()
    });
    tracked.unwrap();
    assert_eq!(entry.map(|entry| entry.state), Some(EntryState::Listed));

    drop((listing, open, placement));
    test.hive.shutdown().await;
}

/// A page read before a drawer was followed knows nothing of it, so it may not move the cursor past
/// certificates that say what the drawer lists.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_read_before_a_drawer_was_followed_is_read_again() {
    let test = test_hive::node(1).await;
    let (placement, open) = drawer(&test).await;
    let listing = placement.drawers().listing();
    listing.catch_up().await.unwrap();
    let follows = listing.follows().await.unwrap();
    let start = listing.head().await.unwrap();
    listing.track(&open).await.unwrap();
    assert!(
        !listing
            .commit(vec![], follows, start, Some(start))
            .await
            .unwrap()
    );
    let follows = listing.follows().await.unwrap();
    assert!(
        listing
            .commit(vec![], follows, start, Some(start))
            .await
            .unwrap()
    );
    drop((open, placement));
    test.hive.shutdown().await;
}
