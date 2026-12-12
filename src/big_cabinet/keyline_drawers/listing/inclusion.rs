use super::*;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::placement::Placement;
use crate::keyline_drawers::test_hive;
use big_cabinet_core::drawer::node::DocKind;
use big_hive::MembershipBatch;
use big_hive::NewDoc;
use big_hive::Plan;
use big_hive::Principal;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;
use std::convert::Infallible;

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

    // Simulate a v7 projection that listed this old Read signal, with its cursor
    // already at the head. Upgrading must rejudge it without a new certificate.
    let drawer = open.reference().drawer;
    let id = crate::hive::doc_id(doc);
    let listing = placement.drawers().listing();
    sqlite::put_entry(
        &test.db,
        bytes(target),
        bytes(doc.into()),
        id.to_string(),
        "owned".into(),
        "listed".into(),
        bytes(device.into()),
        None,
    )
    .await
    .unwrap();
    assert!(listing.is_listed(drawer, &id).await.unwrap());
    test.db
        .execute_batch(include_str!("sqlite/migrations/008_rejudge_inclusions.sql"))
        .await
        .unwrap();
    listing.catch_up().await.unwrap();
    assert!(matches!(
        listing.entry(drawer, &id).await.unwrap().unwrap().state,
        EntryState::Lapsed { .. }
    ));
    drop((open, placement));
    test.hive.shutdown().await;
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
async fn refused_add_does_not_restore_a_withdrawn_supply_under_a_delisting() {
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
    assert!(matches!(
        placement.supply(&id).await,
        Err(crate::keyline_drawers::host::HostError::NotListed(_))
    ));
    assert_eq!(hive.standing(doc.into(), &[shared]).await, [None]);
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn add_reuses_a_read_supply_without_widening_it_or_creating_another_route() {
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
    assert_eq!(placement.listed().await.unwrap(), BTreeSet::from([id]));
    assert_eq!(
        hive.standing(doc.into(), &[shared]).await,
        [Some(Power::Read)]
    );
    let mut batch = MembershipBatch::new();
    batch.revoke(shared, doc, false);
    commit(hive, supplier, batch).await;
    assert!(placement.listed().await.unwrap().is_empty());
    drop((open, placement));
    test.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn withdrawing_the_read_supply_lapses_an_independently_attested_entry() {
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
    assert_eq!(
        placement.listed().await.unwrap(),
        BTreeSet::from([id.clone()])
    );
    assert_eq!(
        hive.standing(doc.into(), &[target]).await,
        [Some(Power::Read)]
    );

    // Keep the signer's personal Read route, so their attestation stays live.
    let mut batch = MembershipBatch::new();
    batch.revoke(shared, doc, false);
    commit(hive, supplier, batch).await;
    assert_eq!(
        hive.standing(doc.into(), &[target, device.into()]).await,
        [Some(Power::Relay), Some(Power::Read)]
    );
    assert!(placement.listed().await.unwrap().is_empty());
    let listing = placement.drawers().listing();
    let entry = listing.entry(drawer, &id).await.unwrap().unwrap();
    assert!(
        matches!(entry.state, EntryState::Lapsed { .. }),
        "{entry:?}"
    );
    assert_eq!(entry.signer, Identifier::from(device));
    listing.resync(drawer).await.unwrap();
    assert_eq!(listing.entry(drawer, &id).await.unwrap(), Some(entry));
    drop((open, placement));
    test.hive.shutdown().await;
}
