use big_hive::NewDoc;

use super::*;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::node;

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
