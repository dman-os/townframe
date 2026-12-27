use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::views::MemberLevel;

use super::*;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::found::NewDrawer;
use crate::keyline_drawers::found::Reserved;
use crate::keyline_drawers::found::found_drawer;
use crate::keyline_drawers::test_hive;

#[tokio::test(flavor = "multi_thread")]
async fn unlisted_supply_is_followed_and_a_role_cut_retires_the_live_reason() {
    use crate::index::Indexes;
    use crate::keyline_drawers::dialer::Dialer;
    use crate::keyline_drawers::invites::NoopInviteNetwork;
    use crate::schema::SchemaRepo;

    let test = test_hive::node(1).await;
    let hive = test.hive;
    let (indexes, stop_index) = Indexes::boot(
        Arc::clone(&hive),
        Arc::new(SchemaRepo::open([]).unwrap()),
        test.db.clone(),
        std::num::NonZeroUsize::new(2).unwrap(),
    )
    .await
    .unwrap();
    let drawers = Arc::new(
        KeylineDrawers::open(
            &hive,
            test.db,
            Arc::clone(&indexes.datum_set),
            test.secrets,
            test_hive::NODE,
            Arc::new(NoopInviteNetwork),
        )
        .await
        .unwrap(),
    );
    let reference = drawers.create(DocKind::everything(), false).await.unwrap();
    let owner = drawers.get(reference.clone()).await.unwrap();
    let realm = test.people[0].invitee(&hive, reference.drawer).await;
    let proxy = Identifier::from_bytes(realm.group.0).unwrap();
    owner.add_relay(proxy).await.unwrap();
    let relay = OpenDrawer::open(&hive, realm, reference).await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let discovery = tokio::spawn(discover(Arc::clone(&drawers), async {
        stopped.await.unwrap()
    }));
    let expires = Timestamp::from_second(4_000_000_000).unwrap();
    let mut dialer = Dialer::new(Default::default());
    let mut previous = None;
    let mut last = None;
    for address in ["first", "replacement"] {
        let doc = announce(
            &relay,
            previous,
            vec![format!("dnode:iroh:{address}")],
            expires,
        )
        .await
        .unwrap();
        drawers.anchor_demands.wake.notified().await;
        drawers.anchor_demands.drain(&mut dialer, Timestamp::now());
        let mut attempts = dialer.flush_up_to(Timestamp::now(), 2);
        assert_eq!(attempts.len(), 1, "expected one attempt: {attempts:?}");
        let attempt = attempts.pop().unwrap();
        assert_eq!(attempt.contact.addresses[0].target(), address);
        assert_eq!(attempt.local, GroupKey(owner.acting().device.to_bytes()));
        assert!(
            hive.interests(owner.acting().device)
                .borrow()
                .contains(&big_hive::Subject::Document(document_id(&doc).unwrap()))
        );
        previous = Some(doc);
        last = Some(attempt);
    }
    owner.remove_relay(proxy).await.unwrap();
    drawers.anchor_demands.wake.notified().await;
    drawers.anchor_demands.drain(&mut dialer, Timestamp::now());
    let last = last.unwrap();
    assert!(!dialer.complete(&last.id, last.incarnation, Timestamp::now(), true));
    stop.send(()).unwrap();
    discovery.await.unwrap().unwrap();
    stop_index.stop().await;
    drop((indexes, drawers, owner, relay));
    hive.shutdown().await;
}

async fn participants() -> (OpenDrawer, OpenDrawer, OpenDrawer) {
    let (hive, people) = test_hive::people(3).await;
    let reserved = Reserved::new(&hive);
    let founder = people[0].founder(&reserved);
    let reference = found_drawer(
        &hive,
        reserved,
        &founder,
        NewDrawer {
            realm_default: false,
            accepts: DocKind::everything(),
        },
        descriptor_doc::stage,
    )
    .await
    .unwrap()
    .reference;
    let owner = OpenDrawer::open(&hive, founder, reference.clone())
        .await
        .unwrap();
    let reader = people[1].invitee(&hive, reference.drawer).await;
    let relay = people[2].invitee(&hive, reference.drawer).await;
    owner
        .add_member(
            Identifier::from_bytes(reader.group.0).unwrap(),
            MemberLevel::Read,
        )
        .await
        .unwrap();
    owner
        .add_relay(Identifier::from_bytes(relay.group.0).unwrap())
        .await
        .unwrap();
    let reader = OpenDrawer::open(&hive, reader, reference.clone())
        .await
        .unwrap();
    let relay = OpenDrawer::open(&hive, relay, reference).await.unwrap();
    (owner, reader, relay)
}

#[tokio::test(flavor = "multi_thread")]
async fn reader_volunteers_without_meta_disclosure_and_loses_standing() {
    let (owner, reader, relay) = participants().await;
    let hive = owner.hive();
    let until = Timestamp::from_second(200).unwrap();
    let now = Timestamp::from_second(100).unwrap();
    let doc = announce(&reader, None, vec!["dnode:iroh:a".into()], until)
        .await
        .unwrap();
    let subject = Identifier::from(document_id(&doc).unwrap());
    assert_eq!(
        hive.standing(
            subject,
            &[
                reader.acting().device.into(),
                owner.acting().device.into(),
                relay.acting().device.into()
            ]
        )
        .await,
        [Some(Power::Edit), Some(Power::Read), Some(Power::Relay)]
    );
    let scope = Scope::new(&owner).await.unwrap();
    let route = DatumRoute {
        doc_id: doc.clone(),
        datum_key: DatumKey::from_text(DrawerAnchor::ID, "main").unwrap(),
    };
    assert_eq!(scope.resolve(hive, &route, now).await.unwrap().len(), 1);
    assert!(scope.resolve(hive, &route, until).await.unwrap().is_empty());
    assert!(
        Scope::new(&relay)
            .await
            .unwrap()
            .resolve(hive, &route, now)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        announce(
            &reader,
            Some(doc.clone()),
            vec!["dnode:iroh:b".into()],
            until
        )
        .await
        .unwrap(),
        doc
    );
    let demands = scope.resolve(hive, &route, now).await.unwrap();
    assert_eq!(demands[0].1.contact.addresses[0].target(), "b");
    owner
        .remove_member(Identifier::from_bytes(reader.acting().group.0).unwrap())
        .await
        .unwrap();
    assert!(scope.resolve(hive, &route, now).await.unwrap().is_empty());
    assert!(matches!(
        announce(&reader, Some(doc), vec!["dnode:iroh:c".into()], until).await,
        Err(Error::Standing)
    ));
    let hive = Arc::clone(hive);
    drop((owner, reader, relay));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn cross_document_address_must_be_the_same_proxys_exclusive_publication() {
    let (owner, reader, relay) = participants().await;
    let hive = owner.hive();
    let until = Timestamp::from_second(200).unwrap();
    let now = Timestamp::from_second(100).unwrap();
    let publish = async |who: &OpenDrawer| {
        announce(who, None, vec!["dnode:iroh:server".into()], until)
            .await
            .unwrap()
    };
    let doc = publish(&relay).await;
    let address = publish(&relay).await;
    let unrelated = publish(&reader).await;
    let scope = Scope::new(&owner).await.unwrap();
    let route = DatumRoute {
        doc_id: doc.clone(),
        datum_key: DatumKey::from_text(DrawerAnchor::ID, "main").unwrap(),
    };
    let point_at = async |target: DocId| {
        let mut anchor = read::<DrawerAnchor>(hive, &route).await.unwrap().unwrap();
        anchor.nodes = vec![DatumReference::new(
            ReferenceDocId::Concrete(target),
            anchor.nodes[0].key().clone(),
        )];
        signed::edit(
            hive,
            relay.acting().device,
            &doc,
            vec![(
                route.datum_key.clone(),
                serde_json::to_value(anchor).unwrap(),
            )],
        )
        .await
        .unwrap();
    };
    point_at(unrelated).await;
    assert!(scope.resolve(hive, &route, now).await.unwrap().is_empty());
    point_at(address.clone()).await;
    assert_eq!(scope.resolve(hive, &route, now).await.unwrap().len(), 1);
    hive.grant_doc_access(
        relay.acting().device,
        document_id(&address).unwrap(),
        reader.acting().device.into(),
        Power::Edit,
    )
    .await
    .unwrap();
    assert!(scope.resolve(hive, &route, now).await.unwrap().is_empty());
    let hive = Arc::clone(hive);
    drop((owner, reader, relay));
    hive.shutdown().await;
}
