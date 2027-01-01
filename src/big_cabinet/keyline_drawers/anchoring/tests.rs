use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerRef;
use jiff::Timestamp;
use keyhive_crypto::identifier::Identifier;

use super::Error;
use super::Phase;
use super::Store;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::placement::Placement;
use crate::keyline_drawers::realm::RealmError;
use crate::keyline_drawers::test_hive;

#[tokio::test]
async fn listing_agreements_does_not_found_the_private_drawer() {
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let store = Store::for_drawers(&drawers);
    assert!(store.records().await.unwrap().is_empty());
    assert!(drawers.anchoring_configuration.get().is_none());
    drop((store, drawers));
    node.hive.shutdown().await;
}

fn request(byte: u8) -> RequestAnchoring {
    let key = |seed| {
        ed25519_dalek::SigningKey::from_bytes(&[seed; 32])
            .verifying_key()
            .to_bytes()
    };
    RequestAnchoring {
        request: [byte; 16],
        reference: DrawerRef {
            drawer: GroupKey(key(12)).into(),
            descriptor: DocId::new(key(13)),
        },
        introducer: key(24),
        expires_at_ms: 600_000,
        limits: Limits {
            bytes: 1024,
            objects: 8,
            concurrent: 2,
        },
    }
}

// Stop at the durable boundary between accepting the offer and granting the seat.
async fn offered(
    drawers: &Arc<KeylineDrawers>,
    reference: &DrawerRef,
) -> (Store, [u8; 16], Anchorship) {
    let store = Store::for_drawers(drawers);
    let now = Timestamp::now().as_millisecond();
    let realm = drawers.realm(reference.drawer).await.unwrap();
    let req = RequestAnchoring {
        reference: reference.clone(),
        introducer: realm.device.to_bytes(),
        expires_at_ms: now + 600_000,
        ..request(1)
    };
    let id = req.request;
    let row = store.reserve([1; 32], &req, now).await.unwrap();
    let mut hosting = super::Hosting::new(Arc::clone(drawers));
    let offer = hosting.offer(&row, now).await.unwrap();
    let bound = store.bind(&row, offer.group, now).await.unwrap();
    let host = offer.card.id().to_bytes();
    store
        .request(&offer.card, DnodeAddress::iroh("host").unwrap(), req)
        .await
        .unwrap();
    let read = async || store.get(id, host, Side::Requester).await.unwrap().unwrap();
    let pending = read().await;
    assert!(matches!(
        store
            .advance(id, &pending, Status::Requested, Some((&offer, now - 1)))
            .await,
        Err(Error::Standing)
    ));
    assert_eq!(read().await, pending);
    store
        .advance(
            id,
            &pending,
            Status::Requested,
            Some((&offer, bound.deadline)),
        )
        .await
        .unwrap();
    let saved = read().await;
    let deadline = saved.extra["reservationDeadline"]
        .as_str()
        .unwrap()
        .parse::<Timestamp>()
        .unwrap();
    assert_eq!(deadline.as_millisecond(), bound.deadline);
    assert!(deadline < saved.expires_at);
    (store, id, saved)
}

#[tokio::test(flavor = "multi_thread")]
async fn replay_after_publication_before_activation_reuses_the_document_without_completion() {
    use crate::keyline_drawers::followed::sqlite;
    use crate::keyline_drawers::members::OpenDrawer;
    use crate::keyline_drawers::realm::realm_of;

    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let reference = drawers.default_drawer().await.unwrap();
    let (store, id, record) = offered(&drawers, &reference).await;
    let now = || Timestamp::now().as_millisecond();
    store
        .place_request(id, &record, vec![DnodeAddress::iroh("host").unwrap()])
        .await
        .unwrap();
    let reserved = store.status([1; 32], id, now()).await.unwrap();
    let root = reference.drawer.node().0;
    let slot = sqlite::anchor_realm(&node.db, root.to_vec())
        .await
        .unwrap()
        .unwrap();
    let realm = realm_of(
        &root,
        &slot.proxy.unwrap(),
        &slot.steward.unwrap(),
        &slot.device.unwrap(),
    );
    let drawer = OpenDrawer::open(&node.hive, realm, reference)
        .await
        .unwrap();
    // Stop exactly between the public founding plan and the private activation
    // edit. Neither the grant nor the publication alone is an acceptance.
    let routes = vec!["dnode:iroh:host".to_string()];
    let published = super::discovery::announce_hosted(
        &drawer,
        None,
        routes.clone(),
        record.expires_at,
        reserved.realm,
    )
    .await
    .unwrap();
    drop((drawer, store, drawers));

    let drawers = node.drawers().await;
    let store = Store::for_drawers(&drawers);
    let replay = store.live(now()).await.unwrap();
    assert_eq!(replay, [reserved]);
    assert_eq!(replay[0].phase, Phase::Reserved);
    let mut hosting = super::Hosting::new(drawers);
    assert_eq!(
        hosting
            .reconcile(
                &replay[0],
                &routes,
                now(),
                record.expires_at.as_millisecond()
            )
            .await
            .unwrap(),
        Some(published)
    );
    let active = store.live(now()).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].phase, Phase::Active);
    assert_eq!(active[0].realm, replay[0].realm);
    drop((hosting, store));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_live_reservation_can_create_a_relay_seat_and_never_restore_one() {
    use keyline::power::Power;
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let reference = drawers.default_drawer().await.unwrap();
    let (store, id, offered) = offered(&drawers, &reference).await;
    let proxy = Identifier::from_bytes(offered.member.unwrap().0).unwrap();
    let root = Identifier::from_bytes(reference.drawer.node().0).unwrap();
    let place = async |record: &Anchorship| {
        store
            .place_request(id, record, vec![DnodeAddress::iroh("host").unwrap()])
            .await
    };
    // The agreement term is still live. Simulate recovery from a lapsed
    // reservation or a legacy binding with no usable reservation deadline.
    let mut stale = offered.clone();
    for deadline in [Some("1970-01-01T00:00:00Z"), Some("invalid"), None] {
        if let Some(deadline) = deadline {
            stale
                .extra
                .insert("reservationDeadline".into(), deadline.into());
        } else {
            stale.extra.shift_remove("reservationDeadline");
        }
        store.put(id, stale.clone()).await.unwrap();
        assert!(matches!(place(&stale).await, Err(Error::Standing)));
        assert_eq!(node.hive.agent_access_on(proxy, root).await, None);
    }
    store.put(id, offered.clone()).await.unwrap();
    place(&offered).await.unwrap();
    assert_eq!(
        node.hive.agent_access_on(proxy, root).await,
        Some(Power::Relay)
    );
    drawers
        .get(reference)
        .await
        .unwrap()
        .remove_relay(proxy)
        .await
        .unwrap();
    assert!(matches!(place(&offered).await, Err(Error::Standing)));
    assert_eq!(node.hive.agent_access_on(proxy, root).await, None);
    drop((store, drawers));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_incomplete_member_directory_cannot_bootstrap_a_relay_seat() {
    use crate::keyline_drawers::descriptor_doc;
    use crate::keyline_drawers::invites::doc_ops::edit_hydrated;

    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let reference = drawers.default_drawer().await.unwrap();
    let (store, id, pending) = offered(&drawers, &reference).await;
    let proxy = Identifier::from_bytes(pending.member.unwrap().0).unwrap();
    let root = Identifier::from_bytes(reference.drawer.node().0).unwrap();
    let drawer = drawers.get(reference.clone()).await.unwrap();
    let mut changed = drawer.descriptor().clone();
    changed.sensitive_meta = None;
    edit_hydrated(
        &node.hive,
        &reference.descriptor,
        drawer.acting().steward,
        move |tx| descriptor_doc::write(tx, &changed),
    )
    .await
    .unwrap();
    let routes = vec![DnodeAddress::iroh("host").unwrap()];
    let result = store.place_request(id, &pending, routes).await;
    assert!(matches!(result, Err(Error::Standing)), "{result:?}");
    assert_eq!(node.hive.agent_access_on(proxy, root).await, None);
    drop((drawer, store, drawers));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requester_rejects_a_relay_device_that_also_gained_plaintext_access() {
    use big_cabinet_core::drawer::views::MemberLevel;
    use big_cabinet_core::invite::decode_b64url;
    use keyhive_core::contact_card::ContactCard;

    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let reference = drawers.default_drawer().await.unwrap();
    let (store, id, pending) = offered(&drawers, &reference).await;
    let routes = vec![DnodeAddress::iroh("host").unwrap()];
    store
        .place_request(id, &pending, routes.clone())
        .await
        .unwrap();
    let bytes = decode_b64url(pending.device_card.as_deref().unwrap()).unwrap();
    let device = ContactCard::from_bytes(&bytes).unwrap().id().into();
    let drawer = drawers.get(reference).await.unwrap();
    drawer.add_member(device, MemberLevel::Read).await.unwrap();
    assert!(matches!(
        store.place_request(id, &pending, routes).await,
        Err(Error::Standing)
    ));
    drop((drawer, store, drawers));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requester_accepts_withdrawal_after_activation_but_not_a_delayed_activation() {
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let reference = drawers.default_drawer().await.unwrap();
    let (store, id, pending) = offered(&drawers, &reference).await;
    let read = async || {
        store
            .get(id, pending.counterparty.0, Side::Requester)
            .await
            .unwrap()
            .unwrap()
    };
    store
        .advance(id, &pending, Status::Active, None)
        .await
        .unwrap();
    let active = read().await;
    store
        .advance(id, &active, Status::Ended, None)
        .await
        .unwrap();
    assert!(matches!(
        store.advance(id, &pending, Status::Active, None).await,
        Err(Error::Conflict)
    ));
    let ended = read().await;
    assert_eq!(ended.status, Status::Ended);
    assert_eq!(ended.member, pending.member);
    drop((store, drawers));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_non_owner_can_complete_with_a_standing_proxy_even_after_reservation_lapse() {
    let (hive, _, drawers, owner) = crate::keyline_drawers::access::editor_fixture().await;
    let (store, id, mut pending) = offered(&drawers, owner.reference()).await;
    let proxy = Identifier::from_bytes(pending.member.unwrap().0).unwrap();
    let routes = vec![DnodeAddress::iroh("host").unwrap()];
    assert!(matches!(
        store.place_request(id, &pending, routes.clone()).await,
        Err(Error::Standing)
    ));
    owner.add_relay(proxy).await.unwrap();
    store
        .place_request(id, &pending, routes.clone())
        .await
        .unwrap();
    pending
        .extra
        .insert("reservationDeadline".into(), "1970-01-01T00:00:00Z".into());
    store.put(id, pending.clone()).await.unwrap();
    let version = hive.certificate_version().await;
    store
        .place_request(id, &pending, routes.clone())
        .await
        .unwrap();
    assert_eq!(hive.certificate_version().await, version);
    // A binding saved before deadlines were recorded can also resume.
    pending.extra.shift_remove("reservationDeadline");
    store.put(id, pending.clone()).await.unwrap();
    store.place_request(id, &pending, routes).await.unwrap();
    store
        .advance(id, &pending, Status::Active, None)
        .await
        .unwrap();
    assert_eq!(
        store
            .get(id, pending.counterparty.0, Side::Requester)
            .await
            .unwrap()
            .unwrap()
            .status,
        Status::Active
    );
    drop((owner, store, drawers));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_bootstrap_is_private_unserved_and_shared_by_store_handles() {
    use big_cabinet_core::drawer::node::DrawerDescriptor;
    use big_hive::Reach;
    use keyline::power::Power;

    use crate::keyline_drawers::invites::doc_ops;
    use crate::keyline_drawers::signed;

    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let a = Store::for_drawers(&drawers);
    let b = Store::for_drawers(&drawers);
    let (first, second) = tokio::join!(a.document(), b.document());
    let doc = first.unwrap();
    assert_eq!(doc, second.unwrap());
    assert!(a.records().await.unwrap().is_empty());
    assert!(b.get([1; 16], [2; 32], Side::Host).await.unwrap().is_none());
    assert!(drawers.realm_entries().await.unwrap().is_empty());
    let devices = drawers.realms().invite_individuals().await.unwrap();
    assert_eq!(devices.len(), 2);
    assert!(devices.iter().all(|entry| !entry.served));
    let subject = Identifier::from(crate::hive::document_id(&doc).unwrap());
    let grants = node.hive.delegations_about(&[subject]).await;
    let root = grants[&subject]
        .iter()
        .find(|edge| edge.issuer == subject && edge.conveys == Some(Power::Edit))
        .unwrap()
        .audience;
    assert!(grants[&subject].iter().all(|edge| edge.audience == root));
    let drawer = GroupKey(root.to_bytes()).into();
    let descriptor = crate::keyline_drawers::found::descriptor_by_edge(&node.hive, drawer)
        .await
        .unwrap();
    // The private drawer's own roster lists the document, and none of the node's drawers does:
    // `realm_entries` above has no private drawer.
    let roster = doc_ops::read_hydrated(&node.hive, &descriptor, |doc| {
        doc_ops::read_datum::<DrawerDescriptor>(doc, "main")
    })
    .await
    .unwrap()
    .flatten()
    .unwrap()
    .roster
    .unwrap();
    let (key, listed) = test_hive::doc_entry(&doc);
    let stated = signed::read_value(&node.hive, &roster, key).await.unwrap();
    assert_eq!(stated, Some(listed));
    let listing = drawers.datum_set().drawers_listing(&doc).await.unwrap();
    assert_eq!(listing, [drawer]);
    let descriptor = Identifier::from(crate::hive::document_id(&descriptor).unwrap());
    let members = node
        .hive
        .members_of(&[subject, descriptor], Reach::Flattened)
        .await;
    for resource in [subject, descriptor] {
        for local in &devices {
            assert_eq!(
                members[&resource].get(&Identifier::from(local.individual)),
                Some(&Power::Edit)
            );
        }
        for stranger in [node.people[0].steward, node.people[0].device] {
            assert!(!members[&resource].contains_key(&Identifier::from(stranger)));
        }
    }
    drawers
        .realms()
        .set_invite_individual_served(devices[0].individual, true)
        .await
        .unwrap();
    drop((a, b, drawers));
    let reopened = Store::for_drawers(&node.drawers().await);
    assert!(matches!(reopened.document().await, Err(Error::Standing)));
    drop(reopened);
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn private_records_survive_reopen_and_cannot_be_replaced_by_a_shared_copy() {
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let default = drawers.default_drawer().await.unwrap();
    let store = Store::for_drawers(&drawers);
    let req = request(1);
    let caller = [1; 32];
    let (a, b) = tokio::join!(
        store.reserve(caller, &req, 1),
        store.reserve(caller, &req, 2)
    );
    let row = a.unwrap();
    assert_eq!(row, b.unwrap());
    assert_eq!(row.id, req.request);
    assert_eq!(row.caller, caller);
    let document = store.document().await.unwrap();
    assert!(
        !drawers
            .datum_set()
            .listed(default.drawer)
            .await
            .unwrap()
            .contains(&document)
    );
    let mut record = store
        .get(row.id, caller, Side::Host)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(record.status, Status::Requested);
    assert!(record.member.is_none() && record.contact.is_none() && record.nodes.is_empty());
    let key = Store::key(row.id, caller, Side::Host);
    assert_eq!(Store::parse_key(&key), Some((row.id, caller, Side::Host)));
    record.status = Status::Ended;
    let decoy = drawers.create_owned(default.drawer, "Decoy").await.unwrap();
    crate::keyline_drawers::signed::edit(
        &node.hive,
        drawers.realm(default.drawer).await.unwrap().device,
        &decoy,
        vec![(key, serde_json::to_value(&record).unwrap())],
    )
    .await
    .unwrap();
    record.side = Side::Requester;
    store.put(row.id, record.clone()).await.unwrap();
    drop(store);
    drop(drawers);

    let store = Store::for_drawers(&node.drawers().await);
    assert_eq!(store.document().await.unwrap(), document);
    assert_eq!(
        store.get(row.id, caller, Side::Requester).await.unwrap(),
        Some(record)
    );
    assert_eq!(store.records().await.unwrap().len(), 2);
    assert_eq!(store.reserve(caller, &req, 10).await.unwrap(), row);
    let changed = RequestAnchoring {
        introducer: [3; 32],
        ..req
    };
    assert!(matches!(
        store.reserve(caller, &changed, 11).await,
        Err(Error::Conflict)
    ));
    let deadline = row.deadline;
    assert!(deadline < row.request.expires_at_ms);
    assert_eq!(
        store
            .reserve(caller, &row.request, deadline)
            .await
            .unwrap()
            .phase,
        Phase::Expired
    );
    assert!(matches!(
        store.bind(&row, GroupKey([1; 32]), deadline).await,
        Err(Error::Conflict)
    ));
    assert!(store.live(deadline).await.unwrap().is_empty());
    drop(store);
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsigned_withdrawal_cannot_release_capacity_or_change_status() {
    use crate::keyline_drawers::invites::doc_ops;
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let store = Store::for_drawers(&drawers);
    let row = store.reserve([1; 32], &request(1), 1).await.unwrap();
    let doc = store.document().await.unwrap();
    let device = drawers.anchoring_configuration.get().unwrap().1;
    let key = Store::key(row.id, row.caller, Side::Host);
    let mut record = store
        .get(row.id, row.caller, Side::Host)
        .await
        .unwrap()
        .unwrap();
    record.status = Status::Ended;
    // A real Hive edit but no new datum signature. Neither point reads nor the
    // capacity snapshot may take this value (or mistake rejection for absence).
    doc_ops::edit_hydrated(&node.hive, &doc, device, move |tx| {
        doc_ops::write_datum(tx, std::str::from_utf8(key.slot_bytes()).unwrap(), &record)
    })
    .await
    .unwrap();
    assert!(matches!(
        store.status(row.caller, row.id, 2).await,
        Err(Error::Host(_))
    ));
    assert!(matches!(
        store.reserve([2; 32], &request(2), 3).await,
        Err(Error::Host(_))
    ));
    drop((store, drawers));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn strangers_can_reuse_an_id_but_not_anothers_binding_or_authority() {
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let store = Store::for_drawers(&drawers);
    let mut hosting = super::Hosting::new(drawers);
    let req = request(1);
    let one = store.reserve([1; 32], &req, 1).await.unwrap();
    assert!(matches!(
        store.status([2; 32], one.id, 1).await,
        Err(Error::Denied)
    ));
    assert!(matches!(
        store.activate(&one, || 2).await,
        Err(Error::Conflict)
    ));
    let two = store.reserve([2; 32], &req, 3).await.unwrap();
    assert_eq!(one.realm, two.realm);
    let proxy = hosting.offer(&one, 4).await.unwrap().group;
    assert!(matches!(
        store.bind(&one, GroupKey([5; 32]), 4).await,
        Err(Error::Conflict)
    ));
    let bound = store.bind(&one, proxy, 4).await.unwrap();
    assert_eq!(store.bind(&one, proxy, 5).await.unwrap(), bound);
    assert!(matches!(
        store.bind(&bound, GroupKey([5; 32]), 6).await,
        Err(Error::Conflict)
    ));
    let active = store.activate(&bound, || 7).await.unwrap();
    assert_eq!(store.activate(&bound, || 8).await.unwrap(), active);
    assert_eq!(active.deadline, req.expires_at_ms);
    assert!(matches!(
        store.withdraw(&one, 9).await,
        Err(Error::Conflict)
    ));
    let ended = store.withdraw(&active, 10).await.unwrap();
    assert_eq!(ended.phase, Phase::Withdrawn);
    assert_eq!(store.reserve(one.caller, &req, 11).await.unwrap(), ended);
    assert!(matches!(
        store.activate(&bound, || 12).await,
        Err(Error::Conflict)
    ));
    assert_eq!(store.live(13).await.unwrap(), [two]);
    let next = store.reserve(one.caller, &request(2), 14).await.unwrap();
    let next = store.bind(&next, proxy, 15).await.unwrap();
    let active = store.activate(&next, || 16).await.unwrap();
    assert_eq!(store.status(one.caller, one.id, 17).await.unwrap(), ended);
    assert_eq!(
        store.status(one.caller, next.id, 300_014).await.unwrap(),
        active
    );
    assert_eq!(
        store
            .status(one.caller, next.id, active.deadline)
            .await
            .unwrap()
            .phase,
        Phase::Expired
    );
    assert!(matches!(
        store.activate(&next, || active.deadline).await,
        Err(Error::Conflict)
    ));
    drop((hosting, store));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_handles_cannot_spend_the_last_global_bytes_twice() {
    let policy = super::store::HostLimits {
        max_term_ms: 30 * 86_400_000,
        reservation_ms: 300_000,
        max_reservations: 8,
        requests_per_minute: 12,
        per_agreement: Limits {
            bytes: 4 * 1024 * 1024,
            objects: 1000,
            concurrent: 4,
        },
        total: Limits {
            bytes: 16 * 1024 * 1024,
            objects: 4000,
            concurrent: 32,
        },
    };
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let a = Store::for_drawers(&drawers);
    let b = Store::for_drawers(&drawers);
    let mut hosting = super::Hosting::new(drawers);
    let mut req = request(1);
    req.limits.bytes = policy.per_agreement.bytes;
    for caller in 1..=3 {
        let row = a.reserve_with([caller; 32], &req, 1, policy).await.unwrap();
        let proxy = hosting.offer(&row, 2).await.unwrap().group;
        let bound = a.bind(&row, proxy, 2).await.unwrap();
        a.activate(&bound, || 3).await.unwrap();
    }
    let (one, two) = tokio::join!(
        a.reserve_with([4; 32], &req, 10, policy),
        b.reserve_with([5; 32], &req, 10, policy)
    );
    let (winner, loser) = match (one, two) {
        (Ok(row), Err(Error::Capacity)) => (row, [5; 32]),
        (Err(Error::Capacity), Ok(row)) => (row, [4; 32]),
        other => panic!("expected a single reservation: {other:?}"),
    };
    assert_eq!(
        b.reserve_with(winner.caller, &req, 11, policy)
            .await
            .unwrap(),
        winner
    );
    assert_eq!(a.live(12).await.unwrap().len(), 4);
    assert!(matches!(
        a.reserve_with(loser, &req, 13, policy).await,
        Err(Error::Capacity)
    ));
    b.withdraw(&winner, 14).await.unwrap();
    a.reserve_with(loser, &req, 15, policy).await.unwrap();
    drop((hosting, a, b));
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn terms_slots_and_rate_are_bounded_even_across_callers_and_withdrawals() {
    let policy = super::store::HostLimits {
        max_term_ms: 30 * 86_400_000,
        reservation_ms: 300_000,
        max_reservations: 8,
        requests_per_minute: 12,
        per_agreement: Limits {
            bytes: 4 * 1024 * 1024,
            objects: 1000,
            concurrent: 4,
        },
        total: Limits {
            bytes: 16 * 1024 * 1024,
            objects: 4000,
            concurrent: 32,
        },
    };
    let node = test_hive::node(1).await;
    let store = Store::for_drawers(&node.drawers().await);
    let mut req = request(1);
    req.expires_at_ms = i64::MAX;
    assert!(matches!(
        store.reserve([1; 32], &req, 1).await,
        Err(Error::Terms)
    ));
    req.expires_at_ms = super::store::DEFAULT_LIMITS.max_term_ms + 2;
    assert!(matches!(
        store.reserve([1; 32], &req, 1).await,
        Err(Error::Terms)
    ));
    req = request(1);
    req.limits.objects = super::store::DEFAULT_LIMITS.per_agreement.objects + 1;
    assert!(matches!(
        store.reserve([1; 32], &req, 1).await,
        Err(Error::Terms)
    ));
    let req = request(1);
    let mut rows = Vec::new();
    for caller in 1..=8 {
        rows.push(
            store
                .reserve_with([caller; 32], &req, 1, policy)
                .await
                .unwrap(),
        );
    }
    assert!(matches!(
        store.reserve_with([9; 32], &req, 2, policy).await,
        Err(Error::Capacity)
    ));
    for row in rows {
        store.withdraw(&row, 3).await.unwrap();
    }
    for caller in 9..=12 {
        store
            .reserve_with([caller; 32], &req, 4, policy)
            .await
            .unwrap();
    }
    assert!(matches!(
        store.reserve_with([13; 32], &req, 5, policy).await,
        Err(Error::Capacity)
    ));
    assert_eq!(
        store
            .reserve_with([12; 32], &req, 6, policy)
            .await
            .unwrap()
            .phase,
        Phase::Reserved
    );
    store
        .reserve_with([13; 32], &req, 60_001, policy)
        .await
        .unwrap();
    drop(store);
    node.hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_is_not_asked_to_keep_the_nodes_own_drawer() {
    let node = test_hive::node(1).await;
    let drawers = node.drawers().await;
    let placement = Placement::system(Arc::clone(&drawers)).await.unwrap();
    let system = placement.reference().clone();
    let device = drawers.realm(system.drawer).await.unwrap().device;
    let store = Store::for_drawers(&drawers);
    let host = node
        .hive
        .local_keyhive_contact_card(node.people[0].device)
        .await;
    let asked = store
        .request(
            &host,
            DnodeAddress::iroh("host").unwrap(),
            RequestAnchoring {
                reference: system.clone(),
                introducer: Identifier::from(device).to_bytes(),
                expires_at_ms: Timestamp::now().as_millisecond() + 600_000,
                ..request(1)
            },
        )
        .await;
    assert!(
        matches!(
            &asked,
            Err(Error::Host(error))
                if matches!(**error, HostError::Realm(RealmError::System(drawer)) if drawer == system.drawer)
        ),
        "{asked:?}"
    );
    assert!(store.records().await.unwrap().is_empty());
    drop((placement, store, drawers));
    node.hive.shutdown().await;
}
