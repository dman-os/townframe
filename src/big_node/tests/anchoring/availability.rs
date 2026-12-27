use std::time::Duration;

use big_blobs_core::BlobId;
use big_blobs_core::CipherBlob;
use big_cabinet::hive::document_id;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::views::MemberLevel;

use super::*;
use crate::tests::harness::Topology;

async fn introduce(cluster: &Cluster, req: &RequestAnchoring) -> Anchorship {
    let owner = &cluster.node(0).core;
    let host = &cluster.node(2).core;
    let ticket = host.peers.as_ref().unwrap().node_ticket();
    let key = ticket.card.id().to_bytes();
    owner.request_anchoring(ticket, req.clone()).await.unwrap();
    let active = owner.wait_anchored(key, req.request).await.unwrap();
    assert_eq!(active.status, Status::Active);
    let open = owner
        .drawers
        .drawers
        .get(req.reference.clone())
        .await
        .unwrap();
    let member = &cluster.node(1).core;
    let local = member
        .realm_card(req.reference.drawer)
        .await
        .unwrap()
        .id()
        .into();
    let mut pairs = member.peers.as_ref().unwrap().live_pairs();
    let mut incoming = host.peers.as_ref().unwrap().live_pairs();
    // Use the private record only as the oracle. Bob has no hosting ticket,
    // and must discover the device from the host's own public announcement.
    assert!(member.anchorship(key, req.request).await.unwrap().is_none());
    let card =
        big_cabinet_core::invite::decode_b64url(active.device_card.as_deref().unwrap()).unwrap();
    let remote = keyhive_core::contact_card::ContactCard::from_bytes(&card)
        .unwrap()
        .id()
        .into();
    tracing::info!("STEP waiting for Bob to discover the announcing host");
    while !pairs.borrow().contains_key(&(local, remote))
        || !incoming.borrow().contains_key(&(remote, local))
    {
        tokio::select! {
            changed = pairs.changed() => changed.unwrap(),
            changed = incoming.changed() => changed.unwrap(),
        }
    }
    assert_eq!(
        incoming.borrow()[&(remote, local)].0,
        big_node_core::peers::Direction::Incoming
    );
    assert!(
        host.hive
            .agent_access_on(remote, document_id(open.manager_meta_doc()).unwrap().into())
            .await
            .is_none()
    );
    active
}

async fn placed(writer: &BigNode, host: &BigNode, note: &DocId) {
    let id = document_id(note).unwrap();
    let required = writer.core.hive.tree_heads(&id).await.unwrap();
    assert!(!required.is_empty());
    let mut moves = host.core.hive.moves();
    while host.core.hive.tree_heads(&id).await.as_ref() != Some(&required) {
        moves.changed().await.unwrap();
    }
    assert!(
        host.core
            .peers
            .as_ref()
            .unwrap()
            .live_pairs()
            .borrow()
            .values()
            .all(|(d, _)| *d == big_node_core::peers::Direction::Incoming)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reader_recovers_unseen_note_and_pin_after_host_restart() {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    cluster.connect(Topology::Star).await;
    let private = cluster.share_drawer(0, &[]).await;
    let secret = cluster.create_note(0, &private, "not hosted").await;
    let drawer = cluster.share_drawer(0, &[]).await;
    cluster.admit(0, 1, &drawer, MemberLevel::Edit).await;
    cluster.mirror_blobs(1, &drawer).await;
    let note = cluster.create_note(0, &drawer, "before").await;
    cluster.note_is(1, &note, "main", "before").await;
    let original = cluster
        .node(1)
        .core
        .hive
        .tree_heads(&document_id(&note).unwrap())
        .await
        .unwrap();
    let plain = b"only the review participants read this attachment";
    let info = crate::tests::blob_caps::put_bytes(cluster.node(0), plain).await;
    let mut req = request(cluster.node(0), &drawer, 9).await;
    req.limits.bytes = 4 << 20;
    let active = introduce(&cluster, &req).await;
    let ticket = cluster.node(2).core.peers.as_ref().unwrap().node_ticket();
    let peers = cluster.node(0).core.peers.as_ref().unwrap();
    let accepted = peers
        .anchor_complete(ticket, req.request, Duration::ZERO)
        .await
        .unwrap();
    let Outcome::Active { service, .. } = &accepted else {
        panic!("expected an active agreement");
    };
    assert!(crate::tests::relay::holds(cluster.node(1), service).await);
    for i in [1, 2] {
        assert!(
            cluster
                .node(i)
                .core
                .blobs
                .service
                .stat(&info.blob_id)
                .await
                .unwrap()
                .is_none()
        );
    }
    cluster.stop(1).await;
    let message = format!("review attachment {}", info.blob_id);
    cluster.update_note(0, &note, "main", &message).await;
    placed(cluster.node(0), cluster.node(2), &note).await;
    let host = &cluster.node(2).core;
    assert_ne!(
        host.hive
            .tree_heads(&document_id(&note).unwrap())
            .await
            .unwrap(),
        original
    );
    assert!(
        big_cabinet::hive::readers(&host.hive, &note)
            .await
            .is_empty()
    );
    assert!(
        host.blobs
            .service
            .stat(&info.blob_id)
            .await
            .unwrap()
            .is_none()
    );
    // Filing the attachment lets the document worker derive the encrypted
    // representation. Its digest, not the upload's, is the inventory pin. The
    // corresponding JWK only travels inside the protected attachment document.
    let alice = cluster.node(0);
    let attachment =
        crate::tests::blobs::transfer::file_blob_doc(alice, drawer.id(), "pin-ciphertext", &info)
            .await;
    let key = DatumKey::from_text(CipherBlob::ID, "main").unwrap();
    let mut moves = alice.core.hive.moves();
    let cipher: CipherBlob = loop {
        let datums = crate::tests::blobs::all_datums(alice, &attachment)
            .await
            .datums;
        if let Some(DatumRead::Accepted { value, .. }) = datums.get(&key) {
            break serde_json::from_value(value.clone()).unwrap();
        }
        moves.changed().await.unwrap();
    };
    let digest: BlobId = cipher.representation.digest.parse().unwrap();
    assert_ne!(digest, info.blob_id);
    tracing::info!(%digest, "STEP waiting for protected attachment history");
    placed(alice, cluster.node(2), &attachment).await;
    assert!(
        big_cabinet::hive::readers(&host.hive, &attachment)
            .await
            .is_empty()
    );
    let read_cipher = async |node: &BigNode| {
        let bytes = node
            .core
            .blobs
            .service
            .read_all(&digest, cipher.representation.length_octets)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes.len() as u64, cipher.representation.length_octets);
        assert_ne!(bytes, plain);
        bytes
    };
    let inventory = cluster
        .node(0)
        .core
        .drawers
        .drawers
        .get(drawer.reference.clone())
        .await
        .unwrap()
        .descriptor()
        .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
        .unwrap()
        .clone();
    let retained = async |cluster: &Cluster| {
        let mut changes = cluster
            .node(2)
            .core
            .blob_workers
            .mirrors
            .subscribe_changes();
        let owner = format!("inventory:{inventory}:{digest}");
        loop {
            let rows = cluster
                .sql(2)
                .query(
                    include_str!(
                        "../../../big_blobs/ownership/sqlite/queries/owner_for_digest.sql"
                    ),
                    (digest.to_string(),),
                )
                .await
                .unwrap()
                .all::<String>()
                .unwrap();
            if rows.contains(&owner) {
                break;
            }
            changes.changed().await.unwrap();
        }
        let relay = cluster.node(2);
        assert!(
            relay
                .core
                .blobs
                .service
                .stat(&info.blob_id)
                .await
                .unwrap()
                .is_none()
        );
        read_cipher(relay).await
    };
    drop(moves);
    tracing::info!("STEP waiting for durable inventory ownership");
    let ciphertext = retained(&cluster).await;
    cluster.stop(0).await;
    cluster.stop(2).await;
    tracing::info!("STEP reopening the host alone");
    cluster.restart(2).await;
    assert_eq!(retained(&cluster).await, ciphertext);
    tracing::info!("STEP reopening Bob without Alice");
    cluster.restart(1).await;
    cluster.note_is(1, &note, "main", &message).await;
    let bob = cluster.node(1);
    tracing::info!("STEP waiting for Bob to decrypt the attachment");
    let mut changes = bob.core.blob_workers.mirrors.subscribe_changes();
    let recovered = loop {
        if let Some(data) = bob
            .core
            .blobs
            .service
            .read_all(&info.blob_id, info.length_octets)
            .await
            .unwrap()
        {
            break data;
        }
        changes.changed().await.unwrap();
    };
    assert_eq!(recovered, plain);
    assert_eq!(read_cipher(bob).await, ciphertext);
    for i in [1, 2] {
        assert!(!crate::tests::relay::holds(cluster.node(i), &secret).await);
    }
    tracing::info!("STEP waiting for the reply via the host");
    cluster
        .update_note(1, &note, "main", "reply while Alice slept")
        .await;
    placed(cluster.node(1), cluster.node(2), &note).await;
    cluster.stop(1).await;
    cluster.restart(0).await;
    cluster
        .note_is(0, &note, "main", "reply while Alice slept")
        .await;
    let ticket = cluster.node(2).core.peers.as_ref().unwrap().node_ticket();
    let owner = &cluster.node(0).core;
    let resumed = owner
        .anchorship(ticket.card.id().to_bytes(), req.request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed.status, Status::Active);
    assert_eq!(resumed.member, active.member);
    assert_eq!(resumed.device_card, active.device_card);
    let proxy = Identifier::from_bytes(resumed.member.unwrap().0).unwrap();
    let root = Identifier::from_bytes(drawer.id().node().0).unwrap();
    assert!(owner.hive.agent_access_on(proxy, root).await.is_some());
    // Only reauthenticate for the administrative query *after* recovering
    // Bob's reply without a manual dial. Restart must not replace the service.
    let peers = owner.peers.as_ref().unwrap();
    peers.connect(ticket.clone()).await.unwrap();
    let Outcome::Active {
        terms,
        service: resumed,
        ..
    } = peers
        .anchor_complete(ticket, req.request, Duration::ZERO)
        .await
        .unwrap()
    else {
        panic!("expected the agreement to remain active after restart");
    };
    assert_eq!(terms, req);
    assert_eq!(&resumed, service);
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_sponsors_share_one_proxy_until_the_last_withdrawal() {
    use big_node_core::anchoring::now_ms;
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    cluster.connect(Topology::Star).await;
    let drawer = cluster.share_drawer(0, &[1]).await;
    let note = cluster.create_note(0, &drawer, "first").await;
    let req = request(cluster.node(0), &drawer, 8).await;
    let active = introduce(&cluster, &req).await;
    let ticket = cluster.node(2).core.peers.as_ref().unwrap().node_ticket();
    let host = ticket.card.id().to_bytes();
    // Same request ID, different authenticated caller. Bob can spend his own
    // reservation but cannot grant the proxy another seat.
    let bob = &cluster.node(1).core;
    let second = request(cluster.node(1), &drawer, 8).await;
    bob.request_anchoring(ticket.clone(), second).await.unwrap();
    let other = bob.wait_anchored(host, req.request).await.unwrap();
    assert_eq!(other.member, active.member);
    assert_eq!(other.device_card, active.device_card);
    placed(cluster.node(0), cluster.node(2), &note).await;

    // Same endpoint and same host, but only Bob's drawer device is a reader.
    // Sponsorship and a simultaneous authorized session confer no visibility.
    let peers = bob.peers.as_ref().unwrap();
    let member = bob.realm_card(drawer.id()).await.unwrap().id();
    peers
        .connect_realm(ticket.addr.clone(), member, ticket.card.clone())
        .await
        .unwrap();
    let cards = peers
        .discover_hosted_devices(&ticket, member, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(cards.len(), 1, "two sponsors back just one device");
    assert_eq!(
        cards[0].to_bytes(),
        big_cabinet_core::invite::decode_b64url(active.device_card.as_deref().unwrap()).unwrap()
    );
    assert!(
        peers
            .discover_hosted_devices(&ticket, peers.node_ticket().card.id(), Duration::ZERO)
            .await
            .unwrap()
            .is_empty()
    );
    cluster.stop(2).await;
    cluster.restart(2).await;
    let relay = &cluster.node(2).core;
    let store = Store::for_drawers(&relay.drawers.drawers);
    let mut pairs = relay.peers.as_ref().unwrap().live_pairs();
    let remote: Identifier = cards[0].id().into();
    pairs
        .wait_for(|pairs| pairs.keys().filter(|(ours, _)| *ours == remote).count() == 2)
        .await
        .unwrap();
    let caller = |i| {
        cluster
            .node(i)
            .core
            .peers
            .as_ref()
            .unwrap()
            .node_ticket()
            .card
            .id()
            .to_bytes()
    };
    let a = store
        .status(caller(0), req.request, now_ms())
        .await
        .unwrap();
    let b = store
        .status(caller(1), req.request, now_ms())
        .await
        .unwrap();
    assert_eq!(a.realm, b.realm);
    assert_eq!(a.phase, Phase::Active);
    assert_eq!(b.phase, Phase::Active);
    let ticket = relay.peers.as_ref().unwrap().node_ticket();
    let peers = cluster.node(1).core.peers.as_ref().unwrap();
    peers
        .connect_realm(ticket.addr.clone(), member, ticket.card.clone())
        .await
        .unwrap();
    store.withdraw(&a, now_ms()).await.unwrap();
    cluster.update_note(0, &note, "main", "still backed").await;
    placed(cluster.node(0), cluster.node(2), &note).await;
    let remaining = peers
        .discover_hosted_devices(&ticket, member, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id(), cards[0].id());
    store.withdraw(&b, now_ms()).await.unwrap();
    // The private withdrawal is effective even if its Walk notification
    // hasn't retired the cached reason yet.
    assert!(
        peers
            .discover_hosted_devices(&ticket, member, Duration::ZERO)
            .await
            .unwrap()
            .is_empty()
    );
    pairs
        .wait_for(|pairs| pairs.keys().all(|(ours, _)| *ours != remote))
        .await
        .unwrap();
    assert!(store.live(now_ms()).await.unwrap().is_empty());
    drop(store);
    // Losing the realm session must trigger an authenticated status read.
    // Neither sponsor resubmits, and neither can infer withdrawal from a
    // disconnect alone (the earlier host restart used the same path).
    for i in [0, 1] {
        let requester = &cluster.node(i).core;
        let mut moves = requester.hive.moves();
        loop {
            let record = requester
                .anchorship(host, req.request)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(record.member, active.member);
            if record.status == Status::Ended {
                break;
            }
            moves.changed().await.unwrap();
        }
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn over_quota_host_still_serves_held_history_to_an_authorized_reader() {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    cluster.connect(Topology::Star).await;
    let drawer = cluster.share_drawer(0, &[1]).await;
    let note = cluster.create_note(0, &drawer, "before").await;
    cluster.note_is(1, &note, "main", "before").await;
    let req = request(cluster.node(0), &drawer, 5).await;
    let active = introduce(&cluster, &req).await;
    cluster.stop(1).await;
    let alice = cluster.node(0);
    let relay = cluster.node(2);
    let peers = alice.core.peers.as_ref().unwrap();
    let ticket = relay.core.peers.as_ref().unwrap().node_ticket();
    let reservation = peers
        .anchor_request(ticket.clone(), req.clone())
        .await
        .unwrap();
    let offer = reservation.offer.unwrap();
    assert_eq!(Some(offer.group), active.member);
    cluster
        .update_note(0, &note, "main", "held before quota")
        .await;
    placed(alice, relay, &note).await;

    // Wait for the host's pin manifest, not merely Alice's upload or the
    // attachment history. The manifest alone must exceed the byte limit.
    let limits = req.limits;
    let inventory = alice
        .core
        .drawers
        .drawers
        .get(drawer.reference.clone())
        .await
        .unwrap()
        .descriptor()
        .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
        .unwrap()
        .clone();
    let mirrors = &relay.core.blob_workers.mirrors;
    let mut pins = mirrors.subscribe_changes();
    let oversized =
        crate::tests::blob_caps::put_bytes(alice, &vec![7; limits.bytes as usize + 1]).await;
    crate::tests::blobs::transfer::file_blob_doc(
        alice,
        drawer.id(),
        "exceeds-agreement",
        &oversized,
    )
    .await;
    while mirrors
        .pin_reservation(&inventory, limits.objects, limits.bytes)
        .await
        .unwrap()
        .is_some()
    {
        pins.changed().await.unwrap();
    }
    assert!(
        mirrors
            .pin_reservation(&inventory, limits.objects, u64::MAX)
            .await
            .unwrap()
            .unwrap()
            .bytes()
            > limits.bytes
    );
    // Reconciliation runs between these two calls. The reservation and its
    // grant still stand, but the host cannot commit to further catch-up.
    let replay = peers
        .anchor_request(ticket.clone(), req.clone())
        .await
        .unwrap();
    assert_eq!(replay.offer.unwrap().proof, offer.proof);
    assert_eq!(
        peers
            .anchor_complete(ticket, req.request, Duration::ZERO)
            .await
            .unwrap(),
        Outcome::Blocked
    );
    let proxy = Identifier::from_bytes(offer.group.0).unwrap();
    let root = Identifier::from_bytes(drawer.id().node().0).unwrap();
    assert!(alice.core.hive.agent_access_on(proxy, root).await.is_some());

    // Neither retention on disk nor a successful RPC proves service. Bob was
    // stopped for the entire edit and now has only the blocked host to ask.
    cluster.stop(0).await;
    cluster.restart(1).await;
    cluster.note_is(1, &note, "main", "held before quota").await;
    cluster.stop_all().await;
}
