use super::super::harness::Cluster;
use super::super::harness::SharedDrawer;
use super::super::harness::Topology;
use super::*;
use big_blobs_core::BlobId;
use big_blobs_core::CipherBlob;
use big_cabinet::hive::document_id;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::views::MemberLevel;

async fn introduce(cluster: &Cluster, drawer: &SharedDrawer) {
    let owner = &cluster.node(0).core;
    let host = &cluster.node(2).core;
    let ticket = host.peers.as_ref().unwrap().node_ticket();
    let principal = owner
        .peers
        .as_ref()
        .unwrap()
        .node_ticket()
        .card
        .id()
        .to_bytes();
    let store = Store::for_drawers(&host.drawers.drawers);
    let until = big_node_core::anchoring::now_ms() + 900_000;
    let limits = Limits {
        bytes: 8 << 20,
        objects: 32,
        concurrent: 1,
    };
    store
        .configure(Allowance {
            id: [8; 16],
            principal,
            expires_at_ms: until,
            reservation_ms: 300_000,
            slots: 1,
            capacity: limits,
            enabled: true,
        })
        .await
        .unwrap();
    let request = RequestAnchoring {
        allowance: [8; 16],
        request: [9; 16],
        reference: drawer.reference.clone(),
        introducer: owner.realm_card(drawer.id()).await.unwrap().id().to_bytes(),
        expires_at_ms: until,
        limits,
    };
    let mut changes = store.changes();
    let first = owner
        .sponsor(ticket.clone(), request.clone())
        .await
        .unwrap();
    assert!(matches!(first, Outcome::Pending | Outcome::Active { .. }));
    while !store
        .live(big_node_core::anchoring::now_ms())
        .await
        .unwrap()
        .iter()
        .any(|r| r.phase == Phase::Active)
    {
        changes.changed().await.unwrap();
    }
    let Outcome::Active { service, .. } = owner.sponsor(ticket, request).await.unwrap() else {
        panic!("active agreement expected")
    };
    let intent = Store::for_drawers(&owner.drawers.drawers)
        .intents()
        .await
        .unwrap()
        .pop()
        .unwrap();
    let binding =
        big_cabinet::keyline_drawers::anchoring::Sponsorship::load(&owner.drawers.drawers, &intent)
            .await
            .unwrap()
            .unwrap();
    let mut moves = owner.hive.moves();
    while !super::super::relay::holds(cluster.node(0), &service).await {
        moves.changed().await.unwrap();
    }
    let mut open = owner
        .drawers
        .drawers
        .get(drawer.reference.clone())
        .await
        .unwrap();
    open.endorse_anchor(
        binding.proxy,
        service.clone(),
        big_node_core::anchoring::now_ms(),
    )
    .await
    .unwrap();
    let member = &cluster.node(1).core;
    let local = member.realm_card(drawer.id()).await.unwrap().id().into();
    let mut pairs = member.peers.as_ref().unwrap().live_pairs();
    let mut incoming = host.peers.as_ref().unwrap().live_pairs();
    let contacts = open
        .anchor_contacts(big_node_core::anchoring::now_ms())
        .await
        .unwrap();
    let card = big_cabinet_core::invite::decode_b64url(&contacts[0].device_card).unwrap();
    let remote = keyhive_core::contact_card::ContactCard::from_bytes(&card)
        .unwrap()
        .id()
        .into();
    tracing::info!("STEP waiting for Bob to discover the endorsed host");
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
    let info = super::super::blob_caps::put_bytes(cluster.node(0), plain).await;
    introduce(&cluster, &drawer).await;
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
        super::super::blobs::transfer::file_blob_doc(alice, drawer.id(), "pin-ciphertext", &info)
            .await;
    let key = DatumKey::from_text(CipherBlob::ID, "main").unwrap();
    let mut moves = alice.core.hive.moves();
    let cipher: CipherBlob = loop {
        let datums = super::super::blobs::all_datums(alice, &attachment)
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
        assert!(!super::super::relay::holds(cluster.node(i), &secret).await);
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
    cluster.stop_all().await;
}
