mod availability;

use super::*;
use big_cabinet::keyline_drawers::anchoring::Allowance;
use big_cabinet::keyline_drawers::anchoring::Phase;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_node_core::peers::PeersConfig;

#[tokio::test(flavor = "multi_thread")]
async fn only_the_authorized_administrative_pair_can_enroll() {
    utils_rs::testing::setup_tracing_once();
    let runtime = SqliteRuntime::new(Default::default());
    let boot = async |seed: u8, accept_anchoring: bool| {
        let mut cfg = config(secrets().await, runtime.ephemeral(&[]).unwrap());
        cfg.identity_seed = [seed; 32];
        cfg.peers = Some(PeersConfig {
            loopback_only: true,
            accept_anchoring,
            ..Default::default()
        });
        BigNode::boot(cfg).await.unwrap()
    };
    let owner_keys = secrets().await;
    let home = tempfile::tempdir().unwrap();
    let owner = async || {
        let bindings = Bindings::in_directory(&runtime, home.path()).await.unwrap();
        let mut cfg = config(Arc::clone(&owner_keys), bindings.sql);
        cfg.blob_storage = bindings.blobs;
        cfg.identity_seed = [180; 32];
        cfg.peers = Some(PeersConfig {
            loopback_only: true,
            ..Default::default()
        });
        BigNode::boot(cfg).await.unwrap()
    };
    let (alice, a_stop) = owner().await;
    let (relay, r_stop) = boot(181, true).await;
    let (bob, b_stop) = boot(182, false).await;
    let a = alice.core.peers.as_ref().unwrap();
    let r = relay.core.peers.as_ref().unwrap();
    let b = bob.core.peers.as_ref().unwrap();
    let drawer = alice.core.drawers.drawers.default_drawer().await.unwrap();
    let deadline = big_node_core::anchoring::now_ms() + 600_000;
    let note = create(
        &alice,
        "prior-to-sponsorship",
        json!({"$type":NOTE,"value":"unseen history"}),
    )
    .await
    .doc_id;
    let owned = create_at(
        &alice,
        format!("owned {}", drawer.drawer),
        "owned-before-sponsorship",
        json!({"$type":NOTE,"value":"owned history"}),
    )
    .await
    .doc_id;
    let limits = Limits {
        bytes: 4_194_304,
        objects: 16,
        concurrent: 1,
    };
    let req = RequestAnchoring {
        allowance: [1; 16],
        request: [2; 16],
        reference: drawer.clone(),
        introducer: alice
            .core
            .realm_card(drawer.drawer)
            .await
            .unwrap()
            .id()
            .to_bytes(),
        expires_at_ms: deadline,
        limits,
    };
    let store = Store::for_drawers(&relay.core.drawers.drawers);
    let allowance = Allowance {
        id: req.allowance,
        principal: a.node_ticket().card.id().to_bytes(),
        capacity: limits,
        slots: 1,
        reservation_ms: 300_000,
        expires_at_ms: deadline,
        enabled: true,
    };
    store.configure(allowance.clone()).await.unwrap();
    a.connect(b.node_ticket()).await.unwrap();
    assert!(
        a.anchor_request(b.node_ticket(), req.clone())
            .await
            .is_err()
    );
    assert!(
        a.anchor_request(r.node_ticket(), req.clone())
            .await
            .is_err()
    );
    b.connect(r.node_ticket()).await.unwrap();
    assert!(
        b.anchor_request(r.node_ticket(), req.clone())
            .await
            .is_err()
    );
    a.connect(r.node_ticket()).await.unwrap();
    let reservation = a
        .anchor_request(r.node_ticket(), req.clone())
        .await
        .unwrap();
    let id = reservation.id;
    assert_eq!(
        a.anchor_request(r.node_ticket(), req.clone())
            .await
            .unwrap()
            .id,
        id
    );
    assert_eq!(
        a.anchor_complete(r.node_ticket(), id).await.unwrap(),
        Outcome::Pending
    );
    assert!(b.anchor_complete(r.node_ticket(), id).await.is_err());
    // Do not call complete to start the work. Observe the durable transition first.
    alice
        .core
        .admit_anchor(r.node_ticket(), &req, &reservation)
        .await
        .unwrap();
    let mut changes = store.changes();
    loop {
        if store
            .status(allowance.principal, id, big_node_core::anchoring::now_ms())
            .await
            .unwrap()
            .phase
            == Phase::Active
        {
            break;
        }
        changes.changed().await.unwrap();
    }
    let accepted = a.anchor_complete(r.node_ticket(), id).await.unwrap();
    assert!(matches!(accepted, Outcome::Active { .. }));
    assert_eq!(
        a.anchor_complete(r.node_ticket(), id).await.unwrap(),
        accepted
    );
    let mut moved = relay.core.hive.moves();
    for doc in [&owned, &note] {
        while !super::relay::holds(&relay, doc).await {
            moved.changed().await.unwrap();
        }
    }
    assert!(
        try_mint_capability(
            &relay,
            Authorization::identity(relay.core.drawers_actor.capability),
            DocScope {
                read: DocScope::read_all([note]),
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(
        r.live_pairs()
            .borrow()
            .values()
            .all(|(direction, _)| *direction == big_node_core::peers::Direction::Incoming)
    );
    let admin = a.node_ticket().card.id().into();
    shutdown(alice, a_stop).await;
    r.wait_disconnected(&admin).await;
    let (alice, a_stop) = owner().await;
    let a = alice.core.peers.as_ref().unwrap();
    // Even a new authenticated drawer session at the same endpoint is not the
    // old administrative pair. Replaying the old stamp cannot spend or inspect.
    let local = alice.core.realm_card(drawer.drawer).await.unwrap().id();
    a.connect_realm(r.addr(), local, r.node_ticket().card)
        .await
        .unwrap();
    assert!(a.anchor_complete(r.node_ticket(), id).await.is_err());
    let resumed = Store::for_drawers(&alice.core.drawers.drawers);
    let intent = resumed.intents().await.unwrap().pop().unwrap();
    let binding = big_cabinet::keyline_drawers::anchoring::Sponsorship::load(
        &alice.core.drawers.drawers,
        &intent,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(binding.id, id);
    assert!(binding.grant_stands(&alice.core.drawers.drawers).await);
    assert_eq!(
        alice
            .core
            .sponsor(intent.contact.parse().unwrap(), intent.request.clone())
            .await
            .unwrap(),
        accepted
    );
    let replay = a
        .anchor_request(r.node_ticket(), req.clone())
        .await
        .unwrap();
    assert_eq!(
        replay.offer.unwrap().proof,
        reservation.offer.as_ref().unwrap().proof
    );
    let proxy = keyhive_crypto::identifier::Identifier::from_bytes(
        reservation.offer.as_ref().unwrap().group.0,
    )
    .unwrap();
    alice
        .core
        .drawers
        .drawers
        .get(drawer)
        .await
        .unwrap()
        .remove_relay(proxy)
        .await
        .unwrap();
    assert!(
        alice
            .core
            .admit_anchor(r.node_ticket(), &req, &reservation)
            .await
            .is_err(),
        "an old pending offer must not restore a removed seat"
    );
    store
        .configure(Allowance {
            enabled: false,
            ..allowance
        })
        .await
        .unwrap();
    assert!(a.anchor_complete(r.node_ticket(), id).await.is_err());
    shutdown(bob, b_stop).await;
    shutdown(alice, a_stop).await;
    shutdown(relay, r_stop).await;
}
