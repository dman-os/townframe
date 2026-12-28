use std::time::Duration;

use big_cabinet::keyline_drawers::anchoring::Phase;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use keyhive_crypto::identifier::Identifier;

use super::harness::Cluster;
use super::harness::SharedDrawer;
use super::*;

mod availability;

pub(super) async fn request(owner: &BigNode, drawer: &SharedDrawer, id: u8) -> RequestAnchoring {
    RequestAnchoring {
        request: [id; 16],
        reference: drawer.reference.clone(),
        introducer: owner
            .core
            .realm_card(drawer.id())
            .await
            .unwrap()
            .id()
            .to_bytes(),
        expires_at_ms: big_node_core::anchoring::now_ms() + 600_000,
        limits: Limits {
            bytes: 256 * 1024,
            objects: 32,
            concurrent: 1,
        },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn strangers_can_reserve_but_only_the_authenticated_caller_can_complete() {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    let alice = cluster.node(0);
    let bob = cluster.node(1);
    let relay = cluster.node(2);
    let a = alice.core.peers.as_ref().unwrap();
    let b = bob.core.peers.as_ref().unwrap();
    let r = relay.core.peers.as_ref().unwrap();
    let ticket = r.node_ticket();
    let host = ticket.card.id().to_bytes();
    let admin = a.node_ticket().card.id();
    let drawer = cluster.share_drawer(0, &[]).await;
    let note = cluster.create_note(0, &drawer, "unseen history").await;
    let owned = create_at(
        alice,
        format!("owned {}", drawer.id()),
        "owned-before-sponsorship",
        json!({"$type":NOTE,"value":"owned history"}),
    )
    .await
    .doc_id;
    let req = request(alice, &drawer, 2).await;
    let id = req.request;
    a.connect(b.node_ticket()).await.unwrap();
    // Bob does not offer hosting. R does, but a ticket alone isn't a live pair.
    assert!(
        a.anchor_request(b.node_ticket(), req.clone())
            .await
            .is_err()
    );
    assert!(
        a.discover_hosted_devices(&b.node_ticket(), admin, Duration::ZERO)
            .await
            .is_err()
    );
    assert!(a.anchor_request(ticket.clone(), req.clone()).await.is_err());
    a.connect(ticket.clone()).await.unwrap();
    let reservation = a.anchor_request(ticket.clone(), req.clone()).await.unwrap();
    assert_eq!(reservation.id, id);
    assert_eq!(reservation.terms, req);
    assert_eq!(reservation.outcome, Outcome::Pending);
    let offer = reservation.offer.unwrap();
    let retry = a.anchor_request(ticket.clone(), req.clone()).await.unwrap();
    assert_eq!(retry.id, id);
    assert_eq!(retry.offer.unwrap(), offer);
    assert_eq!(
        a.anchor_complete(ticket.clone(), id, Duration::ZERO)
            .await
            .unwrap(),
        Outcome::Pending
    );
    assert!(alice.core.anchorship(host, id).await.unwrap().is_none());
    assert!(!super::relay::holds(relay, &note).await);

    // Exercise the same RPC successfully on Bob's own reservation. A denial
    // for Alice's ID cannot just mean Bob has no authenticated connection.
    b.connect(ticket.clone()).await.unwrap();
    let other = request(bob, &cluster.share_drawer(1, &[]).await, 3).await;
    let theirs = b.anchor_request(ticket.clone(), other).await.unwrap();
    assert_eq!(
        b.anchor_complete(ticket.clone(), theirs.id, Duration::ZERO)
            .await
            .unwrap(),
        Outcome::Pending
    );
    assert!(
        b.anchor_complete(ticket.clone(), id, Duration::ZERO)
            .await
            .is_err()
    );
    assert!(
        a.anchor_complete(ticket.clone(), theirs.id, Duration::ZERO)
            .await
            .is_err()
    );

    // Restart before writing intent: no worker can yet reestablish the
    // administrative pair. A new drawer session at that endpoint isn't it.
    cluster.stop(0).await;
    let relay = cluster.node(2);
    relay
        .core
        .peers
        .as_ref()
        .unwrap()
        .wait_disconnected(&admin.into())
        .await;
    cluster.restart(0).await;
    let alice = cluster.node(0);
    let relay = cluster.node(2);
    let a = alice.core.peers.as_ref().unwrap();
    let r = relay.core.peers.as_ref().unwrap();
    let local = alice.core.realm_card(drawer.id()).await.unwrap().id();
    a.connect_realm(r.addr(), local, ticket.card.clone())
        .await
        .unwrap();
    assert!(
        a.anchor_complete(ticket.clone(), id, Duration::ZERO)
            .await
            .is_err()
    );
    assert!(
        a.discover_hosted_devices(&ticket, admin, Duration::ZERO)
            .await
            .is_err()
    );
    assert!(
        a.discover_hosted_devices(&ticket, local, Duration::ZERO)
            .await
            .unwrap()
            .is_empty()
    );

    // Only persist the request. No test-side grant, reconnect or completion
    // call until the requester has learned activation from the host.
    alice
        .core
        .request_anchoring(ticket.clone(), req.clone())
        .await
        .unwrap();
    let active = alice.core.wait_anchored(host, id).await.unwrap();
    assert_eq!(active.status, Status::Active);
    assert_eq!(active.side, Side::Requester);
    assert_eq!(active.counterparty.0, host);
    assert_eq!(active.member, Some(offer.group));
    assert_eq!(
        big_cabinet_core::invite::decode_b64url(active.device_card.as_deref().unwrap()).unwrap(),
        data_encoding::BASE32_NOPAD
            .decode(offer.card.to_ascii_uppercase().as_bytes())
            .unwrap()
    );
    let proxy = Identifier::from_bytes(offer.group.0).unwrap();
    let root = Identifier::from_bytes(drawer.id().node().0).unwrap();
    assert!(alice.core.hive.agent_access_on(proxy, root).await.is_some());
    let store = Store::for_drawers(&relay.core.drawers.drawers);
    let cached = store
        .status(admin.to_bytes(), id, big_node_core::anchoring::now_ms())
        .await
        .unwrap();
    assert_eq!(cached.phase, Phase::Active);
    assert_eq!(cached.request, req);
    let records = store.records().await.unwrap();
    assert_eq!(
        records.len(),
        2,
        "one record per reservation despite retries"
    );
    let (_, hosted) = records.iter().find(|(key, _)| *key == id).unwrap();
    assert_eq!(hosted.status, Status::Active);
    assert_eq!(hosted.side, Side::Host);
    assert_eq!(hosted.counterparty.0, admin.to_bytes());
    assert!(hosted.contact.is_none() && hosted.nodes.is_empty());
    assert_eq!(hosted.member, active.member);
    for record in [hosted, &active] {
        assert_eq!(record.drawer, req.reference);
        assert_eq!(record.limits, req.limits);
        assert_eq!(record.expires_at.as_millisecond(), req.expires_at_ms);
    }
    let (_, pending) = records.iter().find(|(key, _)| *key == theirs.id).unwrap();
    assert_eq!(pending.status, Status::Requested);
    assert_eq!(pending.member, Some(theirs.offer.unwrap().group));
    drop(store);
    let accepted = a
        .anchor_complete(ticket.clone(), id, Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(&accepted, Outcome::Active { terms, .. } if terms == &req));
    assert_eq!(
        a.anchor_complete(ticket.clone(), id, Duration::ZERO)
            .await
            .unwrap(),
        accepted
    );
    assert!(
        cluster
            .node(1)
            .core
            .peers
            .as_ref()
            .unwrap()
            .anchor_complete(ticket.clone(), id, Duration::ZERO)
            .await
            .is_err()
    );
    for doc in [&owned, &note] {
        cluster
            .until(async |_| super::relay::holds(relay, doc).await)
            .await;
    }
    let minted = try_mint_capability(
        relay,
        Authorization::identity(relay.core.drawers_actor.capability),
        DocScope {
            read: DocScope::read_all([note]),
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(
        minted,
        Err(service_utils_rs::ClientError::Method(
            big_cabinet_core::doc::DocsError::Denied
        ))
    ));
    assert!(
        r.live_pairs()
            .borrow()
            .values()
            .all(|(direction, _)| *direction == big_node_core::peers::Direction::Incoming)
    );

    alice
        .core
        .drawers
        .drawers
        .get(drawer.reference)
        .await
        .unwrap()
        .remove_relay(proxy)
        .await
        .unwrap();
    alice
        .core
        .request_anchoring(ticket.clone(), req)
        .await
        .unwrap();
    // Process another request after replay, rather than inspecting the graph
    // immediately after the local write, before the worker can have run.
    let next = request(alice, &cluster.share_drawer(0, &[]).await, 4).await;
    let next_id = next.request;
    alice.core.request_anchoring(ticket, next).await.unwrap();
    alice.core.wait_anchored(host, next_id).await.unwrap();
    assert!(
        alice.core.hive.agent_access_on(proxy, root).await.is_none(),
        "replaying an old intent must not restore a removed seat"
    );
    cluster.stop_all().await;
}

/// The grant that settles a reservation reaches the host some time after the first question
/// about it. A caller that lets the host wait is answered by that grant, and one that does not,
/// or whose wait ends first, hears how things stand.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_question_is_answered_by_the_grant_or_when_its_wait_ends() {
    let mut cluster = Cluster::boot_with_host(&["alice", "cipher"], Some(1)).await;
    let ticket = cluster.node(1).core.peers.as_ref().unwrap().node_ticket();
    let host = ticket.card.id().to_bytes();
    let drawer = cluster.share_drawer(0, &[]).await;
    let alice = cluster.node(0);
    let peers = alice.core.peers.as_ref().unwrap();
    let req = request(alice, &drawer, 11).await;
    let id = req.request;
    let device = alice.core.realm_card(drawer.id()).await.unwrap().id();
    peers.connect(ticket.clone()).await.unwrap();
    peers
        .connect_realm(ticket.addr.clone(), device, ticket.card.clone())
        .await
        .unwrap();
    peers
        .anchor_request(ticket.clone(), req.clone())
        .await
        .unwrap();

    // Far longer than the grant takes: only the grant can answer these with a device.
    let long = Duration::from_secs(30);
    let settled = async { peers.anchor_complete(ticket.clone(), id, long).await };
    let found = async {
        peers
            .discover_hosted_devices(&ticket, device, long)
            .await
            .unwrap()
    };
    let rest = async {
        // Neither the kept questions nor a wait that ends hold up anyone else.
        let short = Duration::from_millis(300);
        for wait in [Duration::ZERO, short] {
            let outcome = peers.anchor_complete(ticket.clone(), id, wait).await;
            assert_eq!(outcome.unwrap(), Outcome::Pending);
            let cards = peers.discover_hosted_devices(&ticket, device, wait).await;
            assert!(cards.unwrap().is_empty());
        }
        let intent = alice.core.request_anchoring(ticket.clone(), req.clone());
        intent.await.unwrap();
        alice.core.wait_anchored(host, id).await.unwrap()
    };
    let (settled, found, active) = tokio::join!(settled, found, rest);
    assert!(matches!(settled.unwrap(), Outcome::Active { terms, .. } if terms == req));
    let card = big_cabinet_core::invite::decode_b64url(active.device_card.as_deref().unwrap());
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].to_bytes(), card.unwrap());
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_terms_end_the_request_without_a_grant() {
    let mut cluster = Cluster::boot_with_host(&["alice", "cipher"], Some(1)).await;
    let ticket = cluster.node(1).core.peers.as_ref().unwrap().node_ticket();
    let host = ticket.card.id().to_bytes();
    let drawer = cluster.share_drawer(0, &[]).await;
    let alice = cluster.node(0);
    let mut req = request(alice, &drawer, 7).await;
    req.limits.objects = 0;
    let id = req.request;
    alice.core.request_anchoring(ticket, req).await.unwrap();
    assert!(alice.core.wait_anchored(host, id).await.is_err());
    let rejected = alice.core.anchorship(host, id).await.unwrap().unwrap();
    assert_eq!(rejected.status, Status::Ended);
    assert!(rejected.member.is_none());
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn moving_only_the_referenced_node_address_resumes_a_pending_request() {
    use big_cabinet::keyline_drawers::anchoring::observe_agreements;
    use big_cabinet_core::anchoring::NodeAddress;
    use big_cabinet_core::dnode::DnodeAddress;
    use big_sync_core::revisioned_store::RevisionRead;
    use iroh_tickets::endpoint::EndpointTicket;

    let mut cluster = Cluster::boot_with_host(&["alice", "cipher", "retired"], Some(1)).await;
    let ticket = cluster.node(1).core.peers.as_ref().unwrap().node_ticket();
    let host = ticket.card.id().to_bytes();
    let mut stale = ticket.clone();
    stale.addr = cluster.node(2).core.peers.as_ref().unwrap().addr();
    cluster.stop(2).await;
    cluster.stop(1).await;

    let drawer = cluster.share_drawer(0, &[]).await;
    let alice = cluster.node(0);
    let req = request(alice, &drawer, 6).await;
    let id = req.request;
    alice
        .core
        .request_anchoring(stale.clone(), req)
        .await
        .unwrap();
    let pending = alice.core.anchorship(host, id).await.unwrap().unwrap();
    assert_eq!(pending.status, Status::Requested);
    assert_eq!(pending.counterparty.0, host);
    assert!(pending.member.is_none());

    // Join the projection late, after an unrelated edit. Consume the initial
    // frontier before moving the route, so replay cannot stand in for the move.
    cluster
        .create_note(0, &drawer, "while the host is away")
        .await;
    let drawers = &alice.core.drawers.drawers;
    let (tx, mut changes) = tokio::sync::mpsc::channel(1);
    let observe = observe_agreements(Arc::clone(drawers), tx, std::future::pending());
    let move_address = async {
        // The index may still be catching up when the observer subscribes.
        // Wait for both the first value and the boundary, in either order.
        let (mut seen, mut replayed) = (false, false);
        while !seen || !replayed {
            match changes.recv().await.unwrap() {
                RevisionRead::Entries { entries, .. } => {
                    for initial in entries {
                        assert_eq!(initial.id, id);
                        assert_eq!(initial.record.as_ref(), Some(&pending));
                        seen = true;
                    }
                }
                RevisionRead::ReplayComplete { .. } => replayed = true,
            }
        }
        let store = Store::for_drawers(drawers);
        let [node] = pending.nodes.as_slice() else {
            panic!("expected one referenced host address");
        };
        let mut address: NodeAddress = store.read(node.key()).await.unwrap().unwrap();
        let route = |addr| {
            DnodeAddress::iroh(EndpointTicket::from(addr).to_string())
                .unwrap()
                .to_string()
        };
        assert_eq!(address.addresses, [route(stale.addr)]);
        assert_eq!(
            address.contact_card,
            big_cabinet_core::invite::encode_b64url(&ticket.card.to_bytes())
        );
        address.addresses = vec![route(ticket.addr)];
        store
            .write(vec![(
                node.key().clone(),
                serde_json::to_value(address).unwrap(),
            )])
            .await
            .unwrap();

        // The host is still stopped. A retry cannot advance the agreement and
        // mask a missing reverse-reference wake from the address edit.
        let RevisionRead::Entries { entries, .. } = changes.recv().await.unwrap() else {
            panic!("unexpected second replay boundary");
        };
        let [moved] = entries.as_slice() else {
            panic!("expected one changed agreement")
        };
        assert_eq!(moved.id, id);
        assert_eq!(moved.counterparty, host);
        assert_eq!(moved.record.as_ref(), Some(&pending));
    };
    tokio::select! {
        result = observe => panic!("agreement observer stopped: {result:?}"),
        () = move_address => (),
    }

    cluster.restart(1).await;
    let active = cluster.node(0).core.wait_anchored(host, id).await.unwrap();
    assert_eq!(active.status, Status::Active);
    assert_eq!(active.requested_at, pending.requested_at);
    assert_eq!(active.nodes, pending.nodes);
    assert!(active.member.is_some());
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_intent_resumes_after_requester_restart_without_resubmission() {
    let mut cluster = Cluster::boot_with_host(&["alice", "cipher"], Some(1)).await;
    let ticket = cluster.node(1).core.peers.as_ref().unwrap().node_ticket();
    let host = ticket.card.id().to_bytes();
    cluster.stop(1).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let alice = cluster.node(0);
    let req = request(alice, &drawer, 1).await;
    let id = req.request;
    alice.core.request_anchoring(ticket, req).await.unwrap();
    let saved = alice.core.anchorship(host, id).await.unwrap().unwrap();
    assert_eq!(saved.status, Status::Requested);
    assert_eq!(saved.member, None);
    cluster.stop(0).await;
    cluster.restart(1).await;
    cluster.restart(0).await;
    let active = cluster.node(0).core.wait_anchored(host, id).await.unwrap();
    assert_eq!(active.status, Status::Active);
    assert!(active.member.is_some());
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn node_xrpc_anchoring_persists_lists_reads_and_requires_operator_authority() {
    use big_cabinet_core::authority::Rights;
    use big_dispatch_core::DispatchError;
    use big_dispatch_core::DispatchScope;
    use big_dispatch_core::Invoke;
    use big_dispatch_core::MintDispatchCapability;
    use big_node_core::AnchorshipEntry;
    use big_node_core::Anchorships;
    use big_node_core::GET_ANCHORSHIP;
    use big_node_core::GetAnchorshipOutput;
    use big_node_core::LIST_ANCHORSHIPS;
    use big_node_core::REQUEST_ANCHORING;
    use service_utils_rs::ClientError;

    let mut cluster = Cluster::boot_with_host(&["alice", "cipher"], Some(1)).await;
    let ticket = cluster.node(1).core.peers.as_ref().unwrap().ticket();
    let drawer = cluster.share_drawer(0, &[]).await;
    let alice = cluster.node(0);
    let operator = Authorization::identity(alice.core.authority.root);
    let id = [0x42; 16];
    let expires_at_ms = big_node_core::anchoring::now_ms() + 600_000;

    let created: AnchorshipEntry = serde_json::from_value(
        alice
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                Invoke::json(
                    REQUEST_ANCHORING,
                    json!({
                        "ticket": ticket,
                        "request": id,
                        "reference": drawer.reference,
                        "expiresAtMs": expires_at_ms,
                        "limits": { "bytes": 256 * 1024, "objects": 32, "concurrent": 1 },
                    }),
                    Default::default(),
                ),
            )
            .await
            .unwrap()
            .body
            .into_json(),
    )
    .unwrap();
    assert_eq!(created.id, id);
    let host = created.anchorship.counterparty;

    let fetched: GetAnchorshipOutput = serde_json::from_value(
        alice
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                Invoke::json(
                    GET_ANCHORSHIP,
                    json!({ "host": host, "id": id }),
                    Default::default(),
                ),
            )
            .await
            .unwrap()
            .body
            .into_json(),
    )
    .unwrap();
    assert_eq!(fetched.anchorship, Some(created.anchorship.clone()));

    let listed: Anchorships = serde_json::from_value(
        alice
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                Invoke::json(LIST_ANCHORSHIPS, json!({}), Default::default()),
            )
            .await
            .unwrap()
            .body
            .into_json(),
    )
    .unwrap();
    assert!(listed.anchorships.iter().any(|entry| entry.id == id));

    // A client can tell a request that will never succeed from one worth retrying.
    for (request, expires_at_ms, objects, refusal) in [
        (id, expires_at_ms, 33, (409, "Conflict")),
        (
            [0x44; 16],
            big_node_core::anchoring::now_ms() - 1,
            32,
            (400, "Terms"),
        ),
    ] {
        let refused = alice
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                Invoke::json(
                    REQUEST_ANCHORING,
                    json!({
                        "ticket": ticket,
                        "request": request,
                        "reference": drawer.reference,
                        "expiresAtMs": expires_at_ms,
                        "limits": { "bytes": 256 * 1024, "objects": objects, "concurrent": 1 },
                    }),
                    Default::default(),
                ),
            )
            .await;
        let Err(ClientError::Method(DispatchError::Provider { status, body })) = refused else {
            panic!("expected {refusal:?}, got another answer");
        };
        assert_eq!((status, body["error"].as_str().unwrap()), refusal, "{body}");
    }

    let scoped = alice
        .core
        .dispatch
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            MintDispatchCapability {
                capability: None,
                scope: DispatchScope {
                    operations: [
                        REQUEST_ANCHORING.to_owned(),
                        GET_ANCHORSHIP.to_owned(),
                        LIST_ANCHORSHIPS.to_owned(),
                    ]
                    .into(),
                    ..Default::default()
                },
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .unwrap()
        .capability_id;
    let other_id = [0x43; 16];
    let as_scoped = Authorization::identity(scoped);
    for (nsid, body) in [
        (LIST_ANCHORSHIPS, json!({})),
        (GET_ANCHORSHIP, json!({ "host": host, "id": id })),
        (
            REQUEST_ANCHORING,
            json!({
                "ticket": ticket,
                "request": other_id,
                "reference": drawer.reference,
                "expiresAtMs": big_node_core::anchoring::now_ms() + 600_000,
                "limits": { "bytes": 256 * 1024, "objects": 32, "concurrent": 1 },
            }),
        ),
    ] {
        let denied = alice
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                as_scoped.metadata(),
                Invoke::json(nsid, body, Default::default()),
            )
            .await;
        assert!(denied.is_err(), "scoped handle must be denied {nsid}");
    }

    cluster.stop_all().await;
}
