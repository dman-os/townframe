use super::*;
use big_cabinet::hive::document_id;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::NodeAddress;
use big_cabinet_core::invite::encode_b64url;
use keyhive_crypto::identifier::Identifier;
use utils_rs::prelude::Timestamp;

async fn placed(cluster: &Cluster, writer: usize, doc: &DocId) {
    let host = &cluster.node(2).core;
    let id = document_id(doc).unwrap();
    let source = &cluster.node(writer).core.hive;
    let mut written = source.moves();
    let mut received = host.hive.moves();
    loop {
        // A refreshed collectAt can supersede the first revision before the
        // host sees it. Compare current heads, not an obsolete snapshot.
        let required = source.tree_heads(&id).await.unwrap();
        assert!(!required.is_empty());
        if host.hive.tree_heads(&id).await.as_ref() == Some(&required) {
            break;
        }
        tokio::select! {
            changed = written.changed() => changed.unwrap(),
            changed = received.changed() => changed.unwrap(),
        }
    }
    assert!(big_cabinet::hive::readers(&host.hive, doc).await.is_empty());
    assert!(
        host.peers
            .as_ref()
            .unwrap()
            .live_pairs()
            .borrow()
            .values()
            .all(|(d, _)| *d == big_node_core::peers::Direction::Incoming)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_first_admission_with_no_participant_overlap() {
    disconnected_admission(0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_another_manager_reviews_without_the_issuer_or_bidder() {
    disconnected_admission(3).await;
}

async fn disconnected_admission(manager: usize) {
    let names = ["alice", "bob", "cipher", "carol"];
    let mut cluster = Cluster::boot_with_host(&names[..=manager.max(2)], Some(2)).await;
    cluster.stop(1).await;
    let drawer = if manager == 0 {
        cluster.share_drawer(0, &[]).await
    } else {
        // Only managers exchange private ManagerMeta, never via a relay.
        cluster.link(0, manager).await;
        let drawer = cluster.share_drawer(0, &[manager]).await;
        cluster
            .until(async |c| c.follows(manager, &drawer).await)
            .await;
        let who = cluster
            .node(manager)
            .core
            .drawers
            .drawers
            .realm(drawer.id())
            .await
            .unwrap()
            .group;
        let capability = cluster
            .drawer_capability(0, drawer.id(), DrawerAccess::Admin)
            .await;
        call!(
            cluster.node(0),
            ChangeMembers {
                capability,
                drawer: drawer.reference.clone(),
                change: MemberChange::AddMemberManager { who },
            }
        );
        drawer
    };
    let note = cluster
        .create_note(0, &drawer, "before first contact")
        .await;
    let ticket = cluster.node(2).core.peers.as_ref().unwrap().node_ticket();
    let address = big_cabinet_core::dnode::DnodeAddress::iroh(
        iroh_tickets::endpoint::EndpointTicket::from(ticket.addr.clone()).to_string(),
    )
    .unwrap();
    let host = NodeAddress {
        contact_card: encode_b64url(&ticket.card.to_bytes()),
        addresses: vec![address.to_string()],
        extra: Default::default(),
    };
    let key = ticket.card.id().to_bytes();
    let req = super::super::anchoring::request(cluster.node(0), &drawer, 91).await;
    let expires = Timestamp::from_millisecond(req.expires_at_ms - 30_000).unwrap();
    let alice = &cluster.node(0).core;
    alice.request_anchoring(ticket, req.clone()).await.unwrap();
    alice.wait_anchored(key, req.request).await.unwrap();
    placed(&cluster, 0, &note).await;
    tracing::info!("STEP issue hosted invitation");
    let issued = call!(
        cluster.node(0),
        IssueInvite {
            capability: None,
            drawer: drawer.reference.clone(),
            host: Some(host),
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                tier: KnownInviteNoticeTier::Detailed.into(),
                title: Some("Field Notes".into()),
                summary: None,
                extra: Default::default()
            },
            expires_at: Some(expires),
            base_url: None,
        }
    );
    placed(&cluster, 0, &issued.invite_doc).await;
    if manager != 0 {
        cluster
            .until(async |c| {
                try_call!(c.node(manager), list_request(&drawer)).is_ok_and(|list| {
                    list.invites
                        .iter()
                        .any(|i| i.invite_doc == issued.invite_doc)
                })
            })
            .await;
        cluster.stop(manager).await;
    }
    cluster.stop(0).await;
    cluster.restart(1).await;
    tracing::info!("STEP bidder opens with issuer stopped");
    let preview = open(cluster.node(1), &issued.invite_link).await;
    assert_eq!(preview.invite.notice.title.as_deref(), Some("Field Notes"));
    assert!(!preview.invite.bid_at.is_empty());
    assert!(!preview.invite.collect_at.is_empty());
    let target = Identifier::from_bytes(drawer.id().node().0).unwrap();
    assert!(cluster.node(1).core.hive.known_as(target).await.is_none());
    tracing::info!("STEP bidder anchors bid");
    let submitted = bid(cluster.node(1), &issued.invite_link, "Bob").await;
    placed(&cluster, 1, &submitted.bid_doc).await;
    cluster.stop(1).await;
    cluster.restart(manager).await;
    tracing::info!(manager, "STEP manager watches as usher with bidder stopped");
    cluster
        .until(async |c| {
            listed(c.node(manager), &drawer)
                .await
                .invites
                .iter()
                .any(|i| {
                    i.pending_bids.iter().any(|b| {
                        b.bid_doc == submitted.bid_doc && b.display_name.as_deref() == Some("Bob")
                    })
                })
        })
        .await;
    admit(
        cluster.node(manager),
        &drawer,
        issued.invite_drawer.drawer,
        submitted.invite_realm.drawer,
    )
    .await;
    tracing::info!("STEP host receives grant");
    let proxy = Identifier::from_bytes(submitted.offered_group.0).unwrap();
    let host = &cluster.node(2).core;
    let mut moves = host.hive.moves();
    while host.hive.agent_access_on(proxy, target).await.is_none() {
        moves.changed().await.unwrap();
    }
    cluster.stop(manager).await;
    cluster.restart(1).await;
    tracing::info!("STEP bidder collects with manager stopped");
    cluster.until(async |c| c.follows(1, &drawer).await).await;
    assert_eq!(
        cluster
            .node(1)
            .core
            .drawers
            .drawers
            .realm(drawer.id())
            .await
            .unwrap()
            .group,
        submitted.offered_group
    );
    cluster
        .note_is(1, &note, "main", "before first contact")
        .await;
    cluster.stop_all().await;
}
