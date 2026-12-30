use big_cabinet::hive::document_id;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::service::ChangeProfile;
use big_cabinet_core::drawer::service::FetchProfile;
use big_cabinet_core::invite::InviteLink;
use big_cabinet_core::invite::encode_b64url;
use big_cabinet_core::profile::VerificationStatus;
use keyhive_crypto::identifier::Identifier;
use utils_rs::prelude::Timestamp;

use super::*;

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

// Only the replication barrier needs the bulletin's storage address. Wait for the host to
// receive it before taking the issuer offline.
async fn invite_placed(cluster: &Cluster, issued: &IssuedInvite) {
    let InviteLink::V1(link) = InviteLink::parse(&issued.invite_link).unwrap();
    placed(cluster, 0, &link.invite_doc).await;
}

/// Have the host keep `drawer`. Answers it as an invite names it, how long an invite there may last,
/// and the device that keeps the drawer.
async fn anchored(
    cluster: &Cluster,
    drawer: &SharedDrawer,
    request: u8,
) -> (NodeTicket, Timestamp, Identifier) {
    let ticket = cluster.node(2).core.peers.as_ref().unwrap().node_ticket();
    let address = big_cabinet_core::dnode::DnodeAddress::iroh(
        iroh_tickets::endpoint::EndpointTicket::from(ticket.addr.clone()).to_string(),
    )
    .unwrap();
    let host = NodeTicket {
        contact_card: encode_b64url(&ticket.card.to_bytes()),
        addresses: vec![address.to_string()],
        extra: Default::default(),
    };
    let key = ticket.card.id().to_bytes();
    let req = crate::tests::anchoring::request(cluster.node(0), drawer, request).await;
    let expires = Timestamp::from_millisecond(req.expires_at_ms - 30_000).unwrap();
    let alice = &cluster.node(0).core;
    alice.request_anchoring(ticket, req.clone()).await.unwrap();
    let active = alice.wait_anchored(key, req.request).await.unwrap();
    let card =
        big_cabinet_core::invite::decode_b64url(active.device_card.as_deref().unwrap()).unwrap();
    let device = keyhive_core::contact_card::ContactCard::from_bytes(&card)
        .unwrap()
        .id();
    (host, expires, Identifier::from(device))
}

enum Review {
    Issuer,
    SecondManager,
    RevokeBeforeCollection,
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_first_admission_with_no_participant_overlap() {
    disconnected_admission(Review::Issuer).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_another_manager_reviews_without_the_issuer_or_bidder() {
    disconnected_admission(Review::SecondManager).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_link_holder_isolated_and_revoked_bidder_cannot_collect() {
    disconnected_admission(Review::RevokeBeforeCollection).await;
}

async fn disconnected_admission(review: Review) {
    let (manager, count) = match review {
        Review::Issuer => (0, 3),
        Review::SecondManager => (3, 4),
        Review::RevokeBeforeCollection => (0, 4),
    };
    let names = ["alice", "bob", "cipher", "carol"];
    let mut cluster = Cluster::boot_with_host(&names[..count], Some(2)).await;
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
                drawer: drawer.id(),
                change: MemberChange::AddMemberManager { who },
            }
        );
        drawer
    };
    let note = cluster
        .create_note(0, &drawer, "before first contact")
        .await;
    // Only the test observes the device. Bob must get it from collectAt.
    let (host, expires, collection_device) = anchored(&cluster, &drawer, 91).await;
    placed(&cluster, 0, &note).await;
    tracing::info!("STEP issue hosted invitation");
    let issued = call!(
        cluster.node(0),
        IssueInvite {
            capability: None,
            drawer: drawer.id(),
            host: Some(host),
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                title: Some("Field Notes".into()),
                summary: None,
                extra: Default::default()
            },
            expires_at: Some(expires),
            base_url: None,
        }
    );
    invite_placed(&cluster, &issued).await;
    if manager != 0 {
        cluster
            .until(async |c| {
                try_call!(c.node(manager), list_request(&drawer)).is_ok_and(|list| {
                    list.invites
                        .iter()
                        .any(|i| i.invite_drawer == issued.invite_drawer)
                })
            })
            .await;
        cluster.stop(manager).await;
    }
    cluster.stop(0).await;
    cluster.restart(1).await;
    tracing::info!("STEP bidder opens with issuer stopped");
    let preview = open(cluster.node(1), &issued.invite_link).await;
    assert_preview(&preview, &issued, "Field Notes");
    assert_eq!(preview.invite.expires_at, Some(expires));
    // The bid and collection below exercise both hosted routes without publishing them in the preview.
    let wire = serde_json::to_value(&preview.invite).unwrap();
    assert_eq!(wire["notice"], serde_json::json!({"title": "Field Notes"}));
    assert!(wire.get("bidAt").is_none() && wire.get("collectAt").is_none());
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
        issued.invite_drawer,
        submitted.invite_realm,
    )
    .await;
    tracing::info!("STEP host receives grant");
    let proxy = Identifier::from_bytes(submitted.offered_group.0).unwrap();
    let host = &cluster.node(2).core;
    let mut moves = host.hive.moves();
    while host.hive.agent_access_on(proxy, target).await.is_none() {
        moves.changed().await.unwrap();
    }
    if matches!(review, Review::RevokeBeforeCollection) {
        tracing::info!("STEP revoke before pickup and wait for host convergence");
        let capability = cluster
            .drawer_capability(manager, drawer.id(), DrawerAccess::Admin)
            .await;
        call!(
            cluster.node(manager),
            ChangeMembers {
                capability,
                drawer: drawer.id(),
                change: MemberChange::RemoveMember {
                    who: submitted.offered_group
                },
            }
        );
        while host.hive.agent_access_on(proxy, target).await.is_some() {
            moves.changed().await.unwrap();
        }
    }
    cluster.stop(manager).await;
    if matches!(review, Review::RevokeBeforeCollection) {
        // A different bearer opens the hosted bulletin after the bid and
        // decision exist. Neither the issuer nor the bidder is available.
        let visitor = cluster.node(3);
        let opened = open(visitor, &issued.invite_link).await;
        assert_preview(&opened, &issued, "Field Notes");
        for hidden in [
            target,
            proxy,
            Identifier::from_bytes(submitted.invite_realm.node().0).unwrap(),
            document_id(&submitted.bid_doc).unwrap().into(),
            document_id(&note).unwrap().into(),
        ] {
            assert!(
                visitor.core.hive.known_as(hidden).await.is_none(),
                "leaked {hidden:?}"
            );
        }
        assert_eq!(
            visitor
                .core
                .drawers
                .drawers
                .collect_pending_admissions()
                .await
                .unwrap(),
            0
        );
        cluster.stop(3).await;
    }
    cluster.restart(1).await;
    tracing::info!("STEP bidder collects with manager stopped");
    let bob = &cluster.node(1).core;
    let mut pairs = bob.peers.as_ref().unwrap().live_pairs();
    let mut incoming = cluster.node(2).core.peers.as_ref().unwrap().live_pairs();
    let device = loop {
        let pair = pairs
            .borrow()
            .keys()
            .find(|(_, remote)| *remote == collection_device)
            .copied();
        if let Some((local, remote)) = pair
            && let Some((direction, _)) = incoming.borrow().get(&(remote, local))
        {
            assert_eq!(*direction, big_node_core::peers::Direction::Incoming);
            break local;
        }
        tokio::select! {
            changed = pairs.changed() => changed.unwrap(),
            changed = incoming.changed() => changed.unwrap(),
        }
    };
    assert!(bob.hive.agent_access_on(device, proxy).await.is_some());
    if matches!(review, Review::RevokeBeforeCollection) {
        // A negative check before a real post-revocation round would be vacuous.
        let local = ed25519_dalek::VerifyingKey::from_bytes(&device.to_bytes()).unwrap();
        bob.hive
            .sync_keyhive_with_peer(local.try_into().unwrap(), collection_device)
            .await
            .unwrap();
        bob.drawers.drawers.follow_admitted().await.unwrap();
        assert!(bob.hive.agent_access_on(proxy, target).await.is_none());
        assert!(!cluster.follows(1, &drawer).await);
        assert!(
            big_cabinet::hive::readers(&bob.hive, &note)
                .await
                .is_empty()
        );
        cluster.stop_all().await;
        return;
    }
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

/// A bidder that leaves after bidding at two hosted invites is still named to the manager: the host
/// keeps the one profile for both.
#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_a_hosted_profile_is_read_after_its_node_has_left() {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    let profile = call!(
        cluster.node(1),
        ChangeProfile {
            capability: None,
            display_name: Some("Bob".into()),
            description: None,
        }
    );
    let mut bids = Vec::new();
    for request in [92, 93] {
        let drawer = cluster.share_drawer(0, &[]).await;
        let (host, expires, _) = anchored(&cluster, &drawer, request).await;
        let issued = call!(
            cluster.node(0),
            IssueInvite {
                capability: None,
                drawer: drawer.id(),
                host: Some(host),
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice::default(),
                expires_at: Some(expires),
                base_url: None,
            }
        );
        let submitted = call!(
            cluster.node(1),
            SubmitInviteBid {
                present_profile: true,
                capability: None,
                invite_link: issued.invite_link,
                display_name: None,
                identity: None,
            }
        );
        placed(&cluster, 1, &submitted.bid_doc).await;
        bids.push((drawer, submitted.offered_group));
    }
    placed(&cluster, 1, &profile.doc).await;
    cluster.stop(1).await;

    for (drawer, proxy) in bids {
        let bid = async |cluster: &Cluster| {
            listed(cluster.node(0), &drawer)
                .await
                .invites
                .into_iter()
                .flat_map(|invite| invite.pending_bids)
                .find(|bid| bid.offered_group == proxy)
        };
        cluster.until(async |c| bid(c).await.is_some()).await;
        call!(
            cluster.node(0),
            FetchProfile {
                capability: None,
                drawer: drawer.id(),
                proxy,
            }
        );
        let bid = bid(&cluster).await.unwrap();
        assert_eq!(bid.display_name.as_deref(), Some("Bob"));
        assert_eq!(bid.verification, VerificationStatus::Verified);
    }
    cluster.stop_all().await;
}

/// `bidder` asks to join with its own profile.
async fn present(bidder: &BigNode, issued: &IssuedInvite) -> SubmittedInviteBid {
    call!(
        bidder,
        SubmitInviteBid {
            present_profile: true,
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: None,
            identity: None,
        }
    )
}

async fn name_bob(cluster: &Cluster) -> DocId {
    call!(
        cluster.node(1),
        ChangeProfile {
            capability: None,
            display_name: Some("Bob".into()),
            description: None,
        }
    )
    .doc
}

/// Alice waits for the request and reads the profile it presents, which must be Bob's.
async fn reads_bob(cluster: &Cluster, drawer: &SharedDrawer, proxy: GroupKey) {
    let bid = async |cluster: &Cluster| {
        listed(cluster.node(0), drawer)
            .await
            .invites
            .into_iter()
            .flat_map(|invite| invite.pending_bids)
            .find(|bid| bid.offered_group == proxy)
    };
    cluster.until(async |c| bid(c).await.is_some()).await;
    call!(
        cluster.node(0),
        FetchProfile {
            capability: None,
            drawer: drawer.id(),
            proxy,
        }
    );
    let bid = bid(cluster).await.unwrap();
    assert_eq!(bid.display_name.as_deref(), Some("Bob"));
    assert_eq!(bid.verification, VerificationStatus::Verified);
}

/// What the apps do: nobody names a host, and the nodes have a default mother. The two people are
/// never online together until the drawer's contents have to change hands, and not even then if the
/// mother keeps the drawer too.
async fn default_mother(keeps_drawer: bool) {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    cluster.adopt_mother(0, 2, keeps_drawer).await;
    cluster.adopt_mother(1, 2, keeps_drawer).await;
    let profile = name_bob(&cluster).await;
    cluster.stop(1).await;

    let drawer = cluster.share_drawer(0, &[]).await;
    // At once, so that the node may not have asked its mother to keep the drawer yet.
    let issued = issue(cluster.node(0), &drawer, "Field Notes").await;
    let note = cluster
        .create_note(0, &drawer, "before anybody asked")
        .await;
    let days = listed(cluster.node(0), &drawer).await.invites[0]
        .expires_at
        .expect("a mother keeps nothing for ever")
        .duration_since(Timestamp::now())
        .as_hours()
        / 24;
    assert!((29..=30).contains(&days), "{days}");
    invite_placed(&cluster, &issued).await;
    cluster.stop(0).await;

    cluster.restart(1).await;
    let preview = open(cluster.node(1), &issued.invite_link).await;
    assert_preview(&preview, &issued, "Field Notes");
    let submitted = present(cluster.node(1), &issued).await;
    placed(&cluster, 1, &submitted.bid_doc).await;
    placed(&cluster, 1, &profile).await;
    cluster.stop(1).await;

    cluster.restart(0).await;
    reads_bob(&cluster, &drawer, submitted.offered_group).await;
    admit(
        cluster.node(0),
        &drawer,
        issued.invite_drawer,
        submitted.invite_realm,
    )
    .await;
    if keeps_drawer {
        placed(&cluster, 0, &note).await;
        let proxy = Identifier::from_bytes(submitted.offered_group.0).unwrap();
        let target = Identifier::from_bytes(drawer.id().node().0).unwrap();
        let hive = &cluster.node(2).core.hive;
        let mut moves = hive.moves();
        while hive.agent_access_on(proxy, target).await.is_none() {
            moves.changed().await.unwrap();
        }
        cluster.stop(0).await;
    }
    cluster.restart(1).await;
    cluster.until(async |c| c.follows(1, &drawer).await).await;
    cluster
        .note_is(1, &note, "main", "before anybody asked")
        .await;
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_two_people_who_are_never_online_together_meet_at_the_default_mother() {
    default_mother(true).await;
}

/// The mother keeps the invite and the request, and the drawer's contents come from the issuer.
#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_the_default_mother_keeps_an_invite_to_a_drawer_it_does_not_keep() {
    default_mother(false).await;
}

/// The issuer has no mother, but the bidder has, so its profile outlives its visit.
#[tokio::test(flavor = "multi_thread")]
async fn long_af_test_a_profile_presented_to_a_direct_invite_is_kept_by_the_bidders_mother() {
    let mut cluster = Cluster::boot_with_host(&["alice", "bob", "cipher"], Some(2)).await;
    cluster.adopt_mother(1, 2, true).await;
    let profile = name_bob(&cluster).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let issued = issue(cluster.node(0), &drawer, "Field Notes").await;
    assert_eq!(
        listed(cluster.node(0), &drawer).await.invites[0].expires_at,
        None
    );
    let submitted = present(cluster.node(1), &issued).await;
    placed(&cluster, 1, &profile).await;
    cluster
        .until(async |c| {
            listed(c.node(0), &drawer)
                .await
                .invites
                .iter()
                .any(|invite| !invite.pending_bids.is_empty())
        })
        .await;
    cluster.stop(1).await;
    reads_bob(&cluster, &drawer, submitted.offered_group).await;
    cluster.stop_all().await;
}

/// No answer from the mother is said, and leaves nothing behind for it to keep later.
#[tokio::test(flavor = "multi_thread")]
async fn no_invite_is_made_while_the_default_mother_is_away() {
    let mut cluster = Cluster::boot_with_host(&["alice", "cipher"], Some(1)).await;
    cluster.adopt_mother(0, 1, false).await;
    cluster.stop(1).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let refused = try_call!(
        cluster.node(0),
        IssueInvite {
            capability: None,
            drawer: drawer.id(),
            host: None,
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice::default(),
            // Nobody waits longer than the invite would last. It has to outlast what the node does
            // before it asks the mother, which takes seconds on a busy machine.
            expires_at: Some(Timestamp::now() + std::time::Duration::from_secs(20)),
            base_url: None,
        }
    );
    assert!(
        matches!(
            refused,
            Err(ClientError::Method(DrawersError::HostingUnavailable))
        ),
        "{refused:?}"
    );
    assert!(listed(cluster.node(0), &drawer).await.invites.is_empty());
    let store = Store::for_drawers(&cluster.node(0).core.drawers.drawers);
    let records = store.records().await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1.status, Status::Ended);
    drop(store);
    cluster.stop_all().await;
}
