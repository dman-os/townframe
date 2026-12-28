//! Keyhive-native drawer invites over real Iroh endpoints (ADR 077): unacquainted nodes open a
//! shareable invite link, submit isolated per-invitee bids, and join a drawer with commitment
//! verification and document sync — without `Cluster::connect`, `PrepareAdmission`, or out-of-band
//! contact-card exchange. The nodes meet only through the address the invite names.

use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteAdmissionStatus;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteNoticeTier;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;

use super::harness::Cluster;
use super::harness::SharedDrawer;
use super::harness::Topology;
use super::operator;
use crate::BigNode;

/// A drawers-service call `node`'s operator makes, which never fails in these scenarios.
macro_rules! call {
    ($node:expr, $request:expr) => {{
        let node = $node;
        node.core
            .drawers
            .client
            .call_with(RequestContext::root(), operator(node).metadata(), $request)
            .await
            .unwrap()
    }};
}

/// A drawers-service call `node`'s operator makes, with its refusal.
macro_rules! try_call {
    ($node:expr, $request:expr) => {{
        let node = $node;
        node.core
            .drawers
            .client
            .call_with(RequestContext::root(), operator(node).metadata(), $request)
            .await
    }};
}

mod anchored;

/// `issuer` invites members at Edit to `drawer` with a fragment URL under `daybook.local`.
async fn issue(issuer: &BigNode, drawer: &SharedDrawer, title: &str) -> IssuedInvite {
    call!(
        issuer,
        IssueInvite {
            host: None,
            capability: None,
            drawer: drawer.id(),
            grant_role: KnownInviteGrantRole::MemberEdit,
            notice: InviteNotice {
                tier: KnownInviteNoticeTier::Detailed.into(),
                title: Some(title.into()),
                summary: None,
                extra: Default::default(),
            },
            expires_at: None,
            base_url: Some("https://daybook.local/join".into()),
        }
    )
}

/// `invitee` opens `link` over the network and reads the invite's preview.
async fn open(invitee: &BigNode, link: &str) -> OpenedInvite {
    call!(
        invitee,
        OpenInvite {
            capability: None,
            invite_link: link.into(),
        }
    )
}

/// `invitee` submits a bid under its own name for the invite in `link`.
async fn bid(invitee: &BigNode, link: &str, name: &str) -> SubmittedInviteBid {
    call!(
        invitee,
        SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: link.into(),
            display_name: Some(name.into()),
            identity: None,
        }
    )
}

/// What `manager` sees of `drawer`'s invites and bids right now.
async fn listed(manager: &BigNode, drawer: &SharedDrawer) -> DrawerInvites {
    call!(
        manager,
        ListInvites {
            capability: None,
            drawer: drawer.id(),
        }
    )
}

/// `manager` admits the bid made in `realm` for the invite of `invite_drawer`.
async fn admit(manager: &BigNode, drawer: &SharedDrawer, invite_drawer: DrawerId, realm: DrawerId) {
    call!(
        manager,
        ManageInvite {
            capability: None,
            drawer: drawer.id(),
            action: InviteAction::AdmitBid {
                invite_drawer,
                invite_realm: realm,
                grant_role: None,
            },
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unacquainted_nodes_join_a_drawer_through_an_invite_link_and_sync_notes() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol"]).await;

    // Alice founds a drawer and writes an initial note before anyone else knows her node.
    let drawer = cluster.share_drawer(0, &[]).await;
    let initial_note = cluster
        .create_note(0, &drawer, "welcome to the drawer")
        .await;
    let issued = issue(cluster.node(0), &drawer, "Field Notes").await;
    let invite_url = issued
        .invite_url
        .clone()
        .expect("base_url produces fragment URL");

    // Both Bob and Carol open the exact same invite link over Iroh (proving Bob's transient
    // `reader_id` session is closed and unserved so Carol is never starved on `D_io`) and submit
    // isolated bids.
    let bob_preview = open(cluster.node(1), &invite_url).await;
    assert_eq!(
        bob_preview.invite.notice.title.as_deref(),
        Some("Field Notes")
    );
    let carol_preview = open(cluster.node(2), &invite_url).await;
    assert_eq!(carol_preview.invite_doc, issued.invite_doc);
    let bob_bid = bid(cluster.node(1), &invite_url, "Bob").await;
    let carol_bid = bid(cluster.node(2), &invite_url, "Carol").await;

    // Alice's usher discovers both bids via `ListInvites`.
    cluster
        .until(async |cluster| {
            listed(cluster.node(0), &drawer)
                .await
                .invites
                .iter()
                .any(|invite| invite.pending_bids.len() == 2)
        })
        .await;

    // Alice admits Bob, then Carol's separate bid as well: the invite has no admission cap, so
    // every reviewed bid is admitted (single-use/caps wait for big tasks).
    admit(
        cluster.node(0),
        &drawer,
        issued.invite_drawer,
        bob_bid.invite_realm,
    )
    .await;
    admit(
        cluster.node(0),
        &drawer,
        issued.invite_drawer,
        carol_bid.invite_realm,
    )
    .await;

    // Each invitee's node verifies `invite_commitment`, binds `G''` and reads Alice's existing
    // note. An initial snapshot and new-document discovery can both work even when the route for
    // subsequent writes to an already-held document has been lost, so edits are checked both ways.
    for member in [1, 2] {
        cluster
            .until(async |cluster| cluster.follows(member, &drawer).await)
            .await;
        cluster
            .note_is(member, &initial_note, "main", "welcome to the drawer")
            .await;
    }
    cluster
        .update_note(0, &initial_note, "main", "v2 by alice")
        .await;
    for member in [1, 2] {
        cluster
            .note_is(member, &initial_note, "main", "v2 by alice")
            .await;
    }
    cluster
        .update_note(1, &initial_note, "main", "v3 by bob")
        .await;
    for reader in [0, 2] {
        cluster
            .note_is(reader, &initial_note, "main", "v3 by bob")
            .await;
    }

    // Bob also publishes a new note that syncs back to Alice.
    let bobs_reply = cluster
        .create_note(1, &drawer, "hello from bob via invite")
        .await;
    cluster
        .note_is(0, &bobs_reply, "main", "hello from bob via invite")
        .await;

    // Bob restarts without an operator reconnect: the invite's own contacts are what bring the
    // session back, and a note Alice writes while he is gone reaches him.
    cluster.stop(1).await;
    let while_gone = cluster
        .create_note(0, &drawer, "written while bob was gone")
        .await;
    cluster.restart(1).await;
    cluster
        .note_is(1, &while_gone, "main", "written while bob was gone")
        .await;
    // Carol still has the latest version across Bob's restart.
    cluster.note_is(2, &initial_note, "main", "v3 by bob").await;

    // Alice revokes the membership her invite granted Bob: his node sees the drawer lapse.
    cluster.revoke(0, &drawer, bob_bid.offered_group).await;
    cluster
        .until(async |cluster| cluster.lapsed(1, &drawer).await)
        .await;
    // A silent drawer is not evidence of revocation. Carol must still be able to read Alice's
    // next edit while Bob is online with his lapsed copy.
    cluster
        .update_note(0, &initial_note, "main", "v4 after revocation")
        .await;
    cluster
        .note_is(2, &initial_note, "main", "v4 after revocation")
        .await;
    if let Some(local_copy) = cluster.read_note(1, &initial_note).await {
        assert_eq!(local_copy.text("main").as_deref(), Some("v3 by bob"));
    }

    // After he dismisses the drawer and restarts, neither it nor a later note reaches him.
    cluster.dismiss(1, &drawer).await;
    cluster.stop(1).await;
    cluster.restart(1).await;
    let after_revocation = cluster
        .create_note(0, &drawer, "written after bob's standing went")
        .await;
    // Carol receiving the note is the evidence that Alice is distributing it.
    cluster
        .note_is(
            2,
            &after_revocation,
            "main",
            "written after bob's standing went",
        )
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(750)).await;
    assert!(
        !cluster.follows(1, &drawer).await,
        "the dismissed drawer came back"
    );
    assert!(
        cluster.read_note(1, &after_revocation).await.is_none(),
        "a note written after revocation reached bob"
    );

    cluster.stop_all().await;
}

/// A bid made while the issuer is offline is owed work, not a failure (ADR 085 §3): the bidder
/// holds the invite document from an earlier preview, persists the attempt and dials nothing on
/// the spot. Both nodes then restart, and the only contact between them is the address the invite
/// named: the bidder's Dialer resubmits the same bid, the issuer admits it, and the bidder's
/// delivery demand is met by its own collection. No test links the nodes.
/// A link is posted where several people see it, so they open it at the same moment. All of them read
/// it as the one reader it names, and the issuer keeps one connection per individual.
#[tokio::test(flavor = "multi_thread")]
async fn several_nodes_open_one_invite_link_at_once() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol", "dave"]).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let issued = issue(cluster.node(0), &drawer, "Field Notes").await;
    let link = issued.invite_link.as_str();
    let opened =
        futures::future::join_all([1, 2, 3].map(|node| open(cluster.node(node), link))).await;
    for preview in opened {
        assert_eq!(preview.invite_doc, issued.invite_doc);
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bid_made_while_the_issuer_is_offline_is_delivered_after_both_nodes_restart() {
    let mut cluster = Cluster::boot(&["alice", "bob"]).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let initial_note = cluster
        .create_note(0, &drawer, "written before the bid")
        .await;
    let issued = issue(cluster.node(0), &drawer, "Field Notes").await;
    let invite_url = issued
        .invite_url
        .clone()
        .expect("base_url produces fragment URL");
    let preview = open(cluster.node(1), &invite_url).await;
    assert_eq!(preview.invite_doc, issued.invite_doc);

    // The issuer goes away before the invitee decides. The bid is persisted with the attempt.
    cluster.stop(0).await;
    let bob_bid = bid(cluster.node(1), &invite_url, "Bob").await;
    cluster.stop(1).await;

    cluster.restart(0).await;
    cluster.restart(1).await;
    // The issuer sees the resubmitted bid although nobody reintroduced the two nodes.
    cluster
        .until(async |cluster| {
            listed(cluster.node(0), &drawer)
                .await
                .invites
                .iter()
                .any(|invite| invite.pending_bids.len() == 1)
        })
        .await;
    admit(
        cluster.node(0),
        &drawer,
        issued.invite_drawer,
        bob_bid.invite_realm,
    )
    .await;

    cluster
        .until(async |cluster| cluster.follows(1, &drawer).await)
        .await;
    cluster
        .note_is(1, &initial_note, "main", "written before the bid")
        .await;
    let reply = cluster
        .create_note(1, &drawer, "hello from bob after the restart")
        .await;
    cluster
        .note_is(0, &reply, "main", "hello from bob after the restart")
        .await;

    cluster.stop_all().await;
}

/// Invites are the member managers' to run, not the owner's alone (ADR 077 §3): a member
/// manager issues, reviews and admits through the host API while the owner only watches, and
/// a plain editor and a Relay are each refused a manager operation by their standing alone, the
/// operator's own credential notwithstanding.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_manager_runs_invites_while_an_editor_and_a_relay_are_refused() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol", "dave", "erin"]).await;
    cluster.connect(Topology::Star).await;
    let drawer = cluster.share_drawer(0, &[1, 2]).await;
    cluster.admit_relay(0, 3, &drawer).await;

    // Alice makes Bob's realm a member manager of the drawer and takes no further part.
    let bob_group = cluster
        .node(1)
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
            change: MemberChange::AddMemberManager { who: bob_group },
        }
    );
    cluster
        .until(async |cluster| try_call!(cluster.node(1), list_request(&drawer)).is_ok())
        .await;

    // A node that has not received the drawer yet answers that it does not know it.
    cluster
        .until(async |cluster| {
            for refused in [2, 3] {
                if matches!(
                    try_call!(cluster.node(refused), list_request(&drawer)),
                    Err(ClientError::Method(DrawersError::UnknownDrawer(_)))
                ) {
                    return false;
                }
            }
            true
        })
        .await;

    // Neither an editor nor a Relay administers the drawer's members, so neither may list,
    // issue or decide: each refusal is the standing, before any link or bid is looked at.
    for refused in [2, 3] {
        // The refusal is judged from the drawer's descriptor, and only Bob's was waited for above:
        // a node it has not reached yet answers that it does not know the drawer.
        cluster
            .until(async |cluster| {
                !matches!(
                    try_call!(cluster.node(refused), list_request(&drawer)),
                    Err(ClientError::Method(DrawersError::UnknownDrawer(_)))
                )
            })
            .await;
        let error = try_call!(cluster.node(refused), list_request(&drawer))
            .expect_err("a non-manager is refused");
        assert!(
            matches!(error, ClientError::Method(DrawersError::Denied)),
            "{}: {error:?}",
            cluster.nickname(refused)
        );
        let error = try_call!(
            cluster.node(refused),
            IssueInvite {
                host: None,
                capability: None,
                drawer: drawer.id(),
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice {
                    tier: KnownInviteNoticeTier::Detailed.into(),
                    title: None,
                    summary: None,
                    extra: Default::default(),
                },
                expires_at: None,
                base_url: None,
            }
        )
        .expect_err("a non-manager is refused");
        assert!(
            matches!(error, ClientError::Method(DrawersError::Denied)),
            "{}: {error:?}",
            cluster.nickname(refused)
        );
    }

    // Bob issues the invite; Erin, whom nobody linked to Bob, bids through the address it names.
    let issued = issue(cluster.node(1), &drawer, "Run by the manager").await;
    let invite_url = issued.invite_url.clone().unwrap();
    let erin_bid = bid(cluster.node(4), &invite_url, "Erin").await;
    tracing::info!("STEP waiting for Bob to list Erin's pending bid");
    cluster
        .until(async |cluster| {
            listed(cluster.node(1), &drawer)
                .await
                .invites
                .iter()
                .any(|invite| invite.pending_bids.len() == 1)
        })
        .await;
    tracing::info!("STEP Bob is admitting Erin");
    admit(
        cluster.node(1),
        &drawer,
        issued.invite_drawer,
        erin_bid.invite_realm,
    )
    .await;
    tracing::info!("STEP waiting for Erin to collect the admission");
    cluster
        .until(async |cluster| cluster.follows(4, &drawer).await)
        .await;

    // The owner learns the manager's decision and the profile it minted, without acting.
    tracing::info!("STEP waiting for Alice to observe Bob's admission decision");
    cluster
        .until(async |cluster| {
            listed(cluster.node(0), &drawer)
                .await
                .invites
                .iter()
                .flat_map(|invite| &invite.admissions)
                .any(|admission| {
                    admission.offered_group == erin_bid.offered_group
                        && admission.profile_doc.is_some()
                        && admission.status.known() == Some(KnownInviteAdmissionStatus::Admitted)
                })
        })
        .await;

    cluster.stop_all().await;
}

/// A manager's listing request for `drawer`.
fn list_request(drawer: &SharedDrawer) -> ListInvites {
    ListInvites {
        capability: None,
        drawer: drawer.id(),
    }
}
