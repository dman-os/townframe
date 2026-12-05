//! Keyhive-native drawer invites over real Iroh endpoints (ADR 077): unacquainted nodes open a
//! shareable invite link, submit isolated per-invitee bids, and join a drawer with commitment
//! verification and document sync — without `Cluster::connect`, `PrepareAdmission`, or out-of-band
//! contact-card exchange.

use super::harness::Cluster;
use super::operator;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteNoticeTier;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;

#[tokio::test(flavor = "multi_thread")]
async fn unacquainted_nodes_join_a_drawer_through_an_invite_link_and_sync_notes() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol"]).await;

    // Alice founds a drawer and writes an initial note before anyone else knows her node.
    let drawer = cluster.share_drawer(0, &[]).await;
    let initial_note = cluster
        .create_note(0, &drawer, "welcome to the drawer")
        .await;

    let alice = cluster.node(0);
    let issued = alice
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(alice).metadata(),
            IssueInvite {
                capability: None,
                drawer: drawer.reference.clone(),
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice {
                    tier: KnownInviteNoticeTier::Detailed.into(),
                    title: Some("Field Notes".into()),
                    summary: Some("Invite-only drawer".into()),
                    extra: Default::default(),
                },
                expires_at: None,
                max_admissions: Some(1),
                base_url: Some("https://daybook.local/join".into()),
            },
        )
        .await
        .unwrap();
    let invite_url = issued
        .invite_url
        .clone()
        .expect("base_url produces fragment URL");

    // Both Bob and Carol open the exact same invite link over Iroh (proving Bob's transient
    // `reader_id` session is closed and unserved so Carol is never starved on `D_io`) and submit
    // isolated bids.
    let bob = cluster.node(1);
    let bob_preview = bob
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(bob).metadata(),
            OpenInvite {
                capability: None,
                invite_link: invite_url.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bob_preview.invite.notice.title.as_deref(),
        Some("Field Notes")
    );

    let carol = cluster.node(2);
    let carol_preview = carol
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(carol).metadata(),
            OpenInvite {
                capability: None,
                invite_link: invite_url.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(carol_preview.invite_doc, issued.invite_doc);

    let bob_bid = bob
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(bob).metadata(),
            SubmitInviteBid {
                capability: None,
                invite_link: invite_url,
                display_name: Some("Bob".into()),
                did_claim: Some("did:plc:bob".into()),
                did_proof: None,
            },
        )
        .await
        .unwrap();
    let carol_bid = carol
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(carol).metadata(),
            SubmitInviteBid {
                capability: None,
                invite_link: issued.invite_link.clone(),
                display_name: Some("Carol".into()),
                did_claim: None,
                did_proof: None,
            },
        )
        .await
        .unwrap();

    // Alice's usher discovers both bids via `ListInvites`.
    cluster
        .until(async |cluster| {
            let alice = cluster.node(0);
            let listed = alice
                .core
                .drawers
                .client
                .call_with(
                    RequestContext::root(),
                    operator(alice).metadata(),
                    ListInvites {
                        capability: None,
                        drawer: drawer.reference.clone(),
                    },
                )
                .await
                .unwrap();
            listed.invites.len() == 1 && listed.invites[0].pending_bids.len() == 2
        })
        .await;

    // Alice admits Bob; admitting Carol afterwards hits `max_admissions == 1` (`InviteExhausted`).
    let alice = cluster.node(0);
    alice
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(alice).metadata(),
            ManageInvite {
                capability: None,
                drawer: drawer.reference.clone(),
                action: InviteAction::AdmitBid {
                    invite_drawer: issued.invite_drawer.drawer,
                    invite_realm: bob_bid.invite_realm.drawer,
                    grant_role: None,
                },
            },
        )
        .await
        .unwrap();
    let carol_attempt = alice
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(alice).metadata(),
            ManageInvite {
                capability: None,
                drawer: drawer.reference.clone(),
                action: InviteAction::AdmitBid {
                    invite_drawer: issued.invite_drawer.drawer,
                    invite_realm: carol_bid.invite_realm.drawer,
                    grant_role: None,
                },
            },
        )
        .await;
    assert!(
        matches!(
            carol_attempt,
            Err(ClientError::Method(DrawersError::InviteExhausted))
        ),
        "expected InviteExhausted, got {carol_attempt:?}"
    );

    // Bob's node verifies `invite_commitment`, binds `G''`, reads Alice's existing note, and
    // publishes a new note that syncs back to Alice.
    cluster
        .until(async |cluster| cluster.follows(1, &drawer).await)
        .await;
    cluster
        .note_is(1, &initial_note, "main", "welcome to the drawer")
        .await;
    let bobs_reply = cluster
        .create_note(1, &drawer, "hello from bob via invite")
        .await;
    cluster
        .note_is(0, &bobs_reply, "main", "hello from bob via invite")
        .await;

    // Carol holds no standing in Alice's drawer.
    let carol = cluster.node(2);
    let carol_drawers = carol
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(carol).metadata(),
            ListDrawers { capability: None },
        )
        .await
        .unwrap();
    assert!(
        carol_drawers
            .drawers
            .iter()
            .all(|d| d.drawer.drawer != drawer.id())
    );

    cluster.stop_all().await;
}
