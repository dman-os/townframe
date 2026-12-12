//! Keyhive-native drawer invites over real Iroh endpoints (ADR 077): unacquainted nodes open a
//! shareable invite link, submit isolated per-invitee bids, and join a drawer with commitment
//! verification and document sync — without `Cluster::connect`, `PrepareAdmission`, or out-of-band
//! contact-card exchange.

use super::harness::Cluster;
use super::harness::SharedDrawer;
use super::operator;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteNoticeTier;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::RequestContext;

#[tokio::test(flavor = "multi_thread")]
async fn unacquainted_nodes_join_a_drawer_through_an_invite_link_and_sync_notes() {
    let mut cluster = Cluster::boot(&["alice", "bob", "carol"]).await;

    // Alice founds a drawer and writes an initial note before anyone else knows her node.
    let drawer = cluster.share_drawer(0, &[]).await;
    let initial_note = cluster
        .create_note(0, &drawer, "welcome to the drawer")
        .await;
    let issued = issue_invite(&cluster, &drawer).await;
    let invite_url = issued
        .invite_url
        .clone()
        .expect("a base_url produces a fragment URL");

    // Both Bob and Carol open the exact same invite link over Iroh (proving Bob's transient
    // `reader_id` session is closed and unserved so Carol is never starved on `D_io`) and submit
    // isolated bids.
    let bob_preview = open_invite(&cluster, 1, &invite_url).await;
    assert_eq!(
        bob_preview.invite.notice.title.as_deref(),
        Some("Field Notes")
    );
    let carol_preview = open_invite(&cluster, 2, &invite_url).await;
    assert_eq!(carol_preview.invite_doc, issued.invite_doc);

    let bob_bid = submit_bid(&cluster, 1, "Bob", Some("did:plc:bob"), &invite_url).await;
    let carol_bid = submit_bid(&cluster, 2, "Carol", None, &issued.invite_link).await;

    // Alice's usher discovers both bids via `ListInvites`.
    cluster
        .until(async |cluster| {
            let listed = list_invites(cluster, 0, &drawer).await;
            listed.invites.len() == 1 && listed.invites[0].pending_bids.len() == 2
        })
        .await;

    // Alice admits Bob, then Carol's separate bid as well: the invite has no admission cap, so
    // every reviewed bid is admitted (single-use/caps wait for big tasks).
    admit_bid(&cluster, &drawer, &issued, &bob_bid).await;
    admit_bid(&cluster, &drawer, &issued, &carol_bid).await;

    // An initial snapshot and new-document discovery can both work even when the
    // route for subsequent writes to an already-held document has been lost.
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

    // Bob restarts without an operator reconnect: the dial his bid recorded is what brings the
    // session back, and a note Alice writes while he is gone reaches him.
    cluster.stop(1).await;
    cluster.restart(1).await;
    let while_gone = cluster
        .create_note(0, &drawer, "written while bob was gone")
        .await;
    cluster
        .note_is(1, &while_gone, "main", "written while bob was gone")
        .await;

    // Carol still follows the drawer and retains the latest version across Bob's restart.
    cluster
        .until(async |cluster| cluster.follows(2, &drawer).await)
        .await;
    cluster.note_is(2, &initial_note, "main", "v3 by bob").await;

    revoke_member_and_dismiss(&mut cluster, &drawer, &initial_note, "Bob").await;

    cluster.stop_all().await;
}

/// Alice shares `drawer` under an invite that names its notice; the link she hands out is the
/// fragment URL her invite link and base URL compose.
async fn issue_invite(cluster: &Cluster, drawer: &SharedDrawer) -> IssuedInvite {
    let alice = cluster.node(0);
    alice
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
                base_url: Some("https://daybook.local/join".into()),
            },
        )
        .await
        .unwrap()
}

/// `node` opens `link` on its operator port, reading the invite through the usher it reaches.
async fn open_invite(cluster: &Cluster, node: usize, link: &str) -> OpenedInvite {
    let opener = cluster.node(node);
    opener
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(opener).metadata(),
            OpenInvite {
                capability: None,
                invite_link: link.into(),
            },
        )
        .await
        .unwrap()
}

/// `node` mints its own bid realm for `link` under `display_name` and publishes the bid.
async fn submit_bid(
    cluster: &Cluster,
    node: usize,
    display_name: &str,
    did_claim: Option<&str>,
    link: &str,
) -> SubmittedInviteBid {
    let bidder = cluster.node(node);
    bidder
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(bidder).metadata(),
            SubmitInviteBid {
                capability: None,
                invite_link: link.into(),
                display_name: Some(display_name.into()),
                did_claim: did_claim.map(Into::into),
                did_proof: None,
            },
        )
        .await
        .unwrap()
}

async fn list_invites(cluster: &Cluster, node: usize, drawer: &SharedDrawer) -> DrawerInvites {
    let manager = cluster.node(node);
    manager
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(manager).metadata(),
            ListInvites {
                capability: None,
                drawer: drawer.reference.clone(),
            },
        )
        .await
        .unwrap()
}

/// Alice's usher admits `bid` to her drawer, naming the bid's own realm as the one admitted.
async fn admit_bid(
    cluster: &Cluster,
    drawer: &SharedDrawer,
    issued: &IssuedInvite,
    bid: &SubmittedInviteBid,
) {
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
                    invite_realm: bid.invite_realm.drawer,
                    grant_role: None,
                },
            },
        )
        .await
        .unwrap();
}

/// Alice revokes the standing of the member she admitted under `display_name`. Her recorded dial
/// to that member's drawer device goes with it, his node sees the drawer lapse, and after he
/// dismisses it and restarts, neither the drawer nor a note written afterwards reaches him.
async fn revoke_member_and_dismiss(
    cluster: &mut Cluster,
    drawer: &SharedDrawer,
    initial_note: &super::DocId,
    display_name: &str,
) {
    let listed = list_invites(cluster, 0, drawer).await;
    let group = listed.invites[0]
        .admissions
        .iter()
        .find(|admission| admission.display_name.as_deref() == Some(display_name))
        .unwrap_or_else(|| panic!("{display_name}'s admission"))
        .offered_group;
    let member = 1;
    let device = cluster
        .node(member)
        .core
        .drawers
        .drawers
        .realm(drawer.id())
        .await
        .unwrap()
        .device;
    cluster.revoke(0, drawer, group).await;
    assert!(
        !recorded_dials(cluster, 0).await.contains(&hex(device)),
        "alice still dials the member she removed"
    );
    cluster
        .until(async |cluster| cluster.lapsed(member, drawer).await)
        .await;
    // A silent drawer is not evidence of revocation. Carol must still be able to
    // read Alice's next edit while Bob is online with his lapsed copy.
    cluster
        .update_note(0, initial_note, "main", "v4 after revocation")
        .await;
    cluster
        .note_is(2, initial_note, "main", "v4 after revocation")
        .await;
    if let Some(local_copy) = cluster.read_note(member, initial_note).await {
        assert_eq!(local_copy.text("main").as_deref(), Some("v3 by bob"));
    }
    cluster.dismiss(member, drawer).await;
    cluster.stop(member).await;
    cluster.restart(member).await;
    let after_revocation = cluster
        .create_note(
            0,
            drawer,
            &format!("written after {display_name}'s standing went"),
        )
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(750)).await;
    assert!(
        !cluster.follows(member, drawer).await,
        "the dismissed drawer came back"
    );
    assert!(
        cluster.read_note(member, &after_revocation).await.is_none(),
        "a note written after revocation reached {display_name}"
    );
}

/// The peers `node` records a durable dial for, as its table spells them.
async fn recorded_dials(cluster: &Cluster, node: usize) -> Vec<String> {
    let rows: Vec<sqlite_rs::Row> = sqlite_rs::Sql::new("SELECT peer_identifier FROM realm_dials")
        .query(&cluster.node(node).core.sql)
        .await
        .unwrap()
        .all()
        .unwrap();
    rows.iter()
        .map(|row| row.get::<String>("peer_identifier").unwrap())
        .collect()
}

/// An individual's key as the recorded-dial table spells it.
fn hex(who: IndividualId) -> String {
    Identifier::from(who)
        .to_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
