use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteNoticeTier;
use big_cabinet_core::profile::VerificationStatus;

use super::*;
use crate::keyline_drawers::invites::tests::Mesh;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::invites::tests::until;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::test_hive::NODE;
use crate::keyline_drawers::test_hive::index;

fn named(name: &str) -> DrawerText {
    DrawerText {
        title: Some(name.into()),
        description: None,
    }
}

async fn invited(site: &Site) -> (DrawerId, IssuedInvite) {
    let drawer = site
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap()
        .drawer;
    let issued = site
        .drawers
        .issue_invite(IssueInvite {
            capability: None,
            drawer,
            grant_role: KnownInviteGrantRole::MemberRead,
            notice: InviteNotice {
                tier: KnownInviteNoticeTier::Minimal.into(),
                title: None,
                summary: None,
                extra: Default::default(),
            },
            expires_at: None,
            base_url: None,
            host: None,
        })
        .await
        .unwrap();
    (drawer, issued)
}

/// Bid under a stated name, or with this node's own profile.
async fn bid(
    site: &Site,
    issued: &IssuedInvite,
    stated: Option<&str>,
) -> Result<SubmittedInviteBid, HostError> {
    site.drawers
        .submit_invite_bid(SubmitInviteBid {
            capability: None,
            invite_link: issued.invite_link.clone(),
            display_name: stated.map(Into::into),
            identity: None,
            present_profile: stated.is_none(),
        })
        .await
}

/// The bid of `proxy`, once `site` has it.
async fn pending(site: &Site, drawer: DrawerId, proxy: GroupKey) -> InviteBidView {
    let find = async || {
        site.drawers
            .list_invites(drawer)
            .await
            .unwrap()
            .invites
            .into_iter()
            .flat_map(|invite| invite.pending_bids)
            .find(|bid| bid.offered_group == proxy)
    };
    until("the bid arrives", || async { find().await.is_some() }).await;
    find().await.unwrap()
}

async fn admit(site: &Site, drawer: DrawerId, issued: &IssuedInvite, bid: &SubmittedInviteBid) {
    site.drawers
        .manage_invite(
            drawer,
            InviteAction::AdmitBid {
                invite_drawer: issued.invite_drawer,
                invite_realm: bid.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
}

/// How `site` is shown the member `proxy`: its name, and how far that is proven.
async fn shown(
    site: &Site,
    drawer: DrawerId,
    proxy: GroupKey,
) -> Option<(Option<String>, Option<VerificationStatus>)> {
    let members: Vec<MemberEntry> = site.drawers.list_members(drawer).await.ok()?;
    members
        .into_iter()
        .find(|member| member.proxy == proxy)
        .map(|member| (member.display_name, member.verification))
}

fn as_named(
    name: &str,
    status: VerificationStatus,
) -> Option<(Option<String>, Option<VerificationStatus>)> {
    Some((Some(name.into()), Some(status)))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_joins_with_its_own_profile_and_only_managers_can_verify_it() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let carol = Site::boot(2, &mesh).await;
    let founded = bob.drawers.change_own_profile(named("Bob")).await.unwrap();
    assert_eq!(founded.display_name.as_deref(), Some("Bob"));

    let (drawer, issued) = invited(&alice).await;
    let bobs = bid(&bob, &issued, None).await.unwrap();
    let carols = bid(&carol, &issued, Some("Carol")).await.unwrap();

    // The manager hears that there is a profile before it has it.
    let before = pending(&alice, drawer, bobs.offered_group).await;
    assert_eq!(before.display_name, None);
    assert_eq!(before.verification, Some(VerificationStatus::Unavailable));
    alice
        .drawers
        .fetch_profile(drawer, bobs.offered_group)
        .await
        .unwrap();
    let fetched = pending(&alice, drawer, bobs.offered_group).await;
    assert_eq!(fetched.display_name.as_deref(), Some("Bob"));
    assert_eq!(fetched.verification, Some(VerificationStatus::Verified));
    let stated = pending(&alice, drawer, carols.offered_group).await;
    assert_eq!(stated.display_name.as_deref(), Some("Carol"));
    assert_eq!(stated.verification, Some(VerificationStatus::Claimed));

    admit(&alice, drawer, &issued, &bobs).await;
    admit(&alice, drawer, &issued, &carols).await;
    assert_eq!(
        shown(&alice, drawer, bobs.offered_group).await,
        as_named("Bob", VerificationStatus::Verified)
    );
    assert_eq!(
        shown(&alice, drawer, carols.offered_group).await,
        as_named("Carol", VerificationStatus::Claimed)
    );

    // A member that manages nothing sees the name the manager wrote down, and has no ticket.
    until("carol sees bob's name", || async {
        shown(&carol, drawer, bobs.offered_group).await
            == as_named("Bob", VerificationStatus::Claimed)
    })
    .await;
    let refused = carol
        .drawers
        .fetch_profile(drawer, bobs.offered_group)
        .await;
    assert!(
        matches!(refused, Err(HostError::Drawer(DrawerError::Denied { .. }))),
        "{refused:?}"
    );

    // Bob's ticket and his proof beside Carol's proxy: the proof names the proxy it was made for.
    let open = alice.drawers.open_drawer(drawer).await.unwrap();
    let from = bobs.offered_group.to_string();
    let to = carols.offered_group.to_string();
    edit_hydrated(
        alice.drawers.hive(),
        open.manager_meta_doc(),
        open.acting().device,
        move |tx| {
            let mut ticket = read_datum::<DocTicket>(tx, &from)?.expect("bob's ticket");
            ticket.via.clear();
            let identity = read_datum::<Identity>(tx, &from)?.expect("bob's identity");
            write_datum(tx, &to, &ticket)?;
            write_datum(tx, &to, &identity)
        },
    )
    .await
    .unwrap();
    drop(open);
    assert_eq!(
        shown(&alice, drawer, carols.offered_group).await,
        as_named("Bob", VerificationStatus::Claimed)
    );

    for site in [carol, bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_has_one_profile_that_survives_reopening_and_a_change_of_name() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    assert_eq!(bob.drawers.own_profile().await.unwrap(), None);
    let (drawer, issued) = invited(&alice).await;
    let unnamed = bid(&bob, &issued, None).await;
    assert!(unnamed.is_err(), "there is no profile to present yet");

    // Two first changes at once are of one profile.
    let (first, second) = tokio::join!(
        bob.drawers.change_own_profile(named("Bob")),
        bob.drawers.change_own_profile(DrawerText {
            title: None,
            description: Some("Plants oaks".into()),
        }),
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_eq!((&first.did, &first.doc), (&second.did, &second.doc));

    let reopened = KeylineDrawers::open(
        &bob.test.hive,
        bob.test.db.clone(),
        index(&bob.test.db).await,
        std::sync::Arc::clone(&bob.test.secrets),
        NODE,
        std::sync::Arc::clone(&bob.endpoint) as _,
    )
    .await
    .unwrap();
    let renamed = reopened.change_own_profile(named("Robert")).await.unwrap();
    assert_eq!(
        renamed,
        service::OwnProfile {
            did: first.did,
            doc: first.doc,
            display_name: Some("Robert".into()),
            description: Some("Plants oaks".into()),
        }
    );
    drop(reopened);
    // It is not a drawer the person has.
    assert_eq!(bob.drawers.list_drawers().await.unwrap(), Vec::new());

    let presented = bid(&bob, &issued, None).await.unwrap();
    pending(&alice, drawer, presented.offered_group).await;
    alice
        .drawers
        .fetch_profile(drawer, presented.offered_group)
        .await
        .unwrap();
    let seen = pending(&alice, drawer, presented.offered_group).await;
    assert_eq!(seen.display_name.as_deref(), Some("Robert"));
    assert_eq!(seen.verification, Some(VerificationStatus::Verified));

    for site in [bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}
