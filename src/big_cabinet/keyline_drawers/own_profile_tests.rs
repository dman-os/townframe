use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::PresentedAs;
use big_cabinet_core::drawer::service::ProfileFetch;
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
) -> Option<(Option<String>, VerificationStatus)> {
    let members: Vec<MemberEntry> = site.drawers.list_members(drawer).await.ok()?;
    members
        .into_iter()
        .find(|member| member.proxy == proxy)
        .map(|member| (member.display_name, member.verification))
}

fn as_named(
    name: &str,
    status: VerificationStatus,
) -> Option<(Option<String>, VerificationStatus)> {
    Some((Some(name.into()), status))
}

/// The row of `proxy` as `site` is shown it.
async fn row(site: &Site, drawer: DrawerId, proxy: GroupKey) -> MemberEntry {
    let members = site.drawers.list_members(drawer).await.unwrap();
    members.into_iter().find(|row| row.proxy == proxy).unwrap()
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
    assert_eq!(before.verification, VerificationStatus::Unavailable);
    let fetch = async |proxy| alice.drawers.fetch_profile(drawer, proxy).await.unwrap();
    assert_eq!(fetch(bobs.offered_group).await, ProfileFetch::Held);
    assert_eq!(fetch(GroupKey([0; 32])).await, ProfileFetch::NotPresented);
    let fetched = pending(&alice, drawer, bobs.offered_group).await;
    assert_eq!(fetched.display_name.as_deref(), Some("Bob"));
    assert_eq!(fetched.verification, VerificationStatus::Verified);
    let stated = pending(&alice, drawer, carols.offered_group).await;
    assert_eq!(stated.display_name.as_deref(), Some("Carol"));
    assert_eq!(stated.verification, VerificationStatus::Claimed);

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

    // The document that says who Bob is belongs to him, so he can write another DID into it. What
    // the managers are shown beside "verified" is still the DID that was checked.
    // Carol may have joined before he has.
    until("bob joins and is shown himself", || async {
        shown(&bob, drawer, bobs.offered_group).await
            == as_named("Bob", VerificationStatus::Claimed)
    })
    .await;
    let doc = {
        let open = bob.drawers.open_drawer(drawer).await.unwrap();
        let reference: DatumReference = row(&bob, drawer, bobs.offered_group)
            .await
            .profile_ref
            .unwrap()
            .parse()
            .unwrap();
        let ReferenceDocId::Concrete(doc) = reference.document().clone() else {
            unreachable!("a member's document is named");
        };
        edit_hydrated(bob.drawers.hive(), &doc, open.acting().device, |tx| {
            let mut identity = read_datum::<Identity>(tx, "main")?.expect("bob's identity");
            identity.method = IdentityMethod::Did(Did {
                did: "did:plc:somebody-else".into(),
                proof: None,
                extra: Default::default(),
            });
            write_datum(tx, "main", &identity)
        })
        .await
        .unwrap();
        doc
    };
    until("alice has bob's edit", || async {
        read_hydrated(alice.drawers.hive(), &doc, |doc| {
            read_datum::<Identity>(doc, "main")
        })
        .await
        .unwrap()
        .flatten()
        .is_some_and(|identity| {
            matches!(identity.method, IdentityMethod::Did(did) if did.did.contains("somebody"))
        })
    })
    .await;
    let judged = row(&alice, drawer, bobs.offered_group).await;
    assert_eq!(judged.verification, VerificationStatus::Verified);
    assert_eq!(judged.identity_did, Some(founded.did));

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
    // It lends her no name, not even the one she was admitted with.
    assert_eq!(
        shown(&alice, drawer, carols.offered_group).await,
        Some((None, VerificationStatus::Invalid))
    );
    assert_eq!(
        row(&alice, drawer, carols.offered_group).await.identity_did,
        None
    );
    assert_eq!(fetch(carols.offered_group).await, ProfileFetch::Invalid);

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
    assert_eq!(seen.verification, VerificationStatus::Verified);

    for site in [bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_founds_a_drawer_chooses_who_they_are_in_it_and_can_take_it_back() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    let (drawer, issued) = invited(&alice).await;
    let bobs = bid(&bob, &issued, Some("Bob")).await.unwrap();
    pending(&alice, drawer, bobs.offered_group).await;
    admit(&alice, drawer, &issued, &bobs).await;
    let proxy = alice
        .drawers
        .open_drawer(drawer)
        .await
        .unwrap()
        .acting()
        .group;

    let present = async |present| alice.drawers.present_profile(drawer, present).await;
    let nobody = Some((None, VerificationStatus::NotPresented));
    // What Alice is shown of herself, and what Bob, who manages nothing, comes to see.
    let both = async |hers, his| {
        assert_eq!(shown(&alice, drawer, proxy).await, hers);
        let (bob, his) = (&bob, &his);
        until("bob sees who alice is", || async move {
            shown(bob, drawer, proxy).await == *his
        })
        .await;
    };

    both(nobody.clone(), nobody.clone()).await;
    // There is nothing to take back, and no profile to present.
    present(PresentedAs::Nobody).await.unwrap();
    assert!(present(PresentedAs::OwnProfile).await.is_err());
    both(nobody.clone(), nobody.clone()).await;

    let own = alice
        .drawers
        .change_own_profile(named("Alice"))
        .await
        .unwrap();
    // A profile is not presented anywhere by being made.
    both(nobody.clone(), nobody.clone()).await;

    let verified = as_named("Alice", VerificationStatus::Verified);
    let claimed = |name| as_named(name, VerificationStatus::Claimed);
    // Taking it back is a signed change, so it can be presented again.
    for _ in 0..2 {
        present(PresentedAs::OwnProfile).await.unwrap();
        both(verified.clone(), claimed("Alice")).await;
        assert_eq!(
            row(&alice, drawer, proxy).await.identity_did.as_ref(),
            Some(&own.did)
        );
        present(PresentedAs::Nobody).await.unwrap();
        both(nobody.clone(), nobody.clone()).await;
        assert_eq!(row(&alice, drawer, proxy).await.identity_did, None);
    }
    present(PresentedAs::OwnProfile).await.unwrap();
    present(PresentedAs::Stated {
        display_name: "Al".into(),
    })
    .await
    .unwrap();
    both(claimed("Al"), claimed("Al")).await;

    // Bob chose when he asked to join.
    let refused = bob
        .drawers
        .present_profile(drawer, PresentedAs::Nobody)
        .await;
    assert!(
        matches!(refused, Err(HostError::Drawer(DrawerError::Denied { .. }))),
        "{refused:?}"
    );

    for site in [bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}
