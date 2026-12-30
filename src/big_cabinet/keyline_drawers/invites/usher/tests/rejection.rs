use std::collections::BTreeSet;
use std::convert::Infallible;

use big_cabinet_core::DatumKey;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteNotice;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::invite::InviteAdmission;
use big_cabinet_core::invite::KnownInviteGrantRole;

use crate::keyline_drawers::follow::InviteWatches;
use crate::keyline_drawers::invites::doc_ops::read_datum;
use crate::keyline_drawers::invites::doc_ops::read_hydrated;
use crate::keyline_drawers::invites::tests::Mesh;
use crate::keyline_drawers::invites::tests::Site;
use crate::keyline_drawers::invites::tests::until;
use crate::keyline_drawers::realm::UnboundRealm;
use crate::keyline_drawers::signed;

async fn issue(manager: &Site) -> (DrawerRef, IssuedInvite) {
    let drawers = &manager.drawers;
    let target = drawers.create(DocKind::everything(), false).await.unwrap();
    let issued = drawers
        .issue_invite(IssueInvite {
            host: None,
            capability: None,
            drawer: target.drawer,
            grant_role: KnownInviteGrantRole::MemberRead,
            notice: InviteNotice::default(),
            expires_at: None,
            base_url: None,
        })
        .await
        .unwrap();
    (target, issued)
}

async fn submit(bidder: &Site, invite: &IssuedInvite) -> UnboundRealm {
    let submitted = bidder
        .drawers
        .submit_invite_bid(SubmitInviteBid {
            present_profile: false,
            capability: None,
            invite_link: invite.invite_link.clone(),
            display_name: None,
            identity: None,
        })
        .await
        .unwrap();
    // Leases are keyed by document, not by the public submission receipt.
    let attempt = bidder
        .drawers
        .realms()
        .unbound_realm(submitted.offered_group)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.invite_drawer, invite.invite_drawer);
    assert_eq!(attempt.invite_realm, submitted.invite_realm);
    attempt
}

#[tokio::test(flavor = "multi_thread")]
async fn rejecting_a_bid_releases_its_cached_usher_interests_without_an_authority_change() {
    let mesh = Mesh::start();
    let manager = Site::boot(0, &mesh).await;
    let bidder = Site::boot(1, &mesh).await;
    let drawers = &manager.drawers;
    let (target, issued) = issue(&manager).await;
    let bid = submit(&bidder, &issued).await;
    until("the manager can review the bid", || async {
        let listed = drawers.list_invites(target.drawer).await.unwrap();
        !listed.invites[0].pending_bids.is_empty()
    })
    .await;
    let mut watches = InviteWatches::default();
    let before = drawers.metadata_interests(&mut watches).await.unwrap();
    let usher = watches.ushers[&bid.invite_drawer.node()].usher;
    assert!(before.contains(&(usher, bid.bid_doc)));
    assert_eq!(before.iter().filter(|(who, _)| *who == usher).count(), 2);
    drawers
        .manage_invite(
            target.drawer,
            InviteAction::RejectBid {
                invite_drawer: bid.invite_drawer,
                invite_realm: bid.invite_realm,
            },
        )
        .await
        .unwrap();
    // No certificate notification or manual invalidation between passes.
    let after = drawers.metadata_interests(&mut watches).await.unwrap();
    assert!(!after.iter().any(|(who, _)| *who == usher));
    let restarted = drawers
        .metadata_interests(&mut InviteWatches::default())
        .await
        .unwrap();
    assert!(!restarted.iter().any(|(who, _)| *who == usher));
    bidder.shutdown().await;
    manager.shutdown().await;
    mesh.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn admission_keeps_only_the_bound_bid_and_refills_the_pending_window() {
    let mesh = Mesh::start();
    let manager = Site::boot(0, &mesh).await;
    let alice = Site::boot(1, &mesh).await;
    let bob = Site::boot(2, &mesh).await;
    let drawers = &manager.drawers;
    let (target, invite) = issue(&manager).await;
    let a = submit(&alice, &invite).await;
    let b = submit(&bob, &invite).await;
    until("both bids reached the manager", || async {
        let listed = drawers.list_invites(target.drawer).await.unwrap();
        listed.invites[0].pending_bids.len() == 2
    })
    .await;
    let project = async |watches: &mut InviteWatches| {
        let wanted = drawers.project_metadata(watches, 1).await.unwrap();
        let usher = watches.ushers[&invite.invite_drawer.node()].usher;
        wanted
            .into_iter()
            .filter_map(|(who, doc)| (who == usher).then_some(doc))
            .collect::<BTreeSet<_>>()
    };
    let mut watches = InviteWatches::default();
    let initial = project(&mut watches).await;
    assert_eq!(initial.len(), 2);
    let (selected, next) = if initial.contains(&a.bid_doc) {
        (a, b)
    } else {
        (b, a)
    };
    assert!(initial.contains(&selected.bid_doc));
    drawers
        .manage_invite(
            target.drawer,
            InviteAction::AdmitBid {
                invite_drawer: invite.invite_drawer,
                invite_realm: selected.invite_realm,
                grant_role: None,
            },
        )
        .await
        .unwrap();
    // Reuse the cache without advancing either graph cursor. ManagerMeta alone
    // has to retire the descriptor and make room for the other attempt.
    let delivered = project(&mut watches).await;
    assert_eq!(delivered.len(), 3);
    assert!(delivered.contains(&selected.bid_doc));
    assert!(delivered.contains(&next.bid_doc));
    assert_eq!(delivered.intersection(&initial).count(), 1);
    assert_eq!(project(&mut InviteWatches::default()).await, delivered);

    let open = drawers.get(target).await.unwrap();
    let meta = open.manager_meta_doc();
    let by = open.acting().device;
    let hive = &manager.test.hive;
    let slot = format!("{}:{}", invite.invite_drawer, selected.invite_realm);
    let key = DatumKey::from_text(InviteAdmission::ID, &slot).unwrap();
    let mut approval = read_hydrated(hive, meta, move |doc| {
        read_datum::<InviteAdmission>(doc, &slot)
    })
    .await
    .unwrap()
    .flatten()
    .unwrap();
    // A signed pointer and even usher Read are insufficient: the descriptor
    // isn't rooted as the admitted bid in this attempt.
    approval.bid_doc = approval.invite_realm_descriptor.clone();
    signed::edit(
        hive,
        by,
        meta,
        vec![(key.clone(), serde_json::to_value(approval).unwrap())],
    )
    .await
    .unwrap();
    let remaining = project(&mut watches).await;
    assert_eq!(remaining.len(), 2);
    assert!(remaining.contains(&next.bid_doc));
    assert!(remaining.is_disjoint(&initial));

    let (handle, removal) =
        signed::prepare_as::<Infallible>(hive, by, by, meta, Vec::new(), BTreeSet::from([key]))
            .await
            .unwrap()
            .unwrap();
    handle.edit(by, removal).await.unwrap();
    assert_eq!(project(&mut watches).await, initial);
    drop((handle, open));
    bob.shutdown().await;
    alice.shutdown().await;
    manager.shutdown().await;
    mesh.shutdown().await;
}
