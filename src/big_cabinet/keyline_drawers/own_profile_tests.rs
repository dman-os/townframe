use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteGrantRole;

use super::*;
use crate::keyline_drawers::invites::tests::Mesh;
use crate::keyline_drawers::invites::tests::Site;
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
        .unwrap();
    let issued = site
        .drawers
        .issue_invite(IssueInvite {
            capability: None,
            drawer,
            grant_role: KnownInviteGrantRole::MemberRead,
            notice: InviteNotice::default(),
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

#[tokio::test(flavor = "multi_thread")]
async fn a_node_has_one_profile_that_survives_reopening_and_a_change_of_name() {
    let mesh = Mesh::start();
    let alice = Site::boot(0, &mesh).await;
    let bob = Site::boot(1, &mesh).await;
    assert_eq!(bob.drawers.own_profile().await.unwrap(), None);
    let (_drawer, issued) = invited(&alice).await;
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

    for site in [bob, alice] {
        site.shutdown().await;
    }
    mesh.shutdown().await;
}
