use std::sync::Arc;

use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::EntryState;
use big_hive::NewDoc;
use big_hive::Subject;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::Following;
use super::KeylineDrawers;
use crate::keyline_drawers::invites::NoopInviteNetwork;
use crate::keyline_drawers::test_hive;

#[tokio::test(flavor = "multi_thread")]
async fn listing_moves_keep_b_syncing_after_a_withdraws() {
    overlapping_drawers(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn full_refresh_keeps_b_syncing_after_a_withdraws() {
    overlapping_drawers(false).await;
}

async fn overlapping_drawers(incremental: bool) {
    let test = test_hive::node(1).await;
    let hive = test.hive;
    let drawers = Arc::new(
        KeylineDrawers::open(
            &hive,
            test.db.clone(),
            test_hive::index(&test.db).await,
            test.secrets,
            test_hive::NODE,
            Arc::new(NoopInviteNetwork),
        )
        .await
        .unwrap(),
    );
    let create = async || {
        let reference = drawers.create(DocKind::everything(), false).await.unwrap();
        drawers.get(reference).await.unwrap()
    };
    let a = create().await;
    let b = create().await;
    let (alice, bob) = (a.acting().device, b.acting().device);
    assert_ne!(alice, bob);

    // Each device can supply independently. Withdrawing A's supply will leave a
    // visible historical row in A, not a current listing or a reason to sync.
    let document = hive.create_doc(alice, NewDoc::default()).await.unwrap();
    hive.grant_doc_access(alice, document, bob.into(), Power::Edit)
        .await
        .unwrap();
    a.supply(document, alice).await.unwrap();
    let doc = crate::hive::doc_id(document);
    let subject = Subject::Document(document);
    let a_interests = hive.interests(alice);
    let mut b_interests = hive.interests(bob);
    let mut following = Following::new(Arc::clone(&drawers), Arc::clone(&hive));
    following.everything().await.unwrap();
    assert!(a_interests.borrow().contains(&subject));
    assert!(!b_interests.borrow().contains(&subject));

    let mut moves = drawers.listing().subscribe_moves();
    let mut refresh = async |following: &mut Following| {
        if incremental {
            drawers.listing().catch_up().await.unwrap();
            let moved = moves.try_recv().unwrap();
            assert!(moved.contains(&doc));
            following.moved(&moved).await.unwrap();
        } else {
            following.everything().await.unwrap();
        }
    };
    b.supply(document, bob).await.unwrap();
    refresh(&mut following).await;
    assert!(a_interests.borrow().contains(&subject));
    assert!(b_interests.borrow_and_update().contains(&subject));

    let shared = Identifier::from_bytes(a.role_node(RoleKind::Shared).unwrap().0).unwrap();
    hive.revoke_doc_access(alice, document, shared)
        .await
        .unwrap();
    refresh(&mut following).await;
    let state = async |drawer| {
        drawers
            .listing()
            .entry(drawer, &doc)
            .await
            .unwrap()
            .unwrap()
            .state
    };
    assert!(matches!(
        state(a.acting().drawer).await,
        EntryState::Lapsed { .. }
    ));
    assert_eq!(state(b.acting().drawer).await, EntryState::Listed);
    assert!(!a_interests.borrow().contains(&subject));
    assert!(b_interests.borrow().contains(&subject));
    assert!(
        !b_interests.has_changed().unwrap(),
        "B's lease must not cycle"
    );

    b.delist(document).await.unwrap();
    refresh(&mut following).await;
    assert_eq!(state(b.acting().drawer).await, EntryState::Delisted);
    assert!(!a_interests.borrow().contains(&subject));
    assert!(!b_interests.borrow().contains(&subject));
    drop((following, a, b, drawers));
    hive.shutdown().await;
}
