//! Interest over two hives (Area 1 of `docs/scratch/big-hive-facade-design.md`): an individual
//! wants a subject from its peers, including one the hive holds nothing of yet, and learns when
//! it is ready; dropping the interest stops the demand. Each test waits on a public condition
//! ([`until`], [`Interest::ready`]), never by driving a round.

use std::sync::Arc;
use std::time::Duration;

use keyline::power::Power;
use sqlite_rs::Database;

use super::Site;
use super::link;
use crate::BigHive;
use crate::DocLookup;
use crate::Interest;
use crate::OpenOptions;
use crate::Subject;
use crate::e2e::nodes::until;
use crate::hub::Availability;

/// Wait for `interest` to be ready, for as long as a loaded runner may take.
async fn ready(interest: &mut Interest<Database>) {
    tokio::time::timeout(Duration::from_secs(30), interest.ready())
        .await
        .expect("never became ready")
        .expect("the hive is not draining");
}

async fn demand(
    hive: &Arc<BigHive<Database>>,
    by: keyhive_core::principal::individual::id::IndividualId,
) -> usize {
    hive.interests(by).borrow().len()
}

/// B wants a document it has never heard of, and which A founds and grants it later: B's interest
/// reads `Missing` and is in its demand set from the moment it is taken, and becomes `Ready` once
/// the document arrives, is readable and is applied. A handle opened with the interest
/// option holds the same interest.
#[tokio::test]
async fn interest_in_a_document_not_yet_held_arrives_and_becomes_ready() {
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    link(&a, 0, &b, 0).await;
    let doc = a.create(0).await;
    a.write(0, doc, "k").await;

    let mut interest = b
        .hive
        .interest(b.who[0], Subject::Document(doc))
        .await
        .expect("the hive is not draining");
    assert_eq!(interest.availability().await, Availability::Missing);
    assert!(
        b.hive
            .interests(b.who[0])
            .borrow()
            .contains(&Subject::Document(doc)),
        "the absent document is in the demand set at once"
    );
    assert!(
        matches!(
            b.hive
                .get_doc(b.who[0], &doc, OpenOptions::interested())
                .await
                .unwrap(),
            DocLookup::Missing
        ),
        "a document nobody holds is missing, and opening it takes no interest"
    );
    assert_eq!(demand(&b.hive, b.who[0]).await, 1);

    // the grant reaches B, which pulls the document its part now names
    a.grant(0, doc, b.id(0), Power::Read).await;
    ready(&mut interest).await;
    assert!(b.reads(0, doc, "k").await, "a ready document reads");

    // a handle opened with the interest option holds one of its own, which the demand set
    // lists once
    let DocLookup::Ready(mut held) = b
        .hive
        .get_doc(b.who[0], &doc, OpenOptions::interested())
        .await
        .unwrap()
    else {
        panic!("the hive holds the document now");
    };
    held.interest()
        .expect("opened with interest")
        .ready()
        .await
        .expect("not draining");
    assert_eq!(demand(&b.hive, b.who[0]).await, 1);

    drop(held);
    drop(interest);
    a.shutdown().await;
    b.shutdown().await;
}

/// B wants a group before it stands in it. The interest reads `Missing` until A adds B, and is
/// `Ready` once B's own part, which carries what the group governs, has caught up with A's: the
/// document A founded under the group is B's by then.
#[tokio::test]
async fn interest_in_a_group_waits_for_standing_and_pulls_its_documents() {
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    link(&a, 0, &b, 0).await;
    let group = a
        .hive
        .create_group_with_parents(a.who[0], Vec::new())
        .await
        .expect("founds a group");
    let doc = a
        .hive
        .create_doc(
            a.who[0],
            crate::NewDoc {
                parents: vec![group.into()],
                ..Default::default()
            },
        )
        .await
        .expect("founds a document under the group");
    a.write(0, doc, "k").await;

    let mut interest = b
        .hive
        .interest(b.who[0], Subject::Group(group))
        .await
        .expect("the hive is not draining");
    assert_eq!(
        b.hive.availability(b.who[0], &Subject::Group(group)).await,
        Availability::Missing,
        "B does not stand in the group"
    );
    assert!(!b.reads(0, doc, "k").await);

    a.hive
        .add_member_to_group(a.who[0], b.id(0), group, Power::Read)
        .await
        .expect("adds B");
    // The first `Ready` is the proof: it may not come from a sync fact older than B's standing
    // (B's own part was at A's head long before the grant), so the document the group governs
    // is stored at B when it comes, with no further wait.
    ready(&mut interest).await;
    assert!(
        b.hive.doc_ids().contains(&doc),
        "the group was ready and its document is not here"
    );
    let stored = b
        .hive
        .doc_head_state(&doc)
        .await
        .expect("the hive holds the document");
    assert!(stored.tree_rev > 0, "its tree is stored: {stored:?}");
    // (applying what is stored is the Document's own catch-up, which readiness of a group does
    // not wait for)
    until("B reads what the group governs", async || {
        b.reads(0, doc, "k").await
    })
    .await;

    drop(interest);
    a.shutdown().await;
    b.shutdown().await;
}

/// Dropping an interest ends it: the demand set empties. An interest taken twice is one entry
/// that stays until both go, and a handle opened with the interest option holds one that goes
/// with it.
#[tokio::test]
async fn dropping_interest_stops_the_demand() {
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    link(&a, 0, &b, 0).await;
    let doc = a.create(0).await;
    a.write(0, doc, "k").await;
    a.grant(0, doc, b.id(0), Power::Read).await;
    until("B reads the document", async || b.reads(0, doc, "k").await).await;

    let by = b.who[0];
    let mut demand_changes = b.hive.interests(by);
    demand_changes.borrow_and_update();
    let first = b
        .hive
        .interest(by, Subject::Document(doc))
        .await
        .expect("not draining");
    let second = b
        .hive
        .interest(by, Subject::Document(doc))
        .await
        .expect("not draining");
    demand_changes.changed().await.expect("the set is watched");
    assert_eq!(
        demand(&b.hive, by).await,
        1,
        "one subject, however many wants"
    );

    drop(first);
    assert_eq!(demand(&b.hive, by).await, 1, "one want remains");
    drop(second);
    assert_eq!(demand(&b.hive, by).await, 0, "no want remains");
    demand_changes.changed().await.expect("the set is watched");
    assert!(demand_changes.borrow().is_empty());

    // a handle that holds the document through the interest option lets it go with the handle
    let DocLookup::Ready(held) = b
        .hive
        .get_doc(by, &doc, OpenOptions::interested())
        .await
        .unwrap()
    else {
        panic!("the hive holds the document");
    };
    assert_eq!(demand(&b.hive, by).await, 1);
    drop(held);
    assert_eq!(demand(&b.hive, by).await, 0);

    a.shutdown().await;
    b.shutdown().await;
}
