//! Interest over two hives (Area 1 of `docs/scratch/big-hive-facade-design.md`): an individual
//! wants a subject from its peers, including one the hive holds nothing of yet, and learns when
//! it is ready; dropping the interest stops the demand. Each test waits on a public condition
//! ([`until`], [`Interest::ready`]), never by driving a round.

use std::sync::Arc;
use std::time::Duration;

use keyline::power::Power;

use super::Site;
use super::link;
use crate::BigHive;
use crate::Interest;
use crate::OpenOptions;
use crate::Subject;
use crate::hub::Availability;
use crate::tests::hub_keyhive::Db;
use crate::tests::nodes::until;

/// Wait for `interest` to be ready, for as long as a loaded runner may take.
async fn ready(interest: &mut Interest<Db>) {
    tokio::time::timeout(Duration::from_secs(30), interest.ready())
        .await
        .expect("never became ready")
        .expect("the hive is not draining");
}

async fn demand(
    hive: &Arc<BigHive<Db>>,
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
    // a handle on it is absent: it answers the standing of the document, holds nothing of it
    // yet, and the interest option takes interest at once (the same subject, so the set is one)
    let mut absent = b
        .hive
        .get_doc(&doc, OpenOptions::interested(b.who[0]))
        .await
        .unwrap();
    assert_eq!(absent.availability().await, Availability::Missing);
    assert!(absent.interest().is_some(), "opened with interest");
    assert_eq!(demand(&b.hive, b.who[0]).await, 1);

    // the grant reaches B, which pulls the document its part now names
    a.grant(0, doc, b.id(0), Power::Read).await;
    ready(&mut interest).await;
    assert!(b.reads(doc, "k").await, "a ready document reads");
    // the absent handle is bound by the arrival and reads it
    absent.ready().await.expect("not draining");
    assert!(
        absent
            .read(|doc| {
                use automerge::ReadDoc as _;
                doc.get(automerge::ROOT, "k").unwrap().is_some()
            })
            .await
            .unwrap(),
        "the handle opened before the document arrived reads it"
    );
    drop(absent);

    // a handle opened with the interest option holds one of its own, which the demand set
    // lists once
    let mut held = b
        .hive
        .get_doc(&doc, OpenOptions::interested(b.who[0]))
        .await
        .unwrap();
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
    assert!(!b.reads(doc, "k").await);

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
        b.reads(doc, "k").await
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
    until("B reads the document", async || b.reads(doc, "k").await).await;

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
    let held = b
        .hive
        .get_doc(&doc, OpenOptions::interested(b.who[0]))
        .await
        .unwrap();
    assert_eq!(demand(&b.hive, by).await, 1);
    drop(held);
    assert_eq!(demand(&b.hive, by).await, 0);

    a.shutdown().await;
    b.shutdown().await;
}

/// The tree object a document's interest routes: its keyhive id.
fn object_of(
    doc: keyhive_core::principal::document::id::DocumentId,
) -> big_automata_rpc_core::ObjKey {
    big_automata_rpc_core::ObjKey::new(
        &keyhive_crypto::identifier::Identifier::from(doc).to_bytes(),
    )
}

/// A grants B a document that is in **no declared part** (no hive declares anything): only B's
/// interest in it brings it, as an object route to A. The route is B's to A while the interest
/// lasts and not before A stands over the document, the document arrives and is ready, what A
/// writes after follows through the route, and a document that is granted and wanted by nobody
/// does not arrive. Dropping the interest takes the route away once the grace has passed.
#[tokio::test]
async fn a_document_in_no_declared_part_arrives_by_its_interest_and_the_route_goes_with_it() {
    let mut config = crate::tests::nodes::Node::config();
    config.hub.hub.interest_grace = Duration::from_millis(5);
    let a = Site::open(&[1]).await;
    let b = Site::open_with(&[2], config).await;
    // (no hive declares anything)
    super::link_undeclared(&a, 0, &b, 0).await;

    // granted to B before anything is wanted, and never wanted
    let unwanted = a.create(0).await;
    a.write(0, unwanted, "k").await;
    a.grant(0, unwanted, b.id(0), Power::Read).await;

    let doc = a.create(0).await;
    a.write(0, doc, "k").await;
    let mut interest = b
        .hive
        .interest(b.who[0], Subject::Document(doc))
        .await
        .expect("not draining");
    assert_eq!(interest.availability().await, Availability::Missing);
    assert!(
        b.hive.object_routes(b.who[0], a.id(0)).is_empty(),
        "A has no standing over the document in B's Keyline: nothing is asked of it"
    );

    a.grant(0, doc, b.id(0), Power::Read).await;
    until("B asks A for the document's object", async || {
        b.hive.object_routes(b.who[0], a.id(0)) == [object_of(doc)]
    })
    .await;
    ready(&mut interest).await;
    assert!(b.reads(doc, "k").await, "a ready document reads");
    assert!(
        !b.hive.doc_ids().contains(&unwanted),
        "a document nobody wants and no part carries was not pulled"
    );

    // the route stays on the object: what A writes next reaches B with no part to carry it
    a.write(0, doc, "k2").await;
    until("B reads what A wrote after", async || {
        b.reads(doc, "k2").await
    })
    .await;

    drop(interest);
    until("the route goes with the interest", async || {
        b.hive.object_routes(b.who[0], a.id(0)).is_empty()
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
}

/// The route comes back when the connection does: B's interest outlives its connection to A, and
/// what A writes while it is down arrives, with no part to carry it, once B is connected again.
#[tokio::test]
async fn the_route_of_a_document_interest_survives_a_reconnect() {
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    let (_, theirs) = super::link_undeclared(&a, 0, &b, 0).await;
    let doc = a.create(0).await;
    a.write(0, doc, "k").await;
    a.grant(0, doc, b.id(0), Power::Read).await;
    let mut interest = b
        .hive
        .interest(b.who[0], Subject::Document(doc))
        .await
        .expect("not draining");
    ready(&mut interest).await;

    // B's own end is the one it closes; A's, hanging on a closed channel, ends with it
    b.nodes[0].close_connection(&theirs).await;
    a.write(0, doc, "k2").await;
    let (_, theirs) = super::link_undeclared(&a, 0, &b, 0).await;
    until("the route is asked of A again", async || {
        b.hive.object_routes(b.who[0], a.id(0)) == [object_of(doc)]
    })
    .await;
    until("what A wrote while B was away reaches it", async || {
        b.reads(doc, "k2").await
    })
    .await;
    a.write(0, doc, "k3").await;
    until("and what A writes after follows", async || {
        b.reads(doc, "k3").await
    })
    .await;

    drop((interest, theirs));
    a.shutdown().await;
    b.shutdown().await;
}

/// A handle opened before its document arrives is absent, and the arrival binds it: no interest is
/// needed for that (the part that carries the document pulls it), the default open asks nothing of
/// anyone, a read that does not wait answers `Absent` until then, and the read that waits is
/// answered by the document once it is here.
///
/// Why missed: `get_doc` answered `Missing` for a document the hive did not hold, so no handle
/// could exist before the document did, and every caller that wanted to wait for one had to take an
/// interest and poll it instead of holding the handle it would read through.
#[tokio::test]
async fn a_handle_opened_before_its_document_arrives_is_bound_by_the_arrival() {
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    link(&a, 0, &b, 0).await;
    let doc = a.create(0).await;
    a.write(0, doc, "k").await;

    let mut handle = b.hive.get_doc(&doc, OpenOptions::default()).await.unwrap();
    assert_eq!(handle.availability().await, Availability::Missing);
    assert!(handle.interest().is_none(), "the default open asks nothing");
    assert_eq!(demand(&b.hive, b.who[0]).await, 0);
    assert_eq!(
        handle.try_read(|_| ()).await,
        Err(crate::ReadError::Absent),
        "a read that does not wait does not wait"
    );

    let waiting = tokio::spawn({
        let hive = Arc::clone(&b.hive);
        async move {
            // a second handle, on the same absent document, whose read waits for it
            let waiter = hive.get_doc(&doc, OpenOptions::default()).await.unwrap();
            // arrival binds the handle, which is not the content being here: ready is
            waiter.ready().await.unwrap();
            waiter
                .read(|doc| {
                    use automerge::ReadDoc as _;
                    doc.get(automerge::ROOT, "k").unwrap().is_some()
                })
                .await
                .unwrap()
        }
    });
    a.grant(0, doc, b.id(0), Power::Read).await;
    handle.ready().await.expect("not draining");
    assert!(
        waiting.await.unwrap(),
        "the handle that waited reads the document"
    );
    assert!(
        handle
            .try_read(|doc| {
                use automerge::ReadDoc as _;
                doc.get(automerge::ROOT, "k").unwrap().is_some()
            })
            .await
            .unwrap(),
        "the handle is bound once the document is here"
    );

    drop(handle);
    a.shutdown().await;
    b.shutdown().await;
}

/// A plan that names a handle whose document the hive does not hold is refused with
/// `PlanError::Absent`, naming it, before anything is locked or stored: the entry of the held
/// document beside it is not committed, and the plan did not wait for the arrival. Once the
/// document has arrived, the same handle (never used since, so never bound) is found when the
/// plan is written, and the plan commits both.
///
/// Why missed: a plan could name only documents the hive held, because `get_doc` could answer
/// nothing else, so no test of a plan had a handle that could be absent or arrive unbound.
#[tokio::test]
async fn a_plan_naming_an_absent_handle_is_refused_and_commits_once_the_document_has_arrived() {
    use automerge::transaction::Transactable as _;

    use crate::DocEdit;
    use crate::Plan;
    use crate::coordinator::PlanError;

    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    link(&a, 0, &b, 0).await;
    let theirs = a.create(0).await;
    a.write(0, theirs, "k").await;
    let own = b.create(0).await;
    let own_handle = b.hive.get_doc(&own, OpenOptions::default()).await.unwrap();
    let absent = b
        .hive
        .get_doc(&theirs, OpenOptions::default())
        .await
        .unwrap();

    let plan_of = || {
        let mut plan = Plan::new(&b.hive);
        plan.edit(
            &own_handle,
            b.who[0],
            DocEdit::plain(|tx| tx.put(automerge::ROOT, "p", "own")),
        );
        plan.edit(
            &absent,
            b.who[0],
            DocEdit::plain(|tx| tx.put(automerge::ROOT, "p", "theirs")),
        );
        plan
    };
    assert_eq!(
        b.hive.write_docs(plan_of()).await.err(),
        Some(PlanError::Absent(theirs)),
        "a document not held is named, not waited for"
    );
    assert!(
        !b.reads(own, "p").await,
        "the entry of the held document was not committed"
    );

    // the document arrives through the part, with no use of the handle
    a.grant(0, theirs, b.id(0), Power::Edit).await;
    until("the document has arrived", async || {
        b.hive
            .availability(b.who[0], &Subject::Document(theirs))
            .await
            == Availability::Ready
    })
    .await;
    b.hive
        .write_docs(plan_of())
        .await
        .expect("the same handle is found when the plan is written");
    assert!(b.reads(own, "p").await);
    assert!(b.reads(theirs, "p").await);

    drop((own_handle, absent));
    a.shutdown().await;
    b.shutdown().await;
}

/// A grant over a document the hive neither holds nor asked for moves nothing the Hub follows:
/// there is no document to report an epoch and no interest to serve. Whoever walks the
/// certificate sequence is woken all the same. A node that hosts drawers learns that it may
/// serve one from exactly such a grant, and slept on it until something unrelated woke it.
#[tokio::test]
async fn a_grant_over_an_unknown_document_wakes_the_readers_of_the_certificates() {
    let (a, b) = (Site::open(&[3]).await, Site::open(&[4]).await);
    super::link_undeclared(&a, 0, &b, 0).await;
    let doc = a.create(0).await;
    a.nodes[0]
        .sync_keyhive_with_peer(b.id(0))
        .await
        .expect("a round before the grant, so the connection has nothing left to settle");
    b.settled().await;

    let mut moves = b.hive.moves();
    moves.borrow_and_update();
    a.grant(0, doc, b.id(0), Power::Relay).await;
    while b.hive.agent_access_on(b.id(0), doc.into()).await.is_none() {
        tokio::time::timeout(Duration::from_secs(30), moves.changed())
            .await
            .expect("the grant arrived and woke nobody")
            .expect("the hive outlives its watchers");
    }
    b.shutdown().await;
    a.shutdown().await;
}

/// Taking interest in a document the hive already holds in its directory (after the grant and
/// peer connection were already settled, so no new epoch move or connection setup fires) installs
/// its object route at once, pulls subsequent remote edits with no declared part, and drops the
/// route if our own standing on the document is later revoked.
///
/// Why missed: `BigHive::interest` leases `hub::Subject::Doc` once the directory knows the
/// document and sends `net::Event::Subjects`, whose `Peers::standing_subjects` skipped
/// `Subject::Doc` on the assumption `Peers::standing` had already told the Hub — but the Hub
/// ignores `Peering::Standing` before a lease exists, and `Peers::standing` also filtered out
/// documents we no longer stand over instead of clearing their eligible set.
#[tokio::test]
async fn interest_taken_after_a_document_is_already_held_installs_and_revokes_its_object_route() {
    let mut config = crate::tests::nodes::Node::config();
    config.hub.hub.interest_grace = Duration::from_millis(5);
    let a = Site::open(&[1]).await;
    let b = Site::open_with(&[2], config).await;
    super::link_undeclared(&a, 0, &b, 0).await;

    let doc = a.create(0).await;
    a.write(0, doc, "k").await;
    a.grant(0, doc, b.id(0), Power::Read).await;
    until("B learns its grant on the document", async || {
        b.hive.agent_access_on(b.id(0), doc.into()).await == Some(Power::Read)
    })
    .await;
    b.nodes[0]
        .sync_doc_with_peer(doc, a.id(0))
        .await
        .expect("one-off pull registers and stores the document without an interest lease");
    until("B reads the initial write", async || {
        b.reads(doc, "k").await
    })
    .await;
    b.settled().await;
    assert!(
        b.hive.doc_ids().contains(&doc),
        "the document is already registered in B's directory before interest is taken"
    );
    assert!(
        b.hive.object_routes(b.who[0], a.id(0)).is_empty(),
        "no object route exists before interest is taken"
    );

    let interest = b
        .hive
        .interest(b.who[0], Subject::Document(doc))
        .await
        .expect("not draining");
    until(
        "B asks A for the already-held document's object",
        async || b.hive.object_routes(b.who[0], a.id(0)) == [object_of(doc)],
    )
    .await;

    a.write(0, doc, "k2").await;
    until("B reads what A wrote after late interest", async || {
        b.reads(doc, "k2").await
    })
    .await;

    a.hive
        .revoke_doc_access(a.who[0], doc, b.id(0))
        .await
        .expect("A revokes B");
    until(
        "losing our own standing clears the object route even while A still stands over the doc",
        async || b.hive.object_routes(b.who[0], a.id(0)).is_empty(),
    )
    .await;

    drop(interest);
    a.shutdown().await;
    b.shutdown().await;
}
