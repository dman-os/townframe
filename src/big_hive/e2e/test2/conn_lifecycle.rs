//! test2's `conn_lifecycle.rs`, as behaviours (see the coverage ledger for the mapping): a pair of
//! nodes that connect, part and connect again keeps learning each cycle, and a call that names a
//! peer that is not connected says so at once. The replace-on-reconnect behaviour (CN1) is in
//! `e2e/rounds/sync_api.rs`.

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::Wire;
use super::heads;
use super::write;
use crate::SyncDocError;
use crate::SyncKeyhiveError;

/// A handle held on a document across the connection's loss and a new connection is the same live
/// handle afterwards: it sees what the owner wrote while the two were apart, with no new
/// `get_doc` (old `tier9_reconnect_preserves_live_handles`).
#[tokio::test]
async fn a_handle_held_across_a_reconnect_sees_what_arrives_after_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = super::shared(&a, &b, Power::Read, "before").await;
    let held = b.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();

    wire.cut().await;
    write(&a, doc, "while-apart", "written").await;
    wire.heal().await;
    super::super::nodes::until(
        "the handle held across the reconnect reads it",
        async || {
            held.with_document_read(|doc| {
                use automerge::ReadDoc as _;
                doc.get(automerge::ROOT, "while-apart").unwrap().is_some()
            })
            .await
            .unwrap()
        },
    )
    .await;
    drop(held);
    a.shutdown().await;
    b.shutdown().await;
}

/// Four cycles of connect, converge, part: each cycle a new document is founded, granted and read
/// across the new connection, the two end at the same heads, and while apart a call that names the
/// peer fails at once, for both kinds of sync, with the cycle's document (old
/// `tier5_conn_reconnect_churn_converges_each_cycle` and `tier5_conn_sync_on_closed_conn_fails_fast`).
#[tokio::test]
async fn every_cycle_of_connect_converge_and_part_converges() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    for cycle in 0..4_u8 {
        let title: &'static str = ["churn-0", "churn-1", "churn-2", "churn-3"][usize::from(cycle)];
        let doc = a.create_doc().await.unwrap();
        write(&a, doc, "title", title).await;
        a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
            .await
            .unwrap();
        assert_eq!(
            read(&b, &doc, "title").await.as_deref(),
            Some(title),
            "cycle {cycle} must converge"
        );
        super::until_converged(&[&a, &b], doc).await;
        assert_eq!(heads(&a, doc).await, heads(&b, doc).await);

        wire.cut().await;
        assert!(matches!(
            b.node().sync_doc_with_peer(doc, a.local_peer_id()).await,
            Err(SyncDocError::Disconnected)
        ));
        assert_eq!(
            b.node()
                .sync_keyhive_with_peer(a.local_peer_id())
                .await
                .expect_err("b is not connected to a"),
            SyncKeyhiveError::NotConnected
        );
        if cycle < 3 {
            wire.heal().await;
        }
    }
    a.shutdown().await;
    b.shutdown().await;
}
