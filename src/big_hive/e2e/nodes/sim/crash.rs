//! Crash points of a hive's storage, on the simulated world: a node's process dies at a chosen
//! commit ([`FaultyDb`](sqlite_rs::FaultyDb): the commit lands or does not, and nothing of the
//! node ever completes again), the hive is dropped without a shutdown, and a new one opens on the
//! same file ([`Node::kill`]). The laws asserted after it reopens are the system's own: what was
//! acknowledged is still there, what a peer was owed is learned once the nodes are linked
//! again, and the documents settle (a published frontier reflects the whole tree).
//!
//! A crash point is named by the tables the commit writes (the node's commits are the plans of
//! its drivers, so "the commit that lands a tree" is the one that writes `sedimentree_trees`),
//! not by a count of commits, which moves whenever a driver adds a transaction.

use automerge::ROOT;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use sqlite_rs::Arm;
use sqlite_rs::Fault;

use super::super::super::content::read;
use super::*;

/// `a` founds a document with one write in it and grants `b` read, all before the nodes are
/// linked: what `b` is owed when they are.
async fn a_founds_writes_and_grants(pair: &Pair) -> DocumentId {
    let (a, b) = (&pair.a, &pair.b);
    let doc = a.create_doc().await.expect("a founds a document");
    {
        let handle = a
            .get_doc(&doc)
            .await
            .unwrap()
            .into_ready(doc)
            .expect("a holds it");
        handle
            .with_document(|tx| {
                tx.put(ROOT, "k", "v")?;
                Ok(())
            })
            .await
            .expect("a writes");
    }
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    doc
}

/// What the world owes once both nodes run and are linked: `b` holds every keyhive event `a`
/// would send it, reads what `a` wrote, and its document has caught up with everything stored
/// (the published frontier reflects the tree).
async fn the_nodes_converge(sim: &Sim, pair: &Pair, doc: DocumentId) {
    let (a, b) = (&pair.a, &pair.b);
    pair.connect_over(sim).await;
    let owed = a.keyhive_events_for(b.local_peer_id()).await;
    until("b holds every event a would send it", async || {
        owed.is_subset(&b.keyhive_events_for(b.local_peer_id()).await)
    })
    .await;
    assert_eq!(read(b, &doc, "k").await.as_deref(), Some("v"));
    until("b's frontier reflects its tree", async || {
        b.doc_head_state(&doc)
            .await
            .is_some_and(|state| state.tree_rev > 0 && state.frontier_rev == state.tree_rev)
    })
    .await;
}

/// The node `victim` dies at the commit `arm` selects while `pair` is linked, and opens again
/// on its file. Returns once the new hive is open and not yet linked to its peer.
async fn dies_while_linked(sim: &Sim, pair: &mut Pair, victim_is_b: bool, arm: Arm) {
    let victim = if victim_is_b { &pair.b } else { &pair.a };
    victim.embedder().faults().arm(arm);
    let link = pair.connect_over(sim).await;
    let faults = victim.embedder().faults().clone();
    until("the process dies", async || faults.crashed()).await;
    // the connection went with the process, at the instant it died
    assert!(link.is_dead(), "the dead process's link dropped with it");
    let victim = if victim_is_b {
        &mut pair.b
    } else {
        &mut pair.a
    };
    victim.kill().await;
}

/// `b` dies at the commit that writes `table` and opens again, then the nodes are linked: the
/// scenario of crash points on the learning side.
async fn b_dies_at_then_converges(world: World, table: &'static str, fault: Fault) {
    let sim = Sim::with(world, Hostility::Calm);
    let mut pair = Pair::open_sim(&sim).await;
    let doc = a_founds_writes_and_grants(&pair).await;
    dies_while_linked(&sim, &mut pair, true, Arm::writing(table, fault)).await;
    the_nodes_converge(&sim, &pair, doc).await;
    pair.close().await;
}

/// (a) The keyhive events `a` sent are committed in `b` (certificates and the access feed, in one
/// transaction) and `b` dies before the notice pump tells its Hub. Nothing was acknowledged to
/// anyone, and the committed events are not lost.
#[test]
fn a_hive_that_dies_after_committing_keyhive_events_still_learns_what_they_open() {
    sim_rs::run(7, async |world| {
        let sim = Sim::with(world, Hostility::Calm);
        let mut pair = Pair::open_sim(&sim).await;
        let doc = a_founds_writes_and_grants(&pair).await;
        let owed = pair.a.keyhive_events_for(pair.b.local_peer_id()).await;
        dies_while_linked(
            &sim,
            &mut pair,
            true,
            Arm::writing("keyline_certificates", Fault::CrashAfterCommit),
        )
        .await;
        assert!(
            owed.is_subset(&pair.b.keyhive_events_for(pair.b.local_peer_id()).await),
            "the commit reached the file: the reopened hive holds the events"
        );
        the_nodes_converge(&sim, &pair, doc).await;
        pair.close().await;
    });
}

/// The same crash a step earlier: the events never reached the file, and `a` sends them again.
#[test]
fn a_hive_that_dies_before_committing_keyhive_events_is_sent_them_again() {
    sim_rs::run(7, async |world| {
        b_dies_at_then_converges(world, "keyline_certificates", Fault::CrashBeforeCommit).await;
    });
}

/// (b) The commit that lands a pulled tree reached the file and the process died before the
/// frontier was published: the reopened hive's Hub resumes the change feed after its saved
/// cursor and publishes the frontier of the tree it holds, with no peer to ask.
#[test]
fn a_tree_that_landed_before_a_crash_has_its_frontier_published_after_the_restart() {
    sim_rs::run(7, async |world| {
        let sim = Sim::with(world, Hostility::Calm);
        let mut pair = Pair::open_sim(&sim).await;
        let doc = a_founds_writes_and_grants(&pair).await;
        dies_while_linked(
            &sim,
            &mut pair,
            true,
            Arm::writing("sedimentree_trees", Fault::CrashAfterCommit),
        )
        .await;
        let b = &pair.b;
        let landed = b.doc_head_state(&doc).await.expect("b holds the document");
        assert!(landed.tree_rev > 0, "the tree is in the file");
        until("the frontier of the stored tree is published", async || {
            b.doc_head_state(&doc)
                .await
                .is_some_and(|state| state.frontier_rev == state.tree_rev)
        })
        .await;
        the_nodes_converge(&sim, &pair, doc).await;
        pair.close().await;
    });
}

/// (b) The commit that lands the tree never reached the file.
#[test]
fn a_tree_that_did_not_land_before_a_crash_is_pulled_again() {
    sim_rs::run(7, async |world| {
        b_dies_at_then_converges(world, "sedimentree_trees", Fault::CrashBeforeCommit).await;
    });
}

/// (c) `b` knows of the document (its row is committed from the part pull) and dies before a
/// byte of it arrived: the part is pulled again and the bytes follow.
#[test]
fn a_hive_that_dies_between_learning_a_document_and_its_bytes_pulls_them_after_the_restart() {
    sim_rs::run(7, async |world| {
        b_dies_at_then_converges(world, "hive_document", Fault::CrashAfterCommit).await;
    });
}

/// (c) The pulled part's cursor is committed and the process dies right after it.
#[test]
fn a_hive_that_dies_after_a_part_cursor_commit_loses_no_bytes() {
    sim_rs::run(7, async |world| {
        b_dies_at_then_converges(world, "big_automata_peer_cursors", Fault::CrashAfterCommit).await;
    });
}

/// (c) The cursor commit never reached the file.
#[test]
fn a_hive_that_dies_before_a_part_cursor_commit_loses_no_bytes() {
    sim_rs::run(7, async |world| {
        b_dies_at_then_converges(world, "big_automata_peer_cursors", Fault::CrashBeforeCommit)
            .await;
    });
}

/// (d) `a` grants `b` while linked and dies at the grant's commit. `after` says whether the
/// commit reached the file. The caller never heard an answer in either case, so nothing was
/// acknowledged: the grant is in the file iff the commit reached it, `a` never half-holds it,
/// and what `a` holds, `b` is sent once they are linked again.
async fn a_dies_at_a_grant(world: World, fault: Fault) {
    let sim = Sim::with(world, Hostility::Calm);
    let mut pair = Pair::open_sim(&sim).await;
    let doc = pair.a.create_doc().await.expect("a founds a document");
    {
        let handle = pair
            .a
            .get_doc(&doc)
            .await
            .unwrap()
            .into_ready(doc)
            .expect("a holds it");
        handle
            .with_document(|tx| {
                tx.put(ROOT, "k", "v")?;
                Ok(())
            })
            .await
            .expect("a writes");
    }
    let b_id = pair.b.local_peer_id();
    let before = pair.a.keyhive_events_for(b_id).await;
    pair.a
        .embedder()
        .faults()
        .arm(Arm::writing("keyline_certificates", fault));
    let link = pair.connect_over(&sim).await;
    let (hive, me) = (std::sync::Arc::clone(&pair.a), pair.a.me);
    let grant =
        tokio::spawn(async move { hive.grant_doc_access(me, doc, b_id, Power::Read).await });
    let faults = pair.a.embedder().faults().clone();
    until("a's process dies", async || faults.crashed()).await;
    // the caller dies with the process, unanswered
    grant.abort();
    assert!(grant.await.expect_err("never answered").is_cancelled());
    assert!(link.is_dead(), "the dead process's link dropped with it");
    pair.a.kill().await;

    let held = pair.a.keyhive_events_for(b_id).await;
    match fault {
        Fault::CrashAfterCommit => assert!(
            before.is_subset(&held) && held.len() > before.len(),
            "the grant reached the file"
        ),
        Fault::CrashBeforeCommit => assert_eq!(held, before, "the grant never reached the file"),
        _ => unreachable!(),
    }
    if fault == Fault::CrashBeforeCommit {
        // unacknowledged and lost: the caller asks again
        pair.a
            .grant_doc_access(doc, b_id, Power::Read)
            .await
            .expect("a grants b again");
    }
    the_nodes_converge(&sim, &pair, doc).await;
    pair.close().await;
}

#[test]
fn a_grant_committed_before_its_hive_died_is_propagated_after_the_restart() {
    sim_rs::run(7, |world| a_dies_at_a_grant(world, Fault::CrashAfterCommit));
}

#[test]
fn a_grant_not_committed_before_its_hive_died_is_absent_and_can_be_made_again() {
    sim_rs::run(7, |world| {
        a_dies_at_a_grant(world, Fault::CrashBeforeCommit)
    });
}

/// A crash is part of the run, not noise in it: two runs of a seed that kill a node at the same
/// commit record one trace.
#[test]
fn a_run_with_a_crash_replays() {
    sim_rs::assert_replays(7, |world| a_dies_at_a_grant(world, Fault::CrashAfterCommit));
    sim_rs::assert_replays(7, |world| {
        b_dies_at_then_converges(world, "sedimentree_trees", Fault::CrashAfterCommit)
    });
}
