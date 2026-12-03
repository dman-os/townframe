//! test2's `cgka.rs`, as behaviours (see the coverage ledger for the mapping): the keys of a
//! document follow the membership of the groups that govern it. A member added to a group
//! (however deep, by however many paths) reads the document's whole history, a document founded
//! under authority groups is writable at once and across restarts, and two members that rotate
//! the key at the same time end with one key and no storm of updates.
//!
//! The old tests counted CGKA operations and blobs of the keyhive they could reach into; the hive
//! shows a keyhive only through what a peer would be sent
//! ([`BigHive::keyhive_events_for`](crate::BigHive::keyhive_events_for)), so what each test
//! asks of the keys is that they open the content: a member that cannot derive the key cannot
//! read.
//!
//! Real keyhive throughout. Where the keys are not enough, GAP4 (known problems P4, lane 84):
//! content written concurrently with a member's invitation is not covered by the invitation's
//! wrapping, and the member opens it only through a descendant that names it, or through the
//! checkpoint an editor who holds both writes when it sees the head.

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::Wire;
use super::heads;
use super::peek;
use super::try_write;
use super::until_converged;
use super::until_power;
use super::write;
use crate::SyncDocReceipt;

/// A writer that is offline writes under the key it holds while an admin adds a reader, and the
/// two meet again. The admin, which was in the writer's epoch, opens the write (a pull whose
/// receipt says the Document applied it); the writer keeps its own write; and once any descendant
/// of the write exists the reader reads it through the descendant (old
/// `tier6_concurrent_member_add_and_offline_old_epoch_write_converges`).
///
/// GAP4 (lane 84, known problems P4): with no descendant, the reader could not open the write
/// until the admin, who holds both the write and the reader's epoch, writes a checkpoint of it
/// (the old runtime wrote one on the admin's grant: "healing admin did not materialize the
/// offline write", "new reader did not materialize the healed offline write"). The reader's pull
/// of the tree with the checkpoint in it is `Applied`.
#[tokio::test]
async fn an_offline_writers_old_epoch_write_reaches_the_admin_and_the_reader_through_a_descendant()
{
    let (writer, admin, reader) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    let mut writer_admin = Wire::open(&writer, &admin).await;
    let mut admin_reader = Wire::open(&admin, &reader).await;
    introduce(&writer, &reader).await;
    let doc = writer.create_doc().await.unwrap();
    write(&writer, doc, "phase", "base").await;
    writer
        .grant_doc_access(doc, admin.local_peer_id(), Power::Admin)
        .await
        .unwrap();
    assert_eq!(read(&admin, &doc, "phase").await.as_deref(), Some("base"));

    // the writer is isolated; the admin adds the reader, which reads the base
    writer_admin.cut().await;
    admin
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&reader, &doc, "phase").await.as_deref(), Some("base"));

    // the writer writes under the epoch it holds, which is concurrent with the reader's addition
    write(&writer, doc, "offline", "old-epoch-write").await;
    writer_admin.heal().await;
    admin
        .node()
        .sync_keyhive_with_peer(writer.local_peer_id())
        .await
        .expect("the admin reconciles keyhive with the writer");
    assert_eq!(
        admin
            .node()
            .sync_doc_with_peer(doc, writer.local_peer_id())
            .await
            .expect("the admin pulls from the writer"),
        SyncDocReceipt::Applied
    );
    assert_eq!(
        peek(&admin, doc, "offline").await.as_deref(),
        Some("old-epoch-write"),
        "the healing admin materializes the offline write"
    );
    assert_eq!(
        peek(&writer, doc, "offline").await.as_deref(),
        Some("old-epoch-write"),
        "the offline writer keeps its own write"
    );

    // The admin holds the write and an epoch the reader's add is concurrent with, so its driver
    // writes a checkpoint of the write (a loose commit beside the base and the offline write):
    // the old runtime wrote one on the grant, here it is on the bytes that arrived.
    until("the admin wrote the checkpoint", async || {
        admin
            .doc_head_state(&doc)
            .await
            .is_some_and(|state| state.loose_commits + state.fragments >= 3)
    })
    .await;

    // the reader asks the admin for the tree, with the write and its checkpoint
    reader
        .node()
        .sync_keyhive_with_peer(admin.local_peer_id())
        .await
        .expect("the reader reconciles keyhive with the admin");
    let receipt = reader
        .node()
        .sync_doc_with_peer(doc, admin.local_peer_id())
        .await
        .expect("the reader pulls from the admin");
    assert_eq!(receipt, SyncDocReceipt::Applied, "through the checkpoint");
    assert_eq!(
        peek(&reader, doc, "offline").await.as_deref(),
        Some("old-epoch-write"),
        "the new reader materializes the healed offline write"
    );

    // and a descendant of the write opens it for the reader as well
    write(&admin, doc, "after-heal", "descendant").await;
    assert_eq!(
        read(&reader, &doc, "after-heal").await.as_deref(),
        Some("descendant")
    );
    until_converged(&[&writer, &admin, &reader], doc).await;
    admin_reader.cut().await;
    writer.shutdown().await;
    admin.shutdown().await;
    reader.shutdown().await;
}

/// A document founded under any number of parent groups is writable at once, and the write after
/// the founding (which rotates the key the founding made) commits too (old
/// `tier6_parented_document_handle_is_immediately_writable`).
#[tokio::test]
async fn a_document_founded_under_parent_groups_is_writable_at_once() {
    let owner = Node::open(1).await;
    for parent_count in 0..=2 {
        let mut parents = Vec::new();
        for _ in 0..parent_count {
            parents.push(
                owner
                    .create_group_with_parents(vec![])
                    .await
                    .unwrap()
                    .into(),
            );
        }
        let doc = owner.create_doc_with_parents(parents).await.unwrap();
        write(&owner, doc, "phase", "initial").await;
        write(&owner, doc, "phase", "second").await;
        assert_eq!(peek(&owner, doc, "phase").await.as_deref(), Some("second"));
    }
    owner.shutdown().await;
}

/// The authority groups of a node (the repo's agents, which hold admin over the content and drawer
/// groups) and a clone admitted to them: after the owner restarts, it founds documents under the
/// content and drawer groups, writes them twice, and the clone, which is an admin of the
/// authority, reads them (old `tier6_reopen_after_authority_grant_keeps_new_documents_writable`:
/// the private key material behind the groups survives the reopen, not only the public graph).
#[tokio::test]
async fn documents_founded_under_authority_groups_after_a_restart_are_writable_and_read_by_the_clone()
 {
    let (mut owner, clone) = (Node::open(1).await, Node::open(2).await);
    link(&owner, &clone).await;
    let repo_agents = owner.create_group_with_parents(vec![]).await.unwrap();
    let content = owner.create_group_with_parents(vec![]).await.unwrap();
    let drawer = owner.create_group_with_parents(vec![]).await.unwrap();
    owner
        .add_member_to_group(owner.local_peer_id(), repo_agents, Power::Admin)
        .await
        .unwrap();
    owner
        .add_member_to_group(repo_agents.into(), content, Power::Admin)
        .await
        .unwrap();
    owner
        .add_member_to_group(repo_agents.into(), drawer, Power::Admin)
        .await
        .unwrap();
    owner
        .add_member_to_group(clone.local_peer_id(), repo_agents, Power::Admin)
        .await
        .unwrap();
    until_power(&clone, clone.local_peer_id(), content, Some(Power::Admin)).await;

    owner.restart().await;
    let doc = owner
        .create_doc_with_parents(vec![content.into(), drawer.into()])
        .await
        .expect("the restarted node founds a document under its authority groups");
    write(&owner, doc, "phase", "initial").await;
    write(&owner, doc, "phase", "second").await;
    assert_eq!(peek(&owner, doc, "phase").await.as_deref(), Some("second"));

    link(&owner, &clone).await;
    until_power(&clone, clone.local_peer_id(), doc, Some(Power::Admin)).await;
    assert_eq!(read(&clone, &doc, "phase").await.as_deref(), Some("second"));
    owner.shutdown().await;
    clone.shutdown().await;
}

/// A document governed by an authority group keeps working when a clone is admitted to that group
/// and both nodes restart: the clone opens it and writes (which rotates its key), both restart,
/// and the owner, which must still hold the private key of the epoch the clone's update made, reads
/// the clone's write and writes after it, which the clone reads (old
/// `tier6_existing_governed_document_survives_grant_and_restart`; the old test forced the
/// clone's key update through keyhive's internals, where here a write makes it).
#[tokio::test]
async fn a_governed_document_survives_a_grant_to_its_authority_and_both_nodes_restarting() {
    let (mut owner, mut clone) = (Node::open(1).await, Node::open(2).await);
    link(&owner, &clone).await;
    let repo_agents = owner.create_group_with_parents(vec![]).await.unwrap();
    let core_docs = owner.create_group_with_parents(vec![]).await.unwrap();
    owner
        .add_member_to_group(owner.local_peer_id(), repo_agents, Power::Admin)
        .await
        .unwrap();
    owner
        .add_member_to_group(repo_agents.into(), core_docs, Power::Admin)
        .await
        .unwrap();
    let doc = owner
        .create_doc_with_parents(vec![core_docs.into()])
        .await
        .unwrap();
    write(&owner, doc, "phase", "before-grant").await;

    owner
        .add_member_to_group(clone.local_peer_id(), repo_agents, Power::Admin)
        .await
        .unwrap();
    assert_eq!(
        read(&clone, &doc, "phase").await.as_deref(),
        Some("before-grant")
    );
    write(&clone, doc, "clone_phase", "opened").await;
    assert_eq!(
        read(&owner, &doc, "clone_phase").await.as_deref(),
        Some("opened")
    );
    until_converged(&[&owner, &clone], doc).await;

    owner.restart().await;
    clone.restart().await;
    assert_eq!(
        peek(&owner, doc, "clone_phase").await.as_deref(),
        Some("opened"),
        "the owner opens the clone's epoch after a restart"
    );
    link(&owner, &clone).await;
    write(&owner, doc, "phase", "after-restart").await;
    until("the clone reads the owner's write", async || {
        peek(&clone, doc, "phase").await.as_deref() == Some("after-restart")
    })
    .await;
    write(&clone, doc, "clone_phase", "after-restart").await;
    until("the owner reads the clone's write", async || {
        peek(&owner, doc, "clone_phase").await.as_deref() == Some("after-restart")
    })
    .await;
    owner.shutdown().await;
    clone.shutdown().await;
}

/// Two admins rotate the document's key (each write is a key update) while apart, six times over:
/// every meeting ends with both able to write and read each other's next write, which a tree whose
/// root held two conflicting keys could not, and **the events a peer is sent stop growing** once
/// they meet: three more keyhive rounds in each direction add none, which the update loop the old
/// runtime once had (each node minting its own resolving update, re-conflicting the other's)
/// would (old `tier6_concurrent_pcs_updates_resolve_without_a_mint_loop`).
#[tokio::test]
async fn concurrent_key_updates_by_two_admins_resolve_and_stop_growing() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "phase", "base").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Admin)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "phase").await.as_deref(), Some("base"));
    until_converged(&[&a, &b], doc).await;

    let mut growth = Vec::new();
    for cycle in 0..6_usize {
        wire.cut().await;
        // neither has seen the other's update
        write(&a, doc, "from_a", ["0", "1", "2", "3", "4", "5"][cycle]).await;
        write(&b, doc, "from_b", ["0", "1", "2", "3", "4", "5"][cycle]).await;
        // (what a holds before it hears of b's update: its own)
        let before = a.keyhive_events_for(b.local_peer_id()).await.len();
        wire.heal().await;
        for (node, peer) in [(&a, &b), (&b, &a)] {
            node.node()
                .sync_keyhive_with_peer(peer.local_peer_id())
                .await
                .expect("a keyhive round");
        }
        until_converged(&[&a, &b], doc).await;
        // they converged on one key: each reads the other's write, and both write again
        let expected = ["0", "1", "2", "3", "4", "5"][cycle];
        until("both read both writes of the cycle", async || {
            peek(&a, doc, "from_b").await.as_deref() == Some(expected)
                && peek(&b, doc, "from_a").await.as_deref() == Some(expected)
        })
        .await;

        // rounds that bring nothing add nothing
        let settled = (
            a.keyhive_events_for(b.local_peer_id()).await,
            b.keyhive_events_for(a.local_peer_id()).await,
        );
        for _ in 0..3 {
            for (node, peer) in [(&a, &b), (&b, &a)] {
                node.node()
                    .sync_keyhive_with_peer(peer.local_peer_id())
                    .await
                    .expect("a keyhive round");
            }
        }
        assert_eq!(
            (
                a.keyhive_events_for(b.local_peer_id()).await,
                b.keyhive_events_for(a.local_peer_id()).await,
            ),
            settled,
            "rounds that carry nothing mint nothing (cycle {cycle})"
        );
        growth.push(settled.0.len() - before);
    }
    // per cycle: the other admin's update arrives (+1) and one resolving update (+1), and at most
    // one more for each node; a mint loop adds some every round instead. (The first cycle also
    // carries the first key update of a member that has just been made an admin.)
    assert!(
        growth.iter().skip(1).all(|growth| *growth <= 4),
        "keyhive events grew {growth:?} per partition cycle: a mint loop"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A new member of a group that governs a document is told of the membership (the document's
/// keys are updated for it: the events the owner would send it are news) and reads the document,
/// including what was written before it was a member (old `tier6_group_doc_grant_then_add_user`).
#[tokio::test]
async fn a_member_added_to_a_governing_group_is_sent_news_and_reads_the_history() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "group-cgka").await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, group.into(), Power::Read)
        .await
        .unwrap();
    let before = a.keyhive_events_for(b.local_peer_id()).await;

    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    assert!(
        !a.keyhive_events_for(b.local_peer_id())
            .await
            .is_subset(&before),
        "a group member add updates the keys of the document the group governs"
    );
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("group-cgka"));
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// One group that governs two documents: adding a member updates the keys of both, and the member
/// reads both (old `tier6_same_group_multiple_docs`; its "checkpointed exactly once" half is the
/// removed checkpoint-on-grant, design "No `ensure_causal_coverage`").
#[tokio::test]
async fn one_group_over_two_documents_gives_its_new_member_both() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    let mut docs = Vec::new();
    for tag in ["doc-a", "doc-b"] {
        let doc = a.create_doc().await.unwrap();
        write(&a, doc, "tag", tag).await;
        a.grant_doc_access(doc, group.into(), Power::Read)
            .await
            .unwrap();
        docs.push((doc, tag));
    }

    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    for (doc, tag) in docs {
        assert_eq!(read(&b, &doc, "tag").await.as_deref(), Some(tag));
        until_converged(&[&a, &b], doc).await;
    }
    a.shutdown().await;
    b.shutdown().await;
}

/// A group nested in the group that governs the document: the user added to the inner group is
/// seeded into the document's keys through the chain and reads it (old
/// `tier6_nested_group_propagates_cgka`).
#[tokio::test]
async fn a_member_of_a_group_nested_in_the_governing_group_reads_the_document() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "nested-cgka").await;
    let inner = a.create_group_with_parents(vec![]).await.unwrap();
    let outer = a.create_group_with_parents(vec![]).await.unwrap();
    a.add_member_to_group(inner.into(), outer, Power::Read)
        .await
        .unwrap();
    a.grant_doc_access(doc, outer.into(), Power::Read)
        .await
        .unwrap();
    let before = a.keyhive_events_for(b.local_peer_id()).await;

    a.add_member_to_group(b.local_peer_id(), inner, Power::Read)
        .await
        .unwrap();
    assert!(
        !a.keyhive_events_for(b.local_peer_id())
            .await
            .is_subset(&before),
        "the add reaches the document through the nested chain"
    );
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("nested-cgka")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A user in two groups that both govern the document gets no second add to its keys: the second
/// group add is only a membership (one event more for the user to be sent, where the first made
/// the user known to the keys), and the user reads through either path, which holds when one is
/// removed (old `tier6_multipath_dedup`, whose bound was one CGKA operation more).
#[tokio::test]
async fn a_member_reached_by_two_groups_is_not_added_to_the_keys_twice() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "multipath").await;
    let alpha = a.create_group_with_parents(vec![]).await.unwrap();
    let beta = a.create_group_with_parents(vec![]).await.unwrap();
    for group in [alpha, beta] {
        a.grant_doc_access(doc, group.into(), Power::Read)
            .await
            .unwrap();
    }
    let base = a.keyhive_events_for(b.local_peer_id()).await.len();

    a.add_member_to_group(b.local_peer_id(), alpha, Power::Read)
        .await
        .unwrap();
    let after_alpha = a.keyhive_events_for(b.local_peer_id()).await.len();
    a.add_member_to_group(b.local_peer_id(), beta, Power::Read)
        .await
        .unwrap();
    let after_beta = a.keyhive_events_for(b.local_peer_id()).await.len();
    assert!(
        after_alpha > base,
        "the first add tells the user of the document's keys"
    );
    assert!(
        after_beta - after_alpha <= 1,
        "the second path adds its membership and no second add to the keys ({base}, {after_alpha}, {after_beta})"
    );
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("multipath"));

    a.remove_member_from_group(b.local_peer_id(), alpha)
        .await
        .unwrap();
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Read),
        "the other path stands"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A user added to a group long after the content reads the whole history, from the first change
/// to the last (old `tier6_history_inclusive_access`, `tier6_group_add_checkpoint`,
/// `tier6_structural_add_vs_checkpoint_update`, and the history half of
/// `tier6_joiner_reads_history_via_snapshot_but_not_prejoin_epochs`): before the add, at the
/// add, and writes after it, which are no obstacle to the joiner and need no synthetic commit.
#[tokio::test]
async fn a_late_member_reads_everything_written_before_and_after_the_add() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "first", "one").await;
    write(&a, doc, "phase", "two").await;
    let group = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, group.into(), Power::Read)
        .await
        .unwrap();
    let before = a.keyhive_events_for(b.local_peer_id()).await;

    a.add_member_to_group(b.local_peer_id(), group, Power::Read)
        .await
        .unwrap();
    assert!(
        !a.keyhive_events_for(b.local_peer_id())
            .await
            .is_subset(&before)
    );
    write(&a, doc, "step", "one").await;
    write(&a, doc, "step", "two").await;
    write(&a, doc, "status", "post-add").await;

    assert_eq!(read(&b, &doc, "first").await.as_deref(), Some("one"));
    assert_eq!(read(&b, &doc, "phase").await.as_deref(), Some("two"));
    until("b reads the last write", async || {
        peek(&b, doc, "status").await.as_deref() == Some("post-add")
    })
    .await;
    assert_eq!(peek(&b, doc, "step").await.as_deref(), Some("two"));
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A user in two groups that grant different powers over a document holds the strongest: through
/// the `Edit` group it writes, and the owner reads the write (old
/// `tier6_multipath_strongest_access`).
#[tokio::test]
async fn a_member_of_two_groups_holds_the_strongest_power_and_writes_with_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "multipath-strongest").await;
    let group_edit = a.create_group_with_parents(vec![]).await.unwrap();
    let group_read = a.create_group_with_parents(vec![]).await.unwrap();
    a.grant_doc_access(doc, group_edit.into(), Power::Edit)
        .await
        .unwrap();
    a.grant_doc_access(doc, group_read.into(), Power::Read)
        .await
        .unwrap();

    a.add_member_to_group(b.local_peer_id(), group_read, Power::Read)
        .await
        .unwrap();
    a.add_member_to_group(b.local_peer_id(), group_edit, Power::Edit)
        .await
        .unwrap();
    assert_eq!(
        a.agent_access_on(b.local_peer_id(), doc.into()).await,
        Some(Power::Edit)
    );
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("multipath-strongest")
    );
    until_power(&b, b.local_peer_id(), doc, Some(Power::Edit)).await;
    try_write(&b, doc, "editor_note", "strongest-path")
        .await
        .expect("the member writes through the Edit path");
    assert_eq!(
        read(&a, &doc, "editor_note").await.as_deref(),
        Some("strongest-path")
    );
    assert_eq!(heads(&a, doc).await.len(), heads(&b, doc).await.len());
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}
