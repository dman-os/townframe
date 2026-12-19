//! The frontier row carries the keyhive epoch the document was materialized at (ADR 063 section
//! 4, known problems P5): an access change with no write moves the epoch and leaves the heads
//! alone, and a consumer that follows the frontier through a [`Walk`] must still see it, because
//! content that was blocked may decrypt after the change.
//!
//! The walker here is a consumer in miniature: a `Walk` over the frontier object's rows in the
//! part store, one job per document that reads the row as it stands (a hint is not the thing
//! applied, see the walker kit), real stores and a real keyhive throughout.

use std::time::Instant;

use big_automata::kit::walk::Batch;
use big_automata::kit::walk::Command;
use big_automata::kit::walk::Config;
use big_automata::kit::walk::Done;
use big_automata::kit::walk::Page;
use big_automata::kit::walk::Start;
use big_automata::kit::walk::Walk;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreRead;
use big_automata::rev::Limits;
use big_automata::rev::Page as RevPage;
use big_automata::rev::RevSource;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;

use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::until;
use super::write;
use crate::executor::Frontier;
use crate::facade::directory::frontier_key;

/// A [`Walk`] over one document's frontier object that records every row it reads, in the order
/// the walk computes its jobs.
struct Follower {
    walk: Walk<DocumentId>,
    doc: DocumentId,
    seen: Vec<Frontier>,
}

impl Follower {
    fn at(position: u64, doc: DocumentId) -> Self {
        Self {
            walk: Walk::new(
                Start::At(position),
                Config {
                    limit: std::num::NonZeroUsize::new(8).unwrap(),
                    window: 2,
                    max_jobs: 2,
                    batch: Batch {
                        max_jobs: 4,
                        max_rows: 4,
                    },
                    min_backoff: std::time::Duration::from_millis(1),
                    max_backoff: std::time::Duration::from_millis(10),
                },
            ),
            doc,
            seen: Vec::new(),
        }
    }

    /// Run the walk until it has nothing outstanding, against `node`'s frontier part store.
    async fn follow(&mut self, node: &Node) {
        let store = node.automerge_heads_part_store();
        let object = frontier_key(self.doc);
        loop {
            let head = RevSource::latest_rev(&store).await.expect("the head reads");
            self.walk.head(head);
            let mut commands = Vec::new();
            self.walk.flush(Instant::now(), &mut commands);
            if commands.is_empty() {
                break;
            }
            for command in commands {
                match command {
                    Command::Read { call, after, limit } => {
                        let mut page = RevPage::default();
                        store
                            .read(
                                &LogSelector::Routes(LogRoutes {
                                    parts: Default::default(),
                                    objects: [(object.clone(), 0)].into_iter().collect(),
                                }),
                                after,
                                head,
                                Limits {
                                    max_entries: limit,
                                    max_bytes: None,
                                },
                                &mut page,
                            )
                            .await
                            .expect("the frontier rows read");
                        let jobs = page
                            .entries
                            .iter()
                            .filter(|entry| entry.value.is_some())
                            .map(|entry| {
                                let LogKey::Member { obj, .. } = &entry.key;
                                assert_eq!(*obj, object);
                                self.doc
                            })
                            .collect();
                        self.walk.page(
                            call,
                            Page {
                                through: page.through,
                                jobs,
                            },
                        );
                    }
                    Command::Run { call, .. } => {
                        let state = store
                            .obj_states(std::slice::from_ref(&object))
                            .await
                            .expect("the frontier reads")
                            .remove(0)
                            .and_then(|state| state.content)
                            .expect("a walked frontier has a payload");
                        self.seen.push(Frontier::from_payload(&state.0));
                        self.walk.job_done(
                            call,
                            Done {
                                rows: 1,
                                more: false,
                            },
                        );
                    }
                }
            }
            while let Some(batch) = self.walk.next_batch() {
                self.walk.settled(batch);
            }
        }
    }
}

/// A grant moves the document's key epoch and writes nothing to its tree. The frontier the walk
/// follows gains a row with the same heads and tree revision and the epoch moved, which is the
/// only signal a consumer gets that what was blocked may now decrypt.
#[tokio::test]
async fn a_grant_with_unchanged_heads_gives_a_walker_a_frontier_of_the_new_epoch() {
    let (owner, reader, second) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    introduce(&owner, &reader).await;
    introduce(&owner, &second).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "phase", "base").await;
    // the first grant puts the document in a group part, which is what lists its frontier
    owner
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();

    // the frontier settles at the tree and the walk reads it
    let mut follower = Follower::at(0, doc);
    until("the walker reads the settled frontier", async || {
        follower.follow(&owner).await;
        let state = owner.doc_head_state(&doc).await.unwrap();
        follower.seen.last().is_some_and(|frontier| {
            frontier.rev == state.tree_rev
                && frontier.epoch == state.automerge_heads_epoch
                && state.automerge_heads_rev == state.tree_rev
        })
    })
    .await;
    // (and stays there: nothing more is owed for the first grant. A member row of the frontier
    // may be stamped again, which a walk reads as the same payload.)
    // The grant's own epoch move may still be publishing its row: settle on the row that holds
    // through a pause.
    let mut first = follower.seen.last().cloned().unwrap();
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        follower.follow(&owner).await;
        let last = follower.seen.last().cloned().unwrap();
        if last == first {
            break;
        }
        first = last;
    }
    let before = owner.doc_head_state(&doc).await.unwrap();

    // a second grant moves the key epoch again and writes nothing to the tree
    owner
        .grant_doc_access(doc, second.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until("the walker reads a frontier of a later epoch", async || {
        follower.follow(&owner).await;
        follower
            .seen
            .last()
            .is_some_and(|frontier| frontier.epoch > first.epoch)
    })
    .await;
    let moved = follower.seen.last().unwrap();
    assert_eq!(moved.heads, first.heads, "no write: the heads are the same");
    assert_eq!(moved.rev, first.rev, "and so is the tree's revision");
    let after = owner.doc_head_state(&doc).await.unwrap();
    assert_eq!(
        after.tree_rev, before.tree_rev,
        "the grant wrote no content"
    );
    assert_eq!(after.automerge_heads_rev, before.automerge_heads_rev);
    assert_eq!(after.automerge_heads_epoch, moved.epoch);
}
