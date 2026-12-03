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
use big_automata::rev::Cursor;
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
use crate::facade::directory::object_key;
use crate::heads::key as automerge_heads_key;
use crate::scope::group_part;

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
        let object = automerge_heads_key(self.doc);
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
                                    objects: [(object.clone(), Cursor::whole(0))]
                                        .into_iter()
                                        .collect(),
                                }),
                                &Cursor::whole(after),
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
                                through: page.through.settled_rev(),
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

/// ADR 063 decision 6: no peer can replay a frontier object, whatever it asks for and whatever
/// power it holds. A peer's replay is [`read_authorized`] of the routes it names against the
/// owner's part store, so this is that call, made as peers that may read (and one that may
/// administer) a document whose frontier is published, naming every route that could reach it:
/// the frontier scope's part of the group part the document is in, the part of every frontier,
/// the frontier object itself, and the peer's own synced part (which must serve the tree object
/// and carry no row of a frontier object).
///
/// [`read_authorized`]: PartStoreServe::read_authorized
#[tokio::test]
async fn a_peers_replay_can_never_name_a_frontier_object() {
    use big_automata::part_store::AuthorizedPage;
    use big_automata::part_store::PartStoreServe;
    use big_automata::part_store::ReadVerdict;
    use big_automata_rpc_core::PeerKey;

    let (owner, reader, admin) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    introduce(&owner, &reader).await;
    introduce(&owner, &admin).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "phase", "base").await;
    for (peer, power) in [(&reader, Power::Read), (&admin, Power::Admin)] {
        owner
            .grant_doc_access(doc, peer.local_peer_id(), power)
            .await
            .unwrap();
    }
    // the frontier is published: the owner's own consumer reads it, so there is something to
    // name (a denial of a route that holds nothing proves nothing)
    until("the owner publishes the document's frontier", async || {
        let state = owner.doc_head_state(&doc).await.unwrap();
        state.automerge_heads_rev == state.tree_rev
    })
    .await;
    let object = automerge_heads_key(doc);
    let local = owner.automerge_heads_part_store();
    let frontier = local
        .obj_states(std::slice::from_ref(&object))
        .await
        .unwrap()
        .remove(0)
        .and_then(|state| state.content)
        .expect("the owner holds a frontier row for the peers to be refused")
        .0;

    let store = owner.node().part_store();
    let served = |namespace: &big_automata_rpc_core::Namespace| {
        big_automata::part_store::PartStoreHost::serve(&store, namespace)
    };
    for peer in [&reader, &admin] {
        let own = group_part(peer.local_peer_id());
        let reader_key = PeerKey::new(&peer.local_peer_id().to_bytes());
        let read = async |namespace: &big_automata_rpc_core::Namespace, routes: LogRoutes| {
            let parts = served(namespace);
            // the head at the time of the read: a replay is judged against what the store holds now
            let head = PartStoreServe::latest_rev(&parts).await.unwrap();
            let mut page = AuthorizedPage::default();
            parts
                .read_authorized(
                    &reader_key,
                    &routes,
                    &Cursor::whole(0),
                    head,
                    Limits {
                        max_entries: std::num::NonZeroUsize::MAX,
                        max_bytes: None,
                    },
                    &mut page,
                )
                .await
                .unwrap();
            page
        };

        // every frontier route is refused and reads nothing
        let frontier_parts = [crate::heads::part(&own), crate::heads::all_part()];
        let page = read(
            &crate::HIVE_HEADS,
            LogRoutes {
                parts: frontier_parts
                    .iter()
                    .map(|part| (part.clone(), Cursor::whole(0)))
                    .collect(),
                objects: [(object.clone(), Cursor::whole(0))].into(),
            },
        )
        .await;
        assert!(
            page.parts
                .iter()
                .chain(&page.objects)
                .all(|verdict| *verdict != ReadVerdict::Permitted),
            "a frontier route is permitted: parts {:?}, objects {:?}",
            page.parts,
            page.objects
        );
        assert!(page.rows.entries.is_empty(), "a frontier route read rows");
        assert!(
            page.payloads.is_empty(),
            "a frontier route served a payload"
        );

        // the synced part serves the tree object (once the grant has put it there), and no row
        // of it names a frontier object
        let own_routes = || LogRoutes {
            parts: [(own.clone(), Cursor::whole(0))].into(),
            objects: Default::default(),
        };
        until("the peer's part lists the tree object", async || {
            read(&crate::HIVE_DOCS, own_routes())
                .await
                .rows
                .entries
                .iter()
                .any(|entry| {
                    let LogKey::Member { obj, .. } = &entry.key;
                    *obj == object_key(doc)
                })
        })
        .await;
        let page = read(&crate::HIVE_DOCS, own_routes()).await;
        assert_eq!(page.parts, vec![ReadVerdict::Permitted]);
        let named: Vec<_> = page
            .rows
            .entries
            .iter()
            .map(|entry| {
                let LogKey::Member { obj, .. } = &entry.key;
                obj.clone()
            })
            .collect();
        assert!(
            named.contains(&object_key(doc)),
            "the control: the peer's part replays the document's tree object"
        );
        // the frontier of a document is keyed by the document's id, as its tree object is, but in
        // another namespace: the key is replayed (it is the tree's), the frontier's payload is not
        assert!(
            page.payloads
                .iter()
                .all(|(_, payload)| *payload != frontier),
            "a replay carried a frontier payload"
        );
    }
}
