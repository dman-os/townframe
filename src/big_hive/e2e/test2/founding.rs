//! A document founded with its content: the content is one transaction with the founding, so the
//! document either does not exist or exists with all of it. The same path imports an existing
//! Automerge document's whole history. These run on real hives over the real keyhive: the content
//! is encrypted by the keyhive run that founds the document, under the epoch the document has
//! then, and read back through the same Document, decryption and author check as any other
//! commit.

use automerge::ActorId;
use automerge::Automerge;
use automerge::ROOT;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;
use keyline::power::Power;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::loose_commit::id::CommitId;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::heads;
use super::peek;
use super::stored_anywhere;
use super::until_converged;
use crate::CreateError;
use crate::NewDoc;

/// One committed change by `actor` at `key`, with a fixed time so that the history has the same
/// hashes on every run.
fn put(doc: &mut Automerge, key: &str, value: &str, at: i64) {
    let mut tx = doc.transaction();
    tx.put(ROOT, key, value).expect("a put");
    tx.commit_with(CommitOptions::default().with_time(at));
}

/// A history made by three actors, two of which wrote concurrently and one change of which has
/// both of theirs as its dependencies (a merge), so the import has branches, a join and authors
/// that are not the founder.
pub(super) fn forked_history() -> Automerge {
    let mut base = Automerge::new();
    base.set_actor(ActorId::from([1u8; 16].as_slice()));
    put(&mut base, "root", "base", 1);
    let mut fork = base.fork();
    fork.set_actor(ActorId::from([2u8; 16].as_slice()));
    put(&mut base, "left", "by actor one", 2);
    put(&mut fork, "right", "by actor two", 2);
    base.merge(&mut fork).expect("the forks merge");
    base.set_actor(ActorId::from([3u8; 16].as_slice()));
    put(&mut base, "joined", "by actor three", 3);
    base
}

/// A history long enough for one of its changes to head a fragment of the tree's metric: changes
/// are added, with fixed actor and times, until one has a boundary hash.
fn fragmenting_history() -> Automerge {
    let mut doc = Automerge::new();
    doc.set_actor(ActorId::from([9u8; 16].as_slice()));
    let mut at = 0;
    loop {
        at += 1;
        put(&mut doc, &format!("key{at}"), "value", at);
        let head = doc.get_heads()[0];
        if CountLeadingZeroBytes
            .to_depth(CommitId::new(head.0))
            .is_boundary()
        {
            break;
        }
    }
    for tail in 0..3 {
        at += 1;
        put(&mut doc, &format!("tail{tail}"), "after the boundary", at);
    }
    doc
}

pub(super) fn sorted_heads(doc: &Automerge) -> Vec<automerge::ChangeHash> {
    let mut heads = doc.get_heads();
    heads.sort();
    heads
}

/// A document founded with content is complete the moment its founding returns, at the heads of
/// the history it was given, and a peer granted it reads the same content after syncing. The
/// changes' own actors (not the founder) stay in the history, and the author check, which judges
/// the founder's signature, lets all of it materialize.
#[tokio::test]
async fn a_document_founded_with_content_holds_all_of_it_and_a_peer_reads_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let history = forked_history();
    let doc = a
        .create_doc_from(NewDoc {
            content: Some(history.clone()),
            ..NewDoc::default()
        })
        .await
        .expect("a founds the document with its content");

    // no write has happened since the founding: this is what it stored
    assert_eq!(heads(&a, doc).await, sorted_heads(&history));
    assert_eq!(peek(&a, doc, "root").await.as_deref(), Some("base"));
    assert_eq!(
        peek(&a, doc, "joined").await.as_deref(),
        Some("by actor three")
    );
    let handle = a.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    let actors = handle
        .with_document_read(|doc| {
            doc.get_changes(&[])
                .iter()
                .map(|change| change.actor_id().clone())
                .collect::<std::collections::BTreeSet<_>>()
        })
        .await
        .expect("a reads its copy");
    assert_eq!(
        actors.len(),
        3,
        "the changes keep the actors that made them"
    );
    drop(handle);

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    link(&a, &b).await;
    assert_eq!(
        read(&b, &doc, "left").await.as_deref(),
        Some("by actor one")
    );
    assert_eq!(
        read(&b, &doc, "right").await.as_deref(),
        Some("by actor two")
    );
    until_converged(&[&a, &b], doc).await;
    assert_eq!(heads(&b, doc).await, sorted_heads(&history));
    // the founder's own writes continue the imported history: the keys of its changes were
    // applied by the founding, so the next change finds its predecessors'
    super::write(&a, doc, "after", "the founding").await;
    assert_eq!(
        read(&b, &doc, "after").await.as_deref(),
        Some("the founding")
    );
}

/// An imported history is stored as the tree a document that wrote it would have: its fragment
/// boundaries make fragments, its heads are the source's, and a peer reads it all.
#[tokio::test]
async fn an_imported_history_keeps_its_fragments_and_heads_and_is_read_remotely() {
    let (mut a, b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let history = fragmenting_history();
    let doc = a
        .create_doc_from(NewDoc {
            content: Some(history.clone()),
            ..NewDoc::default()
        })
        .await
        .expect("a founds the document with its content");
    let state = a.doc_head_state(&doc).await.expect("a holds it");
    assert!(
        state.fragments >= 1,
        "a boundary change of the history heads a fragment: {state:?}"
    );
    assert_eq!(heads(&a, doc).await, sorted_heads(&history));

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    link(&a, &b).await;
    assert_eq!(read(&b, &doc, "key1").await.as_deref(), Some("value"));
    assert_eq!(
        read(&b, &doc, "tail2").await.as_deref(),
        Some("after the boundary")
    );
    until_converged(&[&a, &b], doc).await;

    // a restart reads it back from storage
    a.restart().await;
    assert_eq!(heads(&a, doc).await, sorted_heads(&history));
    assert_eq!(peek(&a, doc, "key1").await.as_deref(), Some("value"));
}

/// The content is never stored in the clear: it is encrypted by the founding.
#[tokio::test]
async fn founded_content_is_encrypted_at_rest() {
    let a = Node::open(1).await;
    let mut history = Automerge::new();
    put(&mut history, "secret", "a-marker-that-is-not-in-any-key", 1);
    a.create_doc_from(NewDoc {
        content: Some(history),
        ..NewDoc::default()
    })
    .await
    .expect("a founds the document with its content");
    assert!(!stored_anywhere(&a, b"a-marker-that-is-not-in-any-key").await);
}

/// Founding twice under one reservation makes one document: the second finds the first's and
/// changes nothing, including the content it was given. The identity is the reservation's from
/// before the founding, and the answer is the same after a restart.
#[tokio::test]
async fn founding_under_a_reservation_twice_makes_one_document() {
    let mut a = Node::open(1).await;
    let reservation = a.reserve_doc();
    let id = reservation.id();

    let mut first = Automerge::new();
    put(&mut first, "from", "the first founding", 1);
    // the content may name the document: the identity is known before it exists
    put(&mut first, "id", &format!("{id:?}"), 2);
    let made = a
        .create_doc_from(NewDoc {
            content: Some(first.clone()),
            reservation: Some(reservation.clone()),
            ..NewDoc::default()
        })
        .await
        .expect("the first founding commits");
    assert_eq!(made, id);

    let mut second = Automerge::new();
    put(&mut second, "from", "the second founding", 1);
    let again = a
        .create_doc_from(NewDoc {
            content: Some(second),
            reservation: Some(reservation.clone()),
            ..NewDoc::default()
        })
        .await
        .expect("the second founding is a no-op");
    assert_eq!(again, id);
    assert_eq!(a.doc_ids(), [id], "one document");
    assert_eq!(
        peek(&a, id, "from").await.as_deref(),
        Some("the first founding")
    );
    assert_eq!(heads(&a, id).await, sorted_heads(&first));

    // the registry is loaded from the database: a restarted hive answers the same
    a.restart().await;
    let after = a
        .create_doc_from(NewDoc {
            reservation: Some(reservation),
            ..NewDoc::default()
        })
        .await
        .expect("the founding after a restart is a no-op");
    assert_eq!(after, id);
    assert_eq!(a.doc_ids(), [id]);
    assert_eq!(heads(&a, id).await, sorted_heads(&first));
}

/// A change that depends on more changes than a commit can name as parents cannot be stored, and
/// the founding says so before it does anything.
#[tokio::test]
async fn a_history_that_cannot_be_stored_is_refused_before_anything_is_founded() {
    let a = Node::open(1).await;
    // a change that merges more heads than a commit's parents
    let mut base = Automerge::new();
    put(&mut base, "root", "base", 0);
    let mut branches = Vec::new();
    for branch in 0..=sedimentree_core::loose_commit::MAX_PARENTS {
        let mut fork = base.fork();
        let mut actor = [0u8; 16];
        actor[..8].copy_from_slice(&u64::try_from(branch).unwrap().to_le_bytes());
        actor[8] = 1;
        fork.set_actor(ActorId::from(actor.as_slice()));
        put(&mut fork, &format!("branch{branch}"), "x", 1);
        branches.push(fork);
    }
    for mut branch in branches {
        base.merge(&mut branch).expect("the branch merges");
    }
    put(&mut base, "merge", "of many heads", 2);
    let refused = a
        .create_doc_from(NewDoc {
            content: Some(base),
            ..NewDoc::default()
        })
        .await;
    assert_eq!(refused, Err(CreateError::Unstorable));
    assert!(a.doc_ids().is_empty(), "nothing was founded");
}

/// A node's storage whose writes can be made to fail at the n-th statement of a transaction: the
/// embedder of the crash test, over a database that outlives the hives opened on it.
pub(super) struct Shaky {
    pub(super) db: crate::executor::suite::flaky::Flaky,
    seed: [u8; 32],
}

impl Shaky {
    pub(super) async fn new() -> std::sync::Arc<Self> {
        static SQLITE: std::sync::LazyLock<sqlite_rs::SqliteRuntime> =
            std::sync::LazyLock::new(|| {
                sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig {
                    workers: 2,
                    ..sqlite_rs::RuntimeConfig::default()
                })
            });
        let db = SQLITE.ephemeral(&[]).expect("an ephemeral database");
        for (table, migrations) in crate::BigHive::<sqlite_rs::Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        std::sync::Arc::new(Self {
            db: crate::executor::suite::flaky::Flaky::new(db),
            seed: [1; 32],
        })
    }

    pub(super) fn individual(&self) -> keyhive_core::principal::individual::id::IndividualId {
        keyhive_core::principal::individual::id::IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(&self.seed).verifying_key(),
        )
        .expect("a signing key is a valid key")
    }
}

impl crate::Embedder for Shaky {
    type Db = crate::executor::suite::flaky::Flaky;
    type Keks = keyhive_sqlite::Kek;
    type Rng = rand08::rngs::OsRng;

    fn db(&self) -> Self::Db {
        self.db.clone()
    }

    fn clock(&self) -> big_automata::kit::Clock {
        std::sync::Arc::new(web_time::Instant::now)
    }

    fn wall(&self) -> crate::WallClock {
        crate::WallClock::system()
    }

    fn rng(&self) -> Self::Rng {
        rand08::rngs::OsRng
    }

    fn seed(
        &self,
        who: keyhive_core::principal::individual::id::IndividualId,
    ) -> futures::future::BoxFuture<'_, Result<crate::Seed, crate::KeyUnavailable>> {
        assert_eq!(who, self.individual());
        futures::FutureExt::boxed(futures::future::ready(Ok(crate::Seed::new(self.seed))))
    }

    fn keks(
        &self,
        _: keyhive_core::principal::individual::id::IndividualId,
    ) -> futures::future::BoxFuture<'_, Result<Self::Keks, crate::KeyUnavailable>> {
        futures::FutureExt::boxed(futures::future::ready(Ok(keyhive_sqlite::Kek::new(
            1, [7; 32],
        ))))
    }
}

/// A hive on `embedder`, past the start-up locked operation (the prekey refill), so that what it
/// writes afterwards is what the test asks of it.
pub(super) async fn settled(
    embedder: &std::sync::Arc<Shaky>,
) -> std::sync::Arc<crate::BigHive<crate::executor::suite::flaky::Flaky>> {
    let me = embedder.individual();
    let hive = crate::BigHive::open(std::sync::Arc::clone(embedder), Node::config()).await;
    hive.register_individual(me)
        .await
        .expect("the seed is held");
    hive.receive_keyhive_contact_card(
        me,
        &crate::keyhive_driver::tests::world::peer()
            .await
            .get_existing_contact_card()
            .await,
    )
    .await
    .expect("the hive takes a card");
    hive
}

/// A crash between any two writes of a founding with content leaves nothing of the document,
/// and a founding that committed leaves all of it. The write that fails is every one of the
/// founding's, counted from a founding that succeeds: the keyhive rows, the registry row, the
/// content's keys, its commits, fragments, tree, heads and frontier are one transaction, so
/// whichever statement dies, the store is what it was; and the same reservation founds the
/// document whole afterwards.
#[tokio::test]
async fn a_founding_with_content_that_dies_at_any_write_leaves_nothing_and_a_retry_leaves_all() {
    use crate::executor::suite::flaky::Break;

    let history = forked_history();
    let embedder = Shaky::new().await;
    let me = embedder.individual();
    let control = std::sync::Arc::clone(&embedder.db.control);

    // how many statements a founding with this content writes
    let total = {
        let hive = settled(&embedder).await;
        control.disarm();
        let reservation = hive.reserve_doc();
        hive.create_doc(
            me,
            NewDoc {
                content: Some(history.clone()),
                reservation: Some(reservation),
                ..NewDoc::default()
            },
        )
        .await
        .expect("a founding commits");
        control.writes()
    };
    assert!(total > 10, "a founding with content writes many statements");

    // a fresh database for the crashes, so that the document above is not in it
    let embedder = Shaky::new().await;
    let control = std::sync::Arc::clone(&embedder.db.control);
    for at in 0..total {
        let hive = settled(&embedder).await;
        let reservation = hive.reserve_doc();
        control.arm(at, Break::Fail);
        let died = hive
            .create_doc(
                me,
                NewDoc {
                    content: Some(history.clone()),
                    reservation: Some(reservation.clone()),
                    ..NewDoc::default()
                },
            )
            .await;
        control.disarm();
        // The statements past the founding's own commit belong to the hive's loops reacting to
        // it, so a death there finds the document made: whole, never partial. (The loops that
        // react can also take the fault that kills the hive while the founding's commit lands
        // and its answer is lost, so what the founding answered does not say whether it
        // committed: the restarted hive does.)
        if let Err(error) = &died {
            // the store fault ends the driver, whose supervisor panics the hive (a panic this
            // test's runtime keeps to the task); the founding waiting on it is told the driver
            // is gone
            assert_eq!(
                *error,
                CreateError::Draining,
                "the founding dies at its write {at} of {total}"
            );
        }
        drop(hive);

        // the restarted hive holds the document whole if the founding committed, and founds it
        // whole under the same reservation if it did not
        let hive = settled(&embedder).await;
        let committed = hive.doc_ids().len() == at + 1;
        assert!(
            committed || hive.doc_ids().len() == at,
            "only the documents of the earlier rounds, and at most this one, stand after write {at}"
        );
        assert!(
            committed || died.is_err(),
            "a founding that answered committed"
        );
        // (the database is not compared with its state before: a hive opened over documents
        // writes in the background too, and the armed write may be one of those. That nothing
        // of the founding is left is what the restarted hive says: it does not list the document
        // and founds it whole below)
        let id = hive
            .create_doc(
                me,
                NewDoc {
                    content: Some(history.clone()),
                    reservation: Some(reservation),
                    ..NewDoc::default()
                },
            )
            .await
            .expect("the retry commits");
        let crate::DocLookup::Ready(handle) = hive
            .get_doc(me, &id, crate::OpenOptions::default())
            .await
            .unwrap()
        else {
            panic!("the hive holds what it founded");
        };
        let mut heads = handle
            .with_document_read(|doc| doc.get_heads())
            .await
            .expect("the document reads");
        heads.sort();
        assert_eq!(
            heads,
            sorted_heads(&history),
            "the document holds all the content"
        );
        drop(handle);
        drop(hive);
    }
}
