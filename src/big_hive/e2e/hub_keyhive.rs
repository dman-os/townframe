//! The hive over real keyhive, driven only through the facade ([`BigHive`]): open, found a
//! document, get a handle, read, write, grant, revoke, shut down and open again. The Hub, the
//! Documents, the Write coordinator and the keyhive driver are the production ones, wired by
//! [`BigHive::open`]; nothing here builds or reaches a piece of them. What a peer delivers is
//! tested with two real hives, in [`rounds`](super::rounds) and [`content`](super::content).

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::Kek;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;

use crate::BigHive;
use crate::Config;
use crate::Embedder;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::tests::world::peer;

const SEED: [u8; 32] = [9; 32];

static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

/// A node's storage: one database that outlives the hives opened on it.
pub(super) struct TestEmbedder {
    db: Database,
}

impl TestEmbedder {
    pub(super) async fn new() -> Self {
        let db = SQLITE.ephemeral(&[]).expect("an ephemeral database");
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        Self { db }
    }
}

impl Embedder for TestEmbedder {
    type Db = Database;
    type Keks = Kek;

    fn db(&self) -> Database {
        self.db.clone()
    }

    fn keks(&self) -> Kek {
        Kek::new(1, [7; 32])
    }

    fn clock(&self) -> big_automata::kit::Clock {
        std::sync::Arc::new(web_time::Instant::now)
    }
}

async fn open(embedder: &TestEmbedder) -> std::sync::Arc<BigHive<Database>> {
    BigHive::open(embedder, Config::new(SEED)).await
}

/// A document no keyhive of ours has heard of.
async fn unknown_doc() -> DocumentId {
    DocumentId::from(Identifier::from(peer().await.id()))
}

#[tokio::test]
async fn grants_and_revocations_commit_through_keyhive_and_a_refused_one_says_so() {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let third = peer().await;
    hive.receive_keyhive_contact_card(&third.get_existing_contact_card().await)
        .await
        .expect("the hive takes the third party's card");

    hive.grant_doc_access(doc, third.id().into(), Power::Read)
        .await
        .unwrap();
    hive.revoke_doc_access(doc, third.id().into())
        .await
        .unwrap();
    // keyhive does not know this document, so it refuses
    let unknown = unknown_doc().await;
    assert_eq!(
        hive.grant_doc_access(unknown, third.id().into(), Power::Read)
            .await,
        Err(LockedError::Refused)
    );
    hive.shutdown().await;
}

#[tokio::test]
async fn a_document_the_hive_founds_is_ours_to_write_listed_and_read_back_after_a_restart() {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let us = hive.local_peer_id();
    assert!(hive.doc_ids().is_empty());

    let unknown = unknown_doc().await;
    assert!(
        hive.get_doc(&unknown)
            .await
            .unwrap()
            .into_ready(unknown)
            .is_err(),
        "a document we do not hold is missing"
    );

    let doc = hive.create_doc().await.expect("the hive founds a document");
    assert_eq!(hive.doc_ids(), [doc]);
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    assert_eq!(held.document_id(), doc);
    held.with_document(|tx| tx.put(ROOT, "title", "hello"))
        .await
        .unwrap();
    drop(held);
    hive.shutdown().await;

    let hive = open(&embedder).await;
    assert_eq!(
        hive.local_peer_id(),
        us,
        "the identity is loaded, not made again"
    );
    assert_eq!(
        hive.doc_ids(),
        [doc],
        "the founded document is registered for good"
    );
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    let title = held
        .with_document_read(|doc| {
            doc.get(ROOT, "title")
                .expect("a read of a key")
                .map(|(value, _)| value.into_string().expect("a string value"))
        })
        .await
        .unwrap();
    assert_eq!(title.as_deref(), Some("hello"));
    drop(held);
    hive.shutdown().await;
}

#[tokio::test]
async fn documents_founded_at_once_get_distinct_names_and_all_survive_a_restart() {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let founded = futures::future::join_all((0..4).map(|_| hive.create_doc())).await;
    let mut founded: Vec<_> = founded
        .into_iter()
        .map(|made| made.expect("the hive founds a document"))
        .collect();
    founded.sort();
    let mut listed = hive.doc_ids();
    listed.sort();
    assert_eq!(listed, founded);
    hive.shutdown().await;

    let hive = open(&embedder).await;
    let mut listed = hive.doc_ids();
    listed.sort();
    assert_eq!(listed, founded, "every founding's name was committed");
    hive.shutdown().await;
}

/// Write numbered changes to a document we administer until its tree holds
/// `fragments` fragments and then a few more changes (which stay loose); then restart the hive and
/// read everything back. Answers `(changes written, loose commits, fragments)` as the tree held
/// them before the restart, after checking the restart holds the same and the whole document.
///
/// This only ever reaches the hive through the facade. A boundary is a change whose hash has a
/// leading zero byte, so changes are written until enough of them hit one.
async fn fragments_of_local_writes(fragments: usize) -> (usize, usize, usize) {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();

    let mut written = 0_i64;
    let mut tail = 0;
    let state = loop {
        held.with_document(move |tx| tx.put(ROOT, format!("k{written}"), written))
            .await
            .unwrap();
        written += 1;
        let state = hive.doc_head_state(&doc).await.unwrap();
        if state.fragments >= fragments {
            tail += 1;
        }
        if tail == 3 {
            break state;
        }
        assert!(written < 50_000, "no change hashed to a boundary");
    };
    let written = usize::try_from(written).unwrap();
    assert!(
        state.fragments >= fragments,
        "each boundary change has a fragment"
    );
    assert!(
        state.loose_commits + state.fragments <= written,
        "a fragment replaces the loose commit at its head"
    );
    assert!(
        state.loose_commits < written,
        "the tree holds fewer loose commits than changes were written: {} of {written}",
        state.loose_commits
    );
    drop(held);
    hive.shutdown().await;

    // A restart hydrates the document from what the tree holds: loose commits and fragments.
    let hive = open(&embedder).await;
    let after = hive.doc_head_state(&doc).await.unwrap();
    assert_eq!(
        (after.loose_commits, after.fragments),
        (state.loose_commits, state.fragments)
    );
    let held = hive
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .unwrap();
    let keys = held
        .with_document_read(|doc| doc.keys(ROOT).count())
        .await
        .unwrap();
    assert_eq!(keys, written, "every write survives, through fragments");
    drop(held);
    hive.shutdown().await;
    (written, state.loose_commits, state.fragments)
}

/// Local writes that cross several boundaries of the production metric (a hash with a leading zero
/// byte, about one change in 256) are stored as fragments, each bundling the changes since the last
/// one, and the document survives a restart that hydrates from them. The cost of syncing the
/// document is its blobs (loose commits plus fragments); it is printed beside the changes written.
///
/// The metric is not a knob a test can turn: a fragment is automerge's (a run of changes between
/// hashes of a leading zero byte), so a metric that calls other hashes boundaries makes the
/// tree treat a fragment as covering history its bundle does not hold, and the restart reads
/// nothing.
#[tokio::test]
async fn local_writes_that_cross_boundaries_are_stored_as_fragments_and_survive_a_restart() {
    let (written, loose, fragments) = fragments_of_local_writes(3).await;
    eprintln!(
        "COST: {written} changes sync as {} blobs ({loose} loose commits + {fragments} fragment); \
         without fragments they were {written}",
        loose + fragments
    );
}

/// A burst of an author's changes, ingested through a handle, is one transaction: the document's
/// tree moves by one revision whatever the burst's size, a restart reads every change back, and
/// a burst sent again changes nothing.
#[tokio::test]
async fn a_burst_ingested_through_a_handle_is_one_transaction_and_survives_a_restart() {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();

    let rev = async |hive: &std::sync::Arc<BigHive<Database>>| {
        hive.doc_head_state(&doc).await.expect("held").tree_rev
    };
    let first = crate::e2e::author_chain(&["a", "b", "c", "d", "e"]);
    let before = rev(&hive).await;
    held.ingest(first.clone()).await.unwrap();
    assert_eq!(
        rev(&hive).await,
        before + 1,
        "five changes, one transaction, one revision"
    );

    // a second burst is another transaction; one change is the smallest burst
    let before = rev(&hive).await;
    held.ingest(crate::e2e::author_chain(&["f", "g"]))
        .await
        .unwrap();
    assert_eq!(rev(&hive).await, before + 1);

    // the same burst again is a no-op: no change to commit, so no revision
    let before = rev(&hive).await;
    held.ingest(first).await.unwrap();
    assert_eq!(rev(&hive).await, before, "nothing new, nothing committed");

    // an empty burst is no write either
    held.ingest(vec![]).await.unwrap();
    assert_eq!(rev(&hive).await, before);

    async fn keys(held: &crate::BigDocHandle<Database>) -> Vec<String> {
        held.with_document_read(|doc| {
            let mut keys: Vec<String> = doc.keys(ROOT).collect();
            keys.sort();
            keys
        })
        .await
        .unwrap()
    }
    let all = ["a", "b", "c", "d", "e", "f", "g"]
        .map(String::from)
        .to_vec();
    assert_eq!(keys(&held).await, all);
    drop(held);
    hive.shutdown().await;

    let hive = open(&embedder).await;
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    assert_eq!(
        keys(&held).await,
        all,
        "every change of every burst reads back after a restart"
    );
    drop(held);
    hive.shutdown().await;
}

/// Bursts whose changes cross boundaries of the production metric commit each boundary change's
/// fragment with it, in the burst's one transaction (each change of a burst is tested for being a
/// boundary, in order, and its bundle is built after it): the tree holds fragments after one
/// revision per burst, and a restart that hydrates from them reads every change back.
#[tokio::test]
async fn bursts_that_cross_boundaries_commit_their_fragments_with_them_and_survive_a_restart() {
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();

    let mut written = 0_usize;
    let mut bursts = 0;
    let state = loop {
        // a burst of a fresh author's chained changes, one per key
        let mut author = automerge::Automerge::new();
        let burst: Vec<automerge::Change> = (0..300)
            .map(|_| {
                author
                    .transact::<_, _, automerge::AutomergeError>(|tx| {
                        tx.put(ROOT, format!("k{written}"), "v")?;
                        Ok(())
                    })
                    .expect("an author writes");
                written += 1;
                author.get_last_local_change().expect("it wrote").clone()
            })
            .collect();
        let before = hive.doc_head_state(&doc).await.unwrap().tree_rev;
        held.ingest(burst).await.unwrap();
        bursts += 1;
        let state = hive.doc_head_state(&doc).await.unwrap();
        assert_eq!(state.tree_rev, before + 1, "a burst is one transaction");
        if state.fragments >= 2 {
            break state;
        }
        assert!(bursts < 200, "no change hashed to a boundary");
    };
    assert!(
        state.loose_commits + state.fragments <= written,
        "a fragment replaces the loose commit at its head"
    );
    assert!(
        state.loose_commits < written,
        "the tree holds fewer loose commits than changes were written"
    );
    drop(held);
    hive.shutdown().await;

    let hive = open(&embedder).await;
    let after = hive.doc_head_state(&doc).await.unwrap();
    assert_eq!(
        (after.loose_commits, after.fragments),
        (state.loose_commits, state.fragments)
    );
    let held = hive.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    let keys = held
        .with_document_read(|doc| doc.keys(ROOT).count())
        .await
        .unwrap();
    assert_eq!(keys, written, "every change of every burst survives");
    drop(held);
    hive.shutdown().await;
}
