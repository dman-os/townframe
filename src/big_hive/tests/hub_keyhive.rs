//! The hive over real keyhive, driven only through the facade ([`BigHive`]): open, found a
//! document, get a handle, read, write, grant, revoke, shut down and open again. The Hub, the
//! Documents, the Write coordinator and the keyhive driver are the production ones, wired by
//! [`BigHive::open`]; nothing here builds or reaches a piece of them. What a peer delivers is
//! tested with two real hives, in [`rounds`](super::rounds) and [`content`](super::content).

use std::sync::Arc;

use automerge::ChangeHash;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::Kek;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::FaultyDb;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;

use super::nodes::Acting;
use super::nodes::ActingHandle;
use crate::BigHive;
use crate::Config;
use crate::DocEdit;
use crate::Embedder;
use crate::KeyUnavailable;
use crate::Seed;
use crate::coordinator::PlanError;
use crate::document::OpError;
use crate::document::Rejected;
use crate::keyhive_driver::MembershipError;
use crate::keyhive_driver::tests::world::peer;

/// The database every simulated and e2e hive stores in: the real one behind the fault injector
/// (which passes everything through until a test arms it). Under the browser's exclusion rules when
/// asked (`SQLITE_RS_WEB_RULES=1`, or [`TestEmbedder::strict`]): a site where a task holds a snapshot and
/// asks for the writer, or the reverse, then panics naming both acquisitions where on the browser it
/// would hang (`sqlite_rs::RuntimeConfig::web_rules`).
pub(crate) type TestDb = FaultyDb<Database>;

/// The name the simulated and e2e tests use for [`TestDb`].
pub(super) type Db = TestDb;

const SEED: [u8; 32] = [9; 32];

pub(super) static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: std::env::var("BIG_HIVE_COSTS_WORKERS")
            .map_or(2, |workers| workers.parse().expect("a count")), // INSTR
        ..RuntimeConfig::default()
    })
});

/// [`SQLITE`] under the browser's exclusion rules, whatever the environment says.
static SQLITE_STRICT: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        web_rules: true,
        ..RuntimeConfig::default()
    })
});

/// What an embedder's environment is: the clocks and the entropy. [`Env::real`] is the process's;
/// [`sim`](super::sim) builds one over a simulated world's.
pub(super) struct Env {
    pub(super) clock: big_automata::kit::Clock,
    pub(super) wall: crate::WallClock,
    /// A fresh generator for each draw.
    pub(super) rng: Box<dyn Fn() -> rand_chacha::ChaCha20Rng + Send + Sync>,
    pub(super) observer: crate::Observer,
}

impl Env {
    fn real() -> Self {
        subscribe_once();
        Self {
            clock: Arc::new(web_time::Instant::now),
            wall: crate::WallClock::system(),
            rng: Box::new(|| {
                use rand_chacha::rand_core::SeedableRng as _;
                rand_chacha::ChaCha20Rng::from_rng(rand08::rngs::OsRng).expect("the OS has entropy")
            }),
            observer: trace_file_observer(),
        }
    }
}

/// Install a `tracing` subscriber once per process, so the drivers' `INSTR` lines and every other
/// event the hive emits can be seen. Nothing in this crate installed one, so
/// `RUST_LOG_TEST=info,instr=info` printed nothing for an e2e run, which is precisely where the
/// flakes are.
///
/// Deliberately not `utils_rs::testing::setup_tracing_once`: that also installs a panic hook which
/// ends the process, and e2e tests assert that a planted fault is caught (`catch_unwind`).
fn subscribe_once() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // `instr` is off unless the caller names it, as the rest of the test suite does
        // (`instr=off,` first, and a later `instr=info` in `RUST_LOG_TEST` overrides it).
        let filter = format!(
            "instr=off,{}",
            std::env::var("RUST_LOG_TEST").unwrap_or_else(|_| {
                "info,keyhive_core=warn,keyhive_crypto=warn,beekem=warn,subduction_core=warn,subduction_keyhive=warn".into()
            })
        );
        use tracing_subscriber::prelude::*;
        let registry = tracing_subscriber::registry()
            .with(tracing_subscriber::EnvFilter::new(filter))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_test_writer()
                    .with_timer(tracing_subscriber::fmt::time::uptime()),
            );
        // The `Once` runs this at most once, so a failure here means something else in the
        // process already installed a global subscriber: leaving theirs in place is right.
        if let Err(already_set) = registry.try_init() {
            tracing::debug!(error = %already_set, "the e2e harness kept an existing subscriber");
        }
    });
}

/// A [`crate::Observe`] that writes every report to `BIG_HIVE_TRACE_FILE`, one line each, so the
/// semantic trace of a failed run survives the process. The simulation installs a tap of its own;
/// without one the real-transport harness observed nothing at all. Unset the variable and the
/// observer stays a no-op that formats nothing.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
struct TraceFile(std::sync::Mutex<std::fs::File>);

#[cfg(not(target_arch = "wasm32"))]
impl crate::Observe for TraceFile {
    fn observe(&self, site: &'static str, event: &dyn std::fmt::Debug) {
        use std::io::Write as _;
        // A report that cannot be written is the trace's own failure: there is nothing to fall
        // back to, and hiding it would make a missing trace look like a run with no events.
        let mut file = self.0.lock().expect("the trace file is not poisoned");
        writeln!(file, "{site} {event:?}").expect("the trace file is writable");
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn trace_file_observer() -> crate::Observer {
    let Some(path) = std::env::var_os("BIG_HIVE_TRACE_FILE") else {
        return crate::Observer::default();
    };
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap_or_else(|error| panic!("the trace file {path:?}: {error}"));
    crate::Observer::new(TraceFile(std::sync::Mutex::new(file)))
}

#[cfg(target_arch = "wasm32")]
fn trace_file_observer() -> crate::Observer {
    crate::Observer::default()
}

/// A node's storage and secrets: one database that outlives the hives opened on it, and the seeds
/// of the individuals its tests make (which a real embedder keeps in a keyring).
pub(super) struct TestEmbedder {
    db: Db,
    seeds: std::sync::Mutex<std::collections::BTreeMap<IndividualId, [u8; 32]>>,
    env: Env,
    /// Reproduce an embedder which needs a SQLite snapshot to resolve the keyring entry.
    keks_use_db: bool,
}

impl TestEmbedder {
    pub(super) async fn new() -> Arc<Self> {
        Self::on(
            SQLITE.ephemeral(&[]).expect("an ephemeral database"),
            Env::real(),
        )
        .await
    }

    /// An embedder over `db` (empty: the hive's schemas are applied here) and `env`.
    pub(super) async fn on(db: Database, env: Env) -> Arc<Self> {
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        Arc::new(Self {
            db: FaultyDb::new(db),
            seeds: Default::default(),
            env,
            keks_use_db: false,
        })
    }

    /// [`new`](Self::new) on a database that excludes as the browser's does, whatever the
    /// environment says (`RuntimeConfig::web_rules`).
    pub(super) async fn strict() -> Arc<Self> {
        Self::on(
            SQLITE_STRICT.ephemeral(&[]).expect("an ephemeral database"),
            Env::real(),
        )
        .await
    }

    pub(super) async fn strict_with_db_keks() -> Arc<Self> {
        let mut embedder = Self::strict().await;
        Arc::get_mut(&mut embedder)
            .expect("just constructed")
            .keks_use_db = true;
        embedder
    }

    /// The database the hive stored in, which no fault touches: to look at what is in the file.
    pub(super) fn database(&self) -> Database {
        self.db.inner().clone()
    }

    /// The fault injector over the database: arm a crash on a commit, ask whether it fired.
    pub(super) fn faults(&self) -> &Db {
        &self.db
    }

    /// The individual whose seed is `[seed; 32]`, which the embedder now holds.
    pub(super) fn individual(&self, seed: u8) -> IndividualId {
        let who = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32]).verifying_key(),
        )
        .expect("a signing key is a valid key");
        self.seeds.lock().unwrap().insert(who, [seed; 32]);
        who
    }

    /// Store `seed` for `who` in the embedder's keyring (as when importing a [`PrekeyBundle`]).
    pub(super) fn put_seed(&self, who: IndividualId, seed: [u8; 32]) {
        self.seeds.lock().unwrap().insert(who, seed);
    }

    /// Drop `who`'s seed from the embedder's keyring so future asks report [`KeyUnavailable`].
    pub(super) fn remove_seed(&self, who: IndividualId) {
        self.seeds.lock().unwrap().remove(&who);
    }
}

impl Embedder for TestEmbedder {
    type Db = Db;
    type Keks = Kek;
    type Rng = rand_chacha::ChaCha20Rng;

    fn db(&self) -> Db {
        self.db.clone()
    }

    fn clock(&self) -> big_automata::kit::Clock {
        Arc::clone(&self.env.clock)
    }

    fn wall(&self) -> crate::WallClock {
        self.env.wall.clone()
    }

    fn observer(&self) -> crate::Observer {
        self.env.observer.clone()
    }

    fn rng(&self) -> Self::Rng {
        (self.env.rng)()
    }

    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
        let found = self.seeds.lock().unwrap().get(&who).copied();
        futures::future::ready(found.map(Seed::new).ok_or(KeyUnavailable)).boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        async move {
            if self.keks_use_db {
                let db = self.database();
                let tx = db
                    .begin_read()
                    .await
                    .expect("the key index opens a snapshot");
                sqlite_rs::Sql::new("SELECT 1").query(&tx).await.unwrap();
                <Database as sqlite_rs::SqliteDb>::end_read(tx)
                    .await
                    .unwrap();
                if !self.seeds.lock().unwrap().contains_key(&who) {
                    return Err(KeyUnavailable);
                }
            }
            Ok(Kek::new(1, [7; 32]))
        }
        .boxed()
    }
}

/// A hive opened on `embedder` with the individual of seed `SEED` registered, acting as it.
async fn open(embedder: &Arc<TestEmbedder>) -> Acting {
    Acting::open(embedder, SEED[0]).await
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
        Err(MembershipError::Refused)
    );
    hive.shutdown().await;
}

/// The certificate reads a listing worker makes (`crate::certificates`), against what the hive
/// committed: a document supplied into a group names its issuer from either end, a member of the
/// group stands over the document through it, and the walk past a cursor sees the revocation that
/// lapses the supply, which both reads then report as conveying nothing.
#[tokio::test]
async fn certificate_reads_name_who_supplied_a_document_into_a_group_and_the_walk_sees_it_lapse() {
    use crate::certificates::Touched;
    const PAGE: usize = 1024;
    let embedder = TestEmbedder::new().await;
    let hive = open(&embedder).await;
    let me = hive.local_peer_id();
    let third = peer().await;
    hive.receive_keyhive_contact_card(&third.get_existing_contact_card().await)
        .await
        .expect("the hive takes the third party's card");
    let third: Identifier = third.id().into();
    let group = hive.create_group_with_parents(Vec::new()).await.unwrap();
    let group_id: Identifier = group.into();
    hive.add_member_to_group(third, group, Power::Read)
        .await
        .unwrap();
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let subject: Identifier = doc.into();
    let start = hive.certificates_after(0, PAGE).await;
    assert!(start.entries.len() < PAGE, "one page holds this history");
    let cursor = start.through(PAGE);
    hive.grant_doc_access(doc, group_id, Power::Read)
        .await
        .unwrap();

    let supply = |of: &[crate::certificates::Delegated]| {
        of.iter()
            .filter(|d| d.subject == subject && d.audience == group_id)
            .map(|d| (d.issuer, d.power, d.conveys))
            .collect::<Vec<_>>()
    };
    let into = hive.supplies_into(group_id).await;
    assert_eq!(
        supply(&into),
        [(me, Power::Read, Some(Power::Read))],
        "{into:?}"
    );
    let about = hive.delegations_about(&[subject]).await;
    assert_eq!(
        supply(&about[&subject]),
        supply(&into),
        "both ends name the same supply"
    );
    assert_eq!(
        hive.standing(subject, &[me, group_id, third]).await,
        [Some(Power::Admin), Some(Power::Read), Some(Power::Read)],
        "the founder administers it; the group and its member read it"
    );
    let granted = hive.certificates_after(cursor, PAGE).await;
    assert!(granted.entries.iter().all(|entry| entry.seq > cursor));
    assert!(
        granted.entries.iter().any(|entry| entry.touched
            == Touched::Delegation {
                subject,
                audience: group_id
            }),
        "the walk past the cursor sees the supply: {granted:?}"
    );

    let cursor = granted.through(PAGE);
    hive.revoke_doc_access(doc, group_id).await.unwrap();
    let revoked = hive.certificates_after(cursor, PAGE).await;
    assert!(
        revoked.entries.iter().any(|entry| matches!(
            entry.touched,
            Touched::Revocation { subject: Some(of), .. } if of == subject
        )),
        "the walk sees the revocation, naming the document: {revoked:?}"
    );
    assert!(
        supply(&hive.supplies_into(group_id).await)
            .iter()
            .all(|(_, _, conveys)| conveys.is_none()),
        "the revoked supply is still held and conveys nothing"
    );
    assert_eq!(hive.standing(subject, &[third]).await, [None]);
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
        !hive.get_doc(&unknown).await.unwrap().is_held().await,
        "a document we do not hold is an absent handle"
    );

    let doc = hive.create_doc().await.expect("the hive founds a document");
    assert_eq!(hive.doc_ids(), [doc]);
    let held = hive.get_doc(&doc).await.unwrap();
    assert_eq!(held.document_id(), doc);
    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "title", "hello")))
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
    let held = hive.get_doc(&doc).await.unwrap();
    let title = held
        .read(|doc| {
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
    let held = hive.get_doc(&doc).await.unwrap();

    let mut written = 0_i64;
    let mut tail = 0;
    let state = loop {
        held.edit(crate::DocEdit::plain(move |tx| {
            tx.put(ROOT, format!("k{written}"), written)
        }))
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
    let held = hive.get_doc(&doc).await.unwrap();
    let keys = held.read(|doc| doc.keys(ROOT).count()).await.unwrap();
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
    let held = hive.get_doc(&doc).await.unwrap();

    let rev = async |hive: &std::sync::Arc<BigHive<Db>>| {
        hive.doc_head_state(&doc).await.expect("held").tree_rev
    };
    let first = crate::tests::author_chain(&["a", "b", "c", "d", "e"]);
    let before = rev(&hive).await;
    let ingested = held.ingest(first.clone()).await.unwrap();
    // the receipt carries the heads the burst left; with no other writer they are the document's
    assert!(
        ingested
            .heads
            .contains(&first.last().expect("five changes").hash())
    );
    assert_eq!(
        ingested.heads,
        held.read(|doc| doc.get_heads()).await.unwrap(),
        "ingest answers the document's heads after the burst"
    );
    assert_eq!(
        rev(&hive).await,
        before + 1,
        "five changes, one transaction, one revision"
    );

    // a second burst is another transaction; one change is the smallest burst
    let before = rev(&hive).await;
    held.ingest(crate::tests::author_chain(&["f", "g"]))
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

    async fn keys(held: &crate::BigDocHandle<Db>) -> Vec<String> {
        held.read(|doc| {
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
    let held = hive.get_doc(&doc).await.unwrap();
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
    let held = hive.get_doc(&doc).await.unwrap();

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
    let held = hive.get_doc(&doc).await.unwrap();
    let keys = held.read(|doc| doc.keys(ROOT).count()).await.unwrap();
    assert_eq!(keys, written, "every change of every burst survives");
    drop(held);
    hive.shutdown().await;
}

// ── the write API of a handle ───────────────────────────────────────────────────────────────────

/// The base actor a cabinet-shaped embedder chooses: our node key, then 16 bytes of a hash of the
/// document's id (big_cabinet's `doc_actor`).
fn cabinet_actor(node: Identifier, doc: DocumentId) -> automerge::ActorId {
    let mut bytes = node.to_bytes().to_vec();
    bytes.extend_from_slice(&blake3::hash(&doc.to_bytes()).as_bytes()[..16]);
    automerge::ActorId::from(bytes)
}

/// The node key a change was authored under, as big_cabinet's attribution gate reads it back
/// (`doc/gate.rs` `node_key`): an actor Automerge derived to write at historical heads is
/// `magic ++ LEB128 level ++ base actor`, and the base is a 32-byte key and a 16-byte tag.
fn cabinet_node_key(actor: &automerge::ActorId) -> Option<[u8; 32]> {
    const CONCURRENCY_MAGIC: [u8; 4] = [0x13, 0xb2, 0x23, 0x09];
    let bytes = actor.to_bytes();
    let base = match bytes.strip_prefix(CONCURRENCY_MAGIC.as_slice()) {
        None => bytes,
        Some(rest) => {
            let level = rest.iter().position(|byte| byte & 0x80 == 0)?;
            &rest[level + 1..]
        }
    };
    let (key, tag) = base.split_at_checked(32)?;
    (tag.len() == 16).then(|| key.try_into().unwrap())
}

/// A hive whose documents are evicted almost at once, writing under cabinet-shaped actors, and a
/// handle on a document it is an admin of.
async fn evicting_admin(embedder: &Arc<TestEmbedder>) -> (Acting, DocumentId, ActingHandle) {
    let mut config = Config::default();
    config.hub.document.machine.idle_ttl = std::time::Duration::from_millis(5);
    config.hub.hub.interest_grace = std::time::Duration::from_millis(5);
    config.actor_base = Some(crate::facade::ActorBase::new(|who, doc| {
        cabinet_actor(who.into(), doc)
    }));
    let hive = Acting::open_with(embedder, SEED[0], config).await;
    let doc = hive.create_doc().await.expect("the hive founds a document");
    let held = hive.get_doc(&doc).await.unwrap();
    (hive, doc, held)
}

/// The actor and the commit message of every change of the document, oldest first.
async fn authors(held: &crate::BigDocHandle<Db>) -> Vec<(automerge::ActorId, Option<String>)> {
    held.read(|doc| {
        doc.get_changes(&[])
            .iter()
            .map(|change| {
                (
                    change.actor_id().clone(),
                    change.message().map(str::to_owned),
                )
            })
            .collect()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_document_is_written_under_its_embedders_actor_across_evictions_and_at_heads() {
    let embedder = TestEmbedder::new().await;
    let (hive, doc, held) = evicting_admin(&embedder).await;
    let us = hive.local_peer_id();
    let base = cabinet_actor(us, doc);

    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "a", "1")))
        .await
        .unwrap();
    drop(held);
    hive.until_evicted().await;

    // the machine that hydrates again writes under the same actor, and continues its sequence
    let held = hive.get_doc(&doc).await.unwrap();
    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "b", "2")))
        .await
        .unwrap();
    let after_first = held
        .read(|doc| doc.get_changes(&[])[0].hash())
        .await
        .unwrap();
    drop(held);
    hive.until_evicted().await;

    // a write at the first change's heads is a branch, under an actor Automerge derived from ours
    let held = hive.get_doc(&doc).await.unwrap();
    held.edit(DocEdit::plain(|tx| tx.put(ROOT, "c", "3")).at(vec![after_first]))
        .await
        .expect("heads the document holds");

    let actors: Vec<_> = authors(&held)
        .await
        .into_iter()
        .map(|(actor, _)| actor)
        .collect();
    assert_eq!(actors.len(), 3);
    assert_eq!(actors[0], base);
    assert_eq!(
        actors[1], base,
        "an evicted and reloaded document reuses its actor"
    );
    assert_ne!(actors[2], base);
    for actor in &actors {
        assert_eq!(
            cabinet_node_key(actor),
            Some(us.to_bytes()),
            "the node key is read back from {actor}"
        );
    }
    drop(held);
    hive.shutdown().await;
}

#[tokio::test]
async fn a_write_at_heads_keeps_its_commit_message_and_unheld_heads_are_refused() {
    let embedder = TestEmbedder::new().await;
    let (hive, doc, held) = evicting_admin(&embedder).await;

    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "a", "1")))
        .await
        .unwrap();
    let first = held.read(|doc| doc.get_heads()).await.unwrap();
    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "b", "2")))
        .await
        .unwrap();
    held.edit(
        DocEdit::plain(|tx| tx.put(ROOT, "c", "3"))
            .at(first.clone())
            .commit_with(CommitOptions::default().with_message("branch")),
    )
    .await
    .unwrap();

    let messages: Vec<_> = authors(&held)
        .await
        .into_iter()
        .map(|(_, message)| message)
        .collect();
    assert_eq!(messages, [None, None, Some("branch".to_owned())]);
    assert_eq!(
        assert_branch(&held, &first).await,
        2,
        "the branch lands beside the second write"
    );

    let unheld = ChangeHash([0xee; 32]);
    let refused = held
        .edit(DocEdit::plain(|tx| tx.put(ROOT, "d", "4")).at(vec![unheld]))
        .await
        .expect_err("unheld heads");
    let PlanError::Refused { why, .. } = refused else {
        panic!("{refused:?}")
    };
    assert_eq!(why, Rejected::UnknownHeads(vec![unheld]));

    // nothing was lost to the refusal, and a machine that hydrates again from storage still has
    // the branch, its message and its dependencies: they survived encryption and decryption
    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "e", "5")))
        .await
        .unwrap();
    drop(held);
    hive.until_evicted().await;
    let held = hive.get_doc(&doc).await.unwrap();
    assert_branch(&held, &first).await;
    drop(held);
    hive.shutdown().await;
}

/// The change committed with the message "branch" is found by it, as crash recovery finds a
/// change, and depends on `first` and on nothing else. Answers how many heads the document has.
async fn assert_branch(held: &crate::BigDocHandle<Db>, first: &[ChangeHash]) -> usize {
    let (heads, deps) = held
        .read(|doc| {
            let branch = doc
                .get_changes(&[])
                .into_iter()
                .find(|change| change.message().is_some_and(|m| m == "branch"))
                .expect("found by its message");
            (doc.get_heads().len(), branch.deps().to_vec())
        })
        .await
        .unwrap();
    assert_eq!(deps, first, "the branch is built on the heads it named");
    heads
}

/// A failure of the caller's own.
#[derive(Debug, PartialEq, Eq)]
struct Overdrawn(u32);

#[tokio::test]
async fn a_typed_failure_comes_back_as_the_callers_own_type_and_leaves_nothing() {
    let embedder = TestEmbedder::new().await;
    let (hive, _, held) = evicting_admin(&embedder).await;

    let failed = held
        .edit(DocEdit::<(), Overdrawn>::new(|tx| {
            tx.put(ROOT, "half", "written")?;
            Err(OpError::Typed(Overdrawn(7)))
        }))
        .await
        .expect_err("the closure refuses");
    let PlanError::Refused {
        why: Rejected::Aborted(Overdrawn(7)),
        ..
    } = failed
    else {
        panic!("{failed:?}")
    };
    assert!(
        authors(&held).await.is_empty(),
        "the transaction rolled back"
    );

    // an automerge error is a failure of the write, not of the caller's type, and the document writes on
    let bad = held
        .edit(crate::DocEdit::plain(|tx| tx.insert(ROOT, 0, 1_i64)))
        .await
        .expect_err("an insert into a map");
    assert!(
        matches!(
            bad,
            PlanError::Refused {
                why: Rejected::Op(_),
                ..
            }
        ),
        "{bad:?}"
    );
    held.edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "k", "v")))
        .await
        .unwrap();
    drop(held);
    hive.shutdown().await;
}
