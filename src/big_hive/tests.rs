//! End-to-end tests of the drivers: real Document and Write coordinator machines, driven by their
//! real drivers, over real SQLite stores (the executor's four), with the real keyhive driver as
//! the Keyhive boundary ([`World::real`], the default) or, for a test that needs a fault real
//! keyhive cannot produce on demand, the [`FakeCipher`] (a comment on the test names the fault).
//! The machines' own laws are tested in their modules; what is tested here is what the drivers
//! add: translation into signed commits and frontier rows, one transaction for a plan, the
//! failure paths (a commit that fails, a stale epoch, a cancelled call) and the driver laws.
//!
//! # The harness
//!
//! [`World`] is one hive's database with:
//!
//! - the production [`SqliteBackend`](crate::backend::SqliteBackend) behind [`Faulty`], which can decline or
//!   half-run a commit and hold a read until the test releases it;
//! - the cipher: the keyhive driver ([`real::Keyhive`], which founds the test documents as the
//!   node) or [`FakeCipher`], a [`Cipher`](crate::cipher::Cipher) whose ciphertext is the change's
//!   bytes masked, which reports the document's real key epoch, can withhold a document's keys, and
//!   can let a membership change land between an encryption and its commit. Either is wrapped in
//!   [`Watched`], which notes what it was asked;
//! - the Write coordinator's loop, a registry of running Document loops, and a stand-in for the
//!   Hub that answers `NeedsActor` and records each document's last status.
//!
//! The loops run on a single-threaded tokio runtime ([`local`]). A loop that panics fails the
//! test it belongs to, because every call a test waits on is then dropped unanswered.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use automerge::ActorId;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use big_automata::kit::Clock;
use big_automata_rpc_core::Rev;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::symmetric_key::SymmetricKey;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;
use subduction_core::storage::traits::Storage;
use subduction_crypto::signer::memory::MemorySigner;
use subduction_crypto::verified_meta::VerifiedMeta;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::backend::Backend;
use crate::backend::CommitFailed;
use crate::backend::Read;
use crate::backend::Seen;
use crate::backend::SqliteBackend;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Ref;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::coordinator;
use crate::coordinator::DocId;
use crate::coordinator::driver::CoordinatorHandle;
use crate::coordinator::driver::Documents;
use crate::document::ActorOf;
use crate::document::Draft;
use crate::document::Edit;
use crate::document::Outcome;
use crate::document::ReadOp;
use crate::document::Start;
use crate::document::driver::DocumentHandle;
use crate::document::driver::Input;
use crate::executor::Fault;
use crate::executor::KeyhiveRows;
use crate::executor::Trap;
use crate::executor::Verdict;
use crate::executor::suite::Rig;
use crate::executor::suite::cgka_chain;
use crate::executor::suite::committed;
use crate::executor::suite::content_key;
use crate::executor::suite::doc_key;
use crate::executor::suite::doc_obj;
use crate::executor::suite::fixture_individual;
use crate::executor::suite::fresh_db;
use crate::executor::suite::frontier_obj;
use crate::executor::suite::group;
use crate::executor::suite::plan;
use crate::executor::suite::tree;
use crate::hub::Report;
use crate::hub::Status;
use crate::translate;
use crate::translate::Directory;
use crate::translate::DocNames;
use crate::translate::Translator;
use crate::translate::Write;

mod authors;
mod content;
pub(crate) mod costs;
mod ephemeral;
mod fragments;
pub(crate) mod hub_driver;
mod hub_keyhive;
mod laws;
mod multi_individual;

mod nodes;
pub(crate) use nodes::registration_gate;

mod plans;

mod real;
pub(crate) use real::Watched;
pub(crate) use real::commit_remote;

mod rounds;
mod test2;
mod two_hives;
mod write_api;
mod write_equiv;
mod writes;

/// What a write or a read closure returns: the value it put or found.
pub(crate) type Out = Option<String>;

pub(crate) type TestHive =
    SqliteBackend<Database, CountLeadingZeroBytes, (), MemorySigner, TestDirectory>;

/// The seed of the node's signer, so a test can name its verifying key.
pub(crate) const SIGNER_SEED: [u8; 32] = [42; 32];

/// Run `future` on a single-threaded runtime, with the local task set the loops spawn onto.
pub(crate) fn local<T>(future: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime builds");
    tokio::task::LocalSet::new().block_on(&runtime, future)
}

pub(crate) fn put(key: &'static str, value: &'static str) -> Edit<Out> {
    Edit::new(move |tx| {
        tx.put(ROOT, key, value)?;
        Ok(Some(value.to_owned()))
    })
}

pub(crate) fn get(key: &'static str) -> ReadOp<Out> {
    Box::new(move |doc| {
        doc.get(ROOT, key)
            .expect("a read of a key")
            .map(|(value, _)| value.as_str().expect("a string value").to_owned())
    })
}

/// A change a node made on a document of its own: one `key = val` put on a fresh document.
pub(crate) fn made_change(key: &'static str, val: &'static str) -> automerge::Change {
    let mut other = automerge::Automerge::new();
    other
        .transact::<_, _, automerge::AutomergeError>(|tx| {
            tx.put(ROOT, key, val)?;
            Ok(())
        })
        .expect("an author writes");
    other.get_last_local_change().expect("it wrote").clone()
}

/// Chained changes an external author made on a document of their own, one per key, each
/// depending on the one before, in the order they were made.
pub(crate) fn author_chain(keys: &[&'static str]) -> Vec<automerge::Change> {
    let mut author = automerge::Automerge::new();
    keys.iter()
        .map(|key| {
            author
                .transact::<_, _, automerge::AutomergeError>(|tx| {
                    tx.put(ROOT, *key, "v")?;
                    Ok(())
                })
                .expect("an author writes");
            author.get_last_local_change().expect("it wrote").clone()
        })
        .collect()
}

/// The hub's name for test document `doc` is `doc` itself. Its keyhive document is the test's own
/// stand-in, unless the test runs on a real keyhive and says which document of it `doc` is.
#[derive(Default, Clone)]
pub(crate) struct TestDirectory {
    keyhive: BTreeMap<u8, DocumentId>,
}

impl TestDirectory {
    /// A directory whose test documents are the given documents of a real keyhive.
    pub(crate) fn of(docs: impl IntoIterator<Item = (u8, DocumentId)>) -> Self {
        Self {
            keyhive: docs.into_iter().collect(),
        }
    }
}

impl Directory for TestDirectory {
    fn names(&self, doc: DocId) -> DocNames {
        let doc = u8::try_from(doc).expect("a test document is a byte");
        DocNames {
            tree: tree(doc),
            keyhive: self
                .keyhive
                .get(&doc)
                .copied()
                .unwrap_or_else(|| doc_key(doc)),
            frontier: frontier_obj(doc),
            object: doc_obj(doc),
        }
    }

    fn document_of(&self, tree_id: SedimentreeId) -> Option<DocumentId> {
        self.doc_of(tree_id).map(|doc| self.names(doc).keyhive)
    }

    fn doc_of(&self, tree_id: SedimentreeId) -> Option<DocId> {
        // `tree(doc)` is `doc + 1` repeated, so 255 is not a test document
        (0..u8::MAX)
            .find(|doc| tree(*doc) == tree_id)
            .map(DocId::from)
    }
}

/// How the next commit goes wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fail {
    /// The backend declines and writes nothing.
    Before,
    /// The plan lands and the backend then reports failure: a commit whose fate nobody learned.
    After,
}

/// The real backend, made to fail on demand and to hold a read.
pub(crate) struct Faulty {
    inner: TestHive,
    failures: Mutex<VecDeque<Fail>>,
    gate: Mutex<Option<futures::channel::oneshot::Receiver<()>>>,
    pub reads: AtomicUsize,
    pub commits: AtomicUsize,
    /// A held read was dropped before it was released: it was cancelled.
    pub cancelled: Arc<Notify>,
    /// The Hub driver's saved feed cursor, as the last save left it.
    pub cursor: watch::Sender<Rev>,
    /// Reads in progress now and the most that ever were at once, which a read stretched by
    /// [`Faulty::dawdle`] makes visible.
    reading: AtomicUsize,
    pub most_reading: AtomicUsize,
    dawdle: Mutex<Option<std::time::Duration>>,
    /// The one turn the Hub's reads share, when a test of law 9 of the driver skeleton installed
    /// it ([`Faulty::one_turn`]).
    pub(crate) turn: Mutex<
        Option<(
            big_automata::kit::calls::turn::OneTurn,
            watch::Receiver<bool>,
        )>,
    >,
}

impl Faulty {
    /// The production backend over `rig`'s stores, which it shares (so a change another rig of the
    /// database commits moves this backend's change feed), and the faults it traps.
    pub(crate) fn over(
        db: &Database,
        rig: &Rig<Database>,
        directory: TestDirectory,
    ) -> (Arc<Self>, mpsc::Receiver<Fault>) {
        let hive_rig = rig.sharing();
        let (trap, faults) = Trap::new();
        let backend = Arc::new(Self {
            inner: SqliteBackend::new(
                db.clone(),
                hive_rig.exec,
                hive_rig.trees,
                hive_rig.parts,
                Translator::new(
                    Arc::new(|who| {
                        assert_eq!(who, fixture_individual(), "the test signs as its fixture");
                        MemorySigner::from_bytes(&SIGNER_SEED)
                    }),
                    directory,
                ),
                trap,
            ),
            failures: Mutex::default(),
            gate: Mutex::default(),
            reads: AtomicUsize::new(0),
            commits: AtomicUsize::new(0),
            cancelled: Arc::new(Notify::new()),
            cursor: watch::Sender::new(0),
            reading: AtomicUsize::new(0),
            most_reading: AtomicUsize::new(0),
            dawdle: Mutex::default(),
            turn: Mutex::default(),
        });
        (backend, faults)
    }

    /// From now on the Hub's feed reads and its frontier reads share one turn, which a feed read
    /// holds until the returned sender opens the gate (and, with the gate open, across the polls
    /// it takes to finish): the fixture of law 9 of the driver skeleton.
    pub(crate) fn one_turn(
        &self,
    ) -> (big_automata::kit::calls::turn::OneTurn, watch::Sender<bool>) {
        let turn = big_automata::kit::calls::turn::OneTurn::default();
        let (open, gate) = watch::channel(false);
        *self.turn.lock().unwrap() = Some((turn.clone(), gate));
        (turn, open)
    }

    /// Every read from now on takes `how_long` longer, so reads of different documents overlap.
    pub(crate) fn dawdle(&self, how_long: std::time::Duration) {
        *self.dawdle.lock().unwrap() = Some(how_long);
    }

    pub(crate) fn fail_next(&self, how: Fail) {
        self.failures.lock().unwrap().push_back(how);
    }

    /// The next read waits for the returned sender; dropping the read first is a cancellation.
    pub(crate) fn hold_next_read(&self) -> futures::channel::oneshot::Sender<()> {
        let (release, gate) = futures::channel::oneshot::channel();
        *self.gate.lock().unwrap() = Some(gate);
        release
    }
}

/// Wakes `cancelled` if dropped before it is disarmed.
struct CancelGuard<'a> {
    cancelled: &'a Notify,
    armed: bool,
}

impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.cancelled.notify_one();
        }
    }
}

impl Backend for Faulty {
    type Trees = <TestHive as Backend>::Trees;

    fn trees(&self) -> Self::Trees {
        self.inner.trees()
    }

    async fn frontiers(&self, docs: &[DocId]) -> Vec<crate::backend::Published> {
        self.inner.frontiers(docs).await
    }

    async fn epochs(&self, docs: &[DocId]) -> Vec<crate::document::Epoch> {
        self.inner.epochs(docs).await
    }

    async fn tree_rev(&self, doc: DocId) -> Rev {
        self.inner.tree_rev(doc).await
    }

    async fn align_heads(&self, docs: &[DocId]) {
        self.inner.align_heads(docs).await;
    }

    async fn tree_heads(&self, doc: DocId) -> Vec<(CommitId, Vec<u8>)> {
        self.inner.tree_heads(doc).await
    }

    async fn rejudge_covering(&self, docs: &[DocId]) {
        self.inner.rejudge_covering(docs).await;
    }

    async fn load_cursor(&self) -> Rev {
        self.inner.load_cursor().await
    }

    async fn save_cursor(&self, rev: Rev) {
        self.inner.save_cursor(rev).await;
        self.cursor.send_modify(|saved| *saved = (*saved).max(rev));
    }

    async fn read(&self, doc: DocId, seen: Arc<Seen>) -> Read {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let mut guard = CancelGuard {
                cancelled: &self.cancelled,
                armed: true,
            };
            gate.await.expect("the test releases a held read");
            guard.armed = false;
        }
        let now = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_reading.fetch_max(now, Ordering::SeqCst);
        let dawdle = *self.dawdle.lock().unwrap();
        if let Some(how_long) = dawdle {
            tokio::time::sleep(how_long).await;
        }
        let read = self.inner.read(doc, seen).await;
        self.reading.fetch_sub(1, Ordering::SeqCst);
        read
    }

    async fn retracted(&self, doc: DocId, seen: Arc<Seen>) -> bool {
        self.inner.retracted(doc, seen).await
    }

    async fn record_content_heads(&self, doc: DocId, heads: Vec<automerge::ChangeHash>) {
        self.inner.record_content_heads(doc, heads).await;
    }

    async fn commit(
        &self,
        writes: Vec<Write>,
        rows: Option<crate::executor::Rows>,
    ) -> Result<Verdict, CommitFailed> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        let fail = self.failures.lock().unwrap().pop_front();
        match fail {
            None => self.inner.commit(writes, rows).await,
            Some(Fail::Before) => Err(CommitFailed),
            Some(Fail::After) => {
                self.inner.commit(writes, rows).await?;
                Err(CommitFailed)
            }
        }
    }
}

/// A [`Cipher`] that masks the change's bytes and holds the caller to the contract the real
/// one (the keyhive driver's `Handle`) enforces or relies on, which [`crate::cipher`]'s module
/// docs list. It reports the document's real key epoch, so the executor's validation is the real
/// one, and it reads the keys a commit stored from the keyhive store the executor wrote them to.
///
/// What the real cipher refuses, this refuses the same way ([`Refused`]): an encryption naming a
/// predecessor whose key is not held. What the real one relies on its callers for, this panics
/// on: a malformed change, a head or parents that are not the change's own, a settle of a token
/// that is not outstanding (never prepared, or already settled), an apply before the commit
/// landed ([`audit`](Self::audit)), a sealed item whose id is not its plaintext's. The
/// conformance suite (`keyhive_driver::tests::conformance`) runs both against the same scenarios.
pub(crate) struct FakeCipher {
    rig: Arc<Rig<Database>>,
    next_token: AtomicUsize,
    /// What strictness tracks: the preparations not yet settled and the keys held.
    strict: Mutex<Strict>,
    /// Documents whose content has no key.
    pub withheld: Mutex<BTreeSet<DocId>>,
    /// Single commits whose key has not arrived, whatever their document.
    pub withheld_commits: Mutex<BTreeSet<CommitId>>,
    /// Documents whose standing this instance lost (keyhive: a revocation was ingested): a write
    /// is refused, whatever it names.
    pub revoked: Mutex<BTreeSet<DocId>>,
    /// Documents this instance holds no definition of (keyhive has never been sent a membership
    /// that makes the node a member): it refuses to open or write anything of them.
    pub unknown: Mutex<BTreeSet<DocId>>,
    /// Documents due a checkpoint (the fake has no CGKA graph to ask).
    pub due: Mutex<BTreeSet<DocId>>,
    /// Documents whose next preparation is followed by a membership change before it is
    /// returned, so the epoch it reports is stale by the time it commits.
    bump: Mutex<VecDeque<DocId>>,
}

/// A preparation that was answered and not settled.
struct Outstanding {
    doc: DocId,
    /// The heads of the batch, in order.
    heads: Vec<CommitId>,
    /// Whether it carries a rotation of this member's leaf.
    rotates: bool,
    /// The document's membership changes when it was prepared.
    membership: u64,
    /// The store held CGKA operations this instance's memory did not when it was prepared (a
    /// landed rotation that was never applied): its rotation is concurrent with them.
    behind: bool,
}

#[derive(Default)]
struct Strict {
    /// The preparations that were answered and not settled.
    outstanding: BTreeMap<u64, Outstanding>,
    /// Documents whose current CGKA root secret this instance holds, so that a write need not
    /// rotate its leaf. A write rotates when the document is not here, and an apply of that
    /// rotation puts it here; a membership change blanks the tree above the changed leaf, so the
    /// document leaves (keyhive: "rotate whenever we cannot derive the root secret").
    fresh: BTreeSet<DocId>,
    /// How many membership changes each document has had, so an apply knows whether one came
    /// between its preparation and now.
    membership: BTreeMap<DocId, u64>,
    /// Tokens that were settled, so a second settle is told from a token never issued.
    settled: BTreeSet<u64>,
    /// The content keys this instance holds in memory: those of applied preparations and of
    /// content it opened. A key a commit stored is held too (see [`FakeCipher::holds`]).
    keys: BTreeSet<(DocId, CommitId)>,
    /// Content whose key an item that opened listed, and that no batch has held yet (contract
    /// 10a): it opens when it arrives.
    listed: BTreeSet<(DocId, CommitId)>,
    /// Content that opened through a key learned from a descendant: it opens on its own from then
    /// on, a reload included (contract 10a). Never content the cipher wrote (contract 9).
    learned: BTreeSet<(DocId, CommitId)>,
    /// Preparations settled as applied whose commit has not been seen in the store yet.
    unverified: Vec<(DocId, CommitId)>,
    /// Rotating preparations settled as dropped, whose document keyhive reads again from the rows
    /// (contract 7, 9a). Whether the commit landed is read from the store at the next async call,
    /// which is when the reload would have made the root secret derivable again.
    reloads: Vec<Reload>,
    /// How many CGKA operations this instance's memory holds of each document, by the store's
    /// count: it falls behind the store when a commit lands whose preparation is not applied, and
    /// catches up when the document is read again from the rows.
    memory: BTreeMap<DocId, u64>,
    /// Documents read again from the rows because an apply was refused after a membership change.
    resync: BTreeSet<DocId>,
}

/// A rotating preparation that was dropped: keyhive reads its document again from the rows, which
/// hold its rotation if its commit landed.
struct Reload {
    doc: DocId,
    token: u64,
    /// The document's membership changes when the preparation was made.
    membership: u64,
    /// See [`Outstanding::behind`].
    behind: bool,
}

pub(crate) const MASK: u8 = 0x5a;
pub(crate) const MAGIC: &[u8] = b"FAKE";
/// The prefix of a blob a preparation made, followed by its token: two preparations of one
/// change are two ciphertexts, as they are in keyhive.
const PREPARED: &[u8] = b"FAKT";

impl FakeCipher {
    pub(crate) fn new(rig: Arc<Rig<Database>>) -> Self {
        Self {
            rig,
            next_token: AtomicUsize::new(0),
            strict: Mutex::default(),
            withheld: Mutex::default(),
            withheld_commits: Mutex::default(),
            revoked: Mutex::default(),
            unknown: Mutex::default(),
            due: Mutex::default(),
            bump: Mutex::default(),
        }
    }

    pub(crate) fn bump_epoch_after_next_encryption(&self, doc: DocId) {
        self.bump.lock().unwrap().push_back(doc);
    }

    /// A blob's preparation (none for one built by hand) and its masked body.
    fn split(blob: &[u8]) -> Option<(Option<u64>, &[u8])> {
        if let Some(body) = blob.strip_prefix(MAGIC) {
            return Some((None, body));
        }
        let (token, body) = blob.strip_prefix(PREPARED)?.split_first_chunk::<8>()?;
        Some((Some(u64::from_le_bytes(*token)), body))
    }

    /// A membership change of `doc`: the next operation of its CGKA history, as a plan of its own.
    pub(crate) async fn membership_change(&self, doc: u8) {
        let before = self.rig.epoch(doc).await;
        {
            let mut strict = self.strict.lock().unwrap();
            let doc = DocId::from(doc);
            strict.fresh.remove(&doc);
            *strict.membership.entry(doc).or_default() += 1;
            // the change runs on memory, which holds one operation more
            *strict.memory.entry(doc).or_insert(before) += 1;
        }
        let mut change = plan(vec![]).await;
        change
            .keyhive_of(crate::executor::suite::fixture_individual())
            .cgka_ops = vec![(doc_key(doc), cgka_chain(doc, self.rig.epoch(doc).await + 1))];
        committed(self.rig.exec.execute(change).await.unwrap());
    }

    /// Panic if a preparation was settled as applied whose commit never landed. Keyhive applies a
    /// preparation only after the commit that carries its content key, so the key must be in the
    /// store by the time of the settle; `settle` cannot read the store (it never blocks), so
    /// this is checked at the next call that is async, and by the tests that settle last.
    pub(crate) async fn audit(&self) {
        let unverified = std::mem::take(&mut self.strict.lock().unwrap().unverified);
        for (doc, head) in unverified {
            assert!(
                self.stored(doc, head).await,
                "a preparation is applied only after its commit landed"
            );
        }
        // The documents keyhive read again from the rows: a dropped rotation whose commit landed is
        // in them, with its secret, so the root secret is derivable again unless a membership
        // change came between (contract 7, 9a). Two landed rotations of one document that were
        // made without each other (each was prepared before the other was applied) are concurrent
        // updates by one member, which conflict at the root: the next write rotates again.
        let (reloads, resync) = {
            let mut strict = self.strict.lock().unwrap();
            (
                std::mem::take(&mut strict.reloads),
                std::mem::take(&mut strict.resync),
            )
        };
        let mut read_again = resync;
        for Reload {
            doc,
            token,
            membership,
            behind,
        } in reloads
        {
            read_again.insert(doc);
            if self.landed(doc, token).await {
                let mut strict = self.strict.lock().unwrap();
                if behind {
                    strict.fresh.remove(&doc);
                } else if strict.membership.get(&doc).copied().unwrap_or(0) == membership {
                    strict.fresh.insert(doc);
                }
            }
        }
        for doc in read_again {
            let epoch = self
                .rig
                .epoch(u8::try_from(doc).expect("a test document is a byte"))
                .await;
            self.strict.lock().unwrap().memory.insert(doc, epoch);
        }
    }

    /// Whether this instance holds the key of `doc`'s content `head`: in memory, or stored by a
    /// commit that landed (which keyhive reads back when a write names it as a predecessor).
    async fn holds(&self, doc: DocId, head: CommitId) -> bool {
        if self.strict.lock().unwrap().keys.contains(&(doc, head)) {
            return true;
        }
        self.stored(doc, head).await
    }

    /// The content key preparation `token` stores, which tells its commit from another's of the same
    /// content.
    fn marker(token: u64) -> Ref {
        let mut marker = [0xEE; 32];
        marker[..8].copy_from_slice(&token.to_le_bytes());
        marker
    }

    /// Whether the commit of preparation `token` landed: the marker row it carries is stored. (Two
    /// preparations of one change share every other row, and both can land.)
    async fn landed(&self, doc: DocId, token: u64) -> bool {
        self.stored_key(doc, &Self::marker(token)).await.is_some()
    }

    async fn stored(&self, doc: DocId, head: CommitId) -> bool {
        self.stored_key(doc, head.as_bytes()).await.is_some()
    }

    /// The content key a commit that landed stored under `content_ref`.
    async fn stored_key(&self, doc: DocId, content_ref: &Ref) -> Option<SymmetricKey> {
        let byte = u8::try_from(doc).expect("a test document is a byte");
        let reader = self.rig.db.begin_read().await.unwrap();
        let key = self
            .rig
            .keyhive
            .session(&reader)
            .get_cached_content_key(doc_key(byte), content_ref)
            .await
            .unwrap();
        <Database as sqlite_rs::SqliteDb>::end_read(reader)
            .await
            .unwrap();
        key
    }

    /// The caller's side of the contract: `bytes` is one automerge change in chunk form, `head`
    /// is its hash and `parents` are its dependencies.
    fn check_plain(head: CommitId, parents: &BTreeSet<CommitId>, bytes: &[u8]) {
        if bytes == crate::cipher::CHECKPOINT {
            // a checkpoint is no change: its id is a hash of the group's epoch and what it
            // covers, with the prefix that keeps it at depth zero
            assert!(
                head.as_bytes().starts_with(b"ckpt"),
                "a checkpoint's id has its prefix"
            );
            return;
        }
        let mut change = automerge::Change::from_bytes(bytes.to_vec())
            .expect("the bytes are exactly one automerge change");
        assert_eq!(
            CommitId::new(change.hash().0),
            head,
            "the head is the change's hash"
        );
        let deps: BTreeSet<_> = change
            .deps()
            .iter()
            .map(|dep| CommitId::new(dep.0))
            .collect();
        assert_eq!(parents, &deps, "the parents are the change's deps");
        assert_eq!(
            change.bytes().as_ref(),
            bytes,
            "the bytes are the change's chunk form (compressed over 256 bytes)"
        );
    }
}

impl Cipher for FakeCipher {
    async fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<Prepared, Refused> {
        self.audit().await;
        assert_eq!(
            by,
            fixture_individual(),
            "the test documents are views of the fixture individual, which is who writes them"
        );
        assert!(!plains.is_empty(), "a batch has a change");
        if self.revoked.lock().unwrap().contains(&doc)
            || self.unknown.lock().unwrap().contains(&doc)
        {
            return Err(Refused);
        }
        let byte = u8::try_from(doc).expect("a test document is a byte");
        // keyhive finds each predecessor's key among the earlier items of the batch and those it
        // holds, and refuses otherwise
        let mut batch: BTreeSet<CommitId> = BTreeSet::new();
        for plain in &plains {
            Self::check_plain(plain.head, &plain.parents, &plain.bytes);
            for parent in &plain.parents {
                if !batch.contains(parent) && !self.holds(doc, *parent).await {
                    return Err(Refused);
                }
            }
            batch.insert(plain.head);
        }
        let epoch = self.rig.epoch(byte).await;
        let (rotates, membership, behind) = {
            let mut strict = self.strict.lock().unwrap();
            let held = *strict.memory.entry(doc).or_insert(epoch);
            (
                !strict.fresh.contains(&doc),
                strict.membership.get(&doc).copied().unwrap_or(0),
                epoch > held,
            )
        };
        let token = self.next_token.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        let bump = {
            let mut bump = self.bump.lock().unwrap();
            if bump.front() == Some(&doc) {
                bump.pop_front();
                true
            } else {
                false
            }
        };
        if bump {
            self.membership_change(byte).await;
        }
        self.strict.lock().unwrap().outstanding.insert(
            token,
            Outstanding {
                doc,
                heads: plains.iter().map(|plain| plain.head).collect(),
                rotates,
                membership,
                behind,
            },
        );
        let ciphertexts = plains
            .iter()
            .map(|plain| {
                let mut ciphertext = PREPARED.to_vec();
                ciphertext.extend(token.to_le_bytes());
                ciphertext.extend(plain.bytes.iter().map(|byte| byte ^ MASK));
                ciphertext
            })
            .collect();
        let mut rows = KeyhiveRows {
            content_keys: plains
                .iter()
                .map(|plain| {
                    let content_ref: Ref = *plain.head.as_bytes();
                    (doc_key(byte), content_ref, content_key(byte, 1))
                })
                .collect(),
            ..KeyhiveRows::default()
        };
        // names this preparation's commit among the rows, so a reload can tell whether it landed
        rows.content_keys
            .push((doc_key(byte), Self::marker(token), content_key(byte, 1)));
        if rotates {
            // the write rotates this member's leaf, which is the next operation of the CGKA
            // history, and moves the epoch when the commit lands
            rows.cgka_ops = vec![(doc_key(byte), cgka_chain(byte, epoch + 1))];
        }
        // never all zero, as the real hash of a PCS update is not
        let mut pcs_update_hash = [0xA5; 32];
        pcs_update_hash[..8].copy_from_slice(&epoch.to_le_bytes());
        // the bundle is masked as a commit's change is: opening it is the same call
        let fragments = plains
            .iter()
            .map(|plain| {
                plain.fragment.as_ref().map(|bundle| {
                    let mut blob = MAGIC.to_vec();
                    blob.extend(bundle.iter().map(|byte| byte ^ MASK));
                    blob
                })
            })
            .collect();
        Ok(Prepared {
            token,
            ciphertexts,
            epoch,
            pcs_update_hashes: vec![pcs_update_hash; plains.len()],
            rows,
            fragments,
        })
    }

    fn settle(&self, token: u64, applied: bool) {
        {
            let mut strict = self.strict.lock().unwrap();
            let Some(Outstanding {
                doc,
                heads,
                rotates,
                membership,
                behind,
            }) = strict.outstanding.remove(&token)
            else {
                if strict.settled.contains(&token) {
                    panic!("a preparation is settled once, after its answer");
                }
                panic!("settling a preparation that is held");
            };
            strict.settled.insert(token);
            if applied {
                strict.keys.extend(heads.iter().map(|head| (doc, *head)));
                // the rotation is in memory now; it holds the root secret unless a membership
                // change blanked the tree since it was prepared, in which case the apply is
                // refused and the document is read again from the rows (contract 9a): the
                // content opens, but the rotation is concurrent with the change, so the next
                // write rotates again
                if rotates && strict.membership.get(&doc).copied().unwrap_or(0) == membership {
                    strict.fresh.insert(doc);
                    *strict.memory.entry(doc).or_default() += 1;
                } else if rotates {
                    strict.resync.insert(doc);
                }
                strict
                    .unverified
                    .extend(heads.iter().map(|head| (doc, *head)));
            } else if rotates {
                // dropped, whether or not its commit landed: the document is read again from the
                // rows (contract 7)
                strict.reloads.push(Reload {
                    doc,
                    token,
                    membership,
                    behind,
                });
            }
        }
    }

    async fn commit_plan(
        &self,
        _op: &crate::cipher::PlanOp,
        _entries: crate::cipher::PlanEntries,
        _rows: Option<crate::executor::Rows>,
    ) -> Result<crate::executor::Executed, crate::keyhive_driver::PlanStop> {
        unimplemented!("a plan with a founding runs on the real keyhive")
    }

    /// Due when a test says so ([`FakeCipher::due`]): the fake has no CGKA graph for the rule to
    /// read. It covers every head it is given.
    async fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(CommitId, Vec<u8>)>,
    ) -> Result<Option<(IndividualId, Plain)>, Refused> {
        if !self.due.lock().unwrap().contains(&doc) {
            return Ok(None);
        }
        let covered: BTreeSet<CommitId> = heads.into_iter().map(|(head, _)| head).collect();
        let epoch = BTreeSet::from([[doc as u8; 32]]);
        Ok(Some((
            fixture_individual(),
            crate::cipher::checkpoint_of(&epoch, covered),
        )))
    }

    async fn decrypt(&self, doc: DocId, sealed: Vec<Sealed>) -> Result<Vec<Opened>, Refused> {
        self.audit().await;
        if self.unknown.lock().unwrap().contains(&doc) {
            return Err(Refused);
        }
        let withheld = self.withheld.lock().unwrap().contains(&doc);
        let withheld_commits = self.withheld_commits.lock().unwrap().clone();
        // a blob the cipher did not make is ciphertext keyhive rejects, before anything is opened
        let mut bodies = Vec::with_capacity(sealed.len());
        for item in &sealed {
            let Some((prepared, body)) = Self::split(&item.blob) else {
                return Err(Refused);
            };
            bodies.push((prepared, body));
        }
        // a write's rotation is a CGKA operation this instance holds only once the preparation
        // is applied; until then keyhive cannot derive the root secret the content was encrypted
        // under, even once the commit that carries it landed
        let mut closed: Vec<bool> = sealed
            .iter()
            .zip(&bodies)
            .map(|(item, (prepared, _))| {
                let rotation_pending = prepared.is_some_and(|token| {
                    let strict = self.strict.lock().unwrap();
                    strict
                        .outstanding
                        .get(&token)
                        .is_some_and(|held| held.rotates)
                });
                withheld || rotation_pending || withheld_commits.contains(&item.head)
            })
            .collect();
        // contract 10a: a closed item opens through an item that opens and lists it as a parent,
        // whatever the order of the batch (a document that has no key has nothing open to start
        // from), or through one an earlier batch opened and listed it
        let by_cgka = closed.clone();
        for (at, item) in sealed.iter().enumerate() {
            // (a key learned and kept opens the content on its own, even after a reload)
            let mut strict = self.strict.lock().unwrap();
            if closed[at]
                && !withheld
                && (strict.learned.contains(&(doc, item.head))
                    || strict.listed.remove(&(doc, item.head)))
            {
                closed[at] = false;
            }
        }
        loop {
            let mut opens = Vec::new();
            for (at, item) in sealed.iter().enumerate() {
                if closed[at]
                    && sealed.iter().zip(&closed).any(|(other, other_closed)| {
                        !other_closed && other.parents.contains(&item.head)
                    })
                {
                    opens.push(at);
                }
            }
            if opens.is_empty() {
                break;
            }
            for at in opens {
                closed[at] = false;
            }
        }
        // what the items that opened list, outside the batch and without a key of ours, waits
        // for the content to arrive
        {
            let heads: BTreeSet<CommitId> = sealed.iter().map(|item| item.head).collect();
            let mut strict = self.strict.lock().unwrap();
            // the ones that opened through a listing, not the group's key, are learned
            for ((item, closed), by_cgka) in sealed.iter().zip(&closed).zip(&by_cgka) {
                if *by_cgka && !closed {
                    strict.learned.insert((doc, item.head));
                }
            }
            for (item, closed) in sealed.iter().zip(&closed) {
                if *closed {
                    continue;
                }
                for parent in &item.parents {
                    if !heads.contains(parent) && !strict.keys.contains(&(doc, *parent)) {
                        strict.listed.insert((doc, *parent));
                    }
                }
            }
        }
        let mut opened = Vec::with_capacity(sealed.len());
        for ((item, (_, body)), closed) in sealed.iter().zip(bodies).zip(closed) {
            if closed {
                opened.push(Opened::NoKey);
                continue;
            }
            let plaintext: Vec<u8> = body.iter().map(|byte| byte ^ MASK).collect();
            if item.kind == Kind::Commit {
                // keyhive keeps the key it opened with under the content reference the blob names,
                // which is the commit id by the sender's convention; the plaintext may be anything
                // (a peer can encrypt garbage), so it is not checked
                self.strict.lock().unwrap().keys.insert((doc, item.head));
            }
            opened.push(Opened::Plain(plaintext));
        }
        Ok(opened)
    }
}

/// The running Document loops, as the coordinator reaches them and the Hub stand-in answers them.
#[derive(Default)]
pub(crate) struct Registry {
    docs: Mutex<BTreeMap<DocId, DocumentHandle<Out>>>,
}

impl Registry {
    fn get(&self, doc: DocId) -> DocumentHandle<Out> {
        self.docs
            .lock()
            .unwrap()
            .get(&doc)
            .expect("the document has a running loop")
            .clone()
    }
}

impl Documents<Out> for Registry {
    fn send(&self, doc: DocId, input: Input<Out>) {
        self.get(doc).send(input);
    }
}

/// The hive's loops and stand-ins around one [`Cipher`]: the fake one, unless a test brings its own
/// ([`World::with`]) or runs on the real keyhive ([`World::real`], which is the default for a
/// test that needs no injected fault).
pub(crate) struct World<C = Watched<FakeCipher>> {
    pub db: Database,
    /// For reading the stores and making membership changes; the hive has executor of its own.
    pub rig: Arc<Rig<Database>>,
    pub backend: Arc<Faulty>,
    pub cipher: Arc<C>,
    pub coordinator: CoordinatorHandle<Out>,
    registry: Arc<Registry>,
    reports: async_channel::Sender<(DocId, u64, Report)>,
    pub statuses: watch::Receiver<BTreeMap<DocId, Status>>,
    faults: mpsc::Receiver<Fault>,
    loops: Vec<JoinHandle<()>>,
    docs: BTreeMap<DocId, JoinHandle<()>>,
    generation: u64,
    /// The real keyhive under the hive, when the test runs on it.
    keyhive: Option<real::Keyhive>,
}

fn clock() -> Clock {
    Arc::new(web_time::Instant::now)
}

impl World {
    pub(crate) async fn new() -> Self {
        let db = fresh_db().await;
        let rig = Arc::new(Rig::authored(db.clone()).await);
        let cipher = Arc::new(Watched::new(FakeCipher::new(Arc::clone(&rig))));
        Self::with(db, rig, cipher, TestDirectory::default()).await
    }

    /// The verifying key the node's commits are signed by.
    pub(crate) fn signer_key() -> ed25519_dalek::VerifyingKey {
        MemorySigner::from_bytes(&SIGNER_SEED).verifying_key()
    }

    /// Wind the hive down and check what every test owes: every loop ended without a panic, no
    /// storage fault was trapped, and every encryption was settled exactly once. Every handle the
    /// test made must be dropped first.
    pub(crate) async fn finish(self) {
        let cipher = self.finish_loops().await;
        cipher.audit().await;
        cipher.assert_settled();
    }
}

impl<C: Cipher + 'static> World<C> {
    /// A hive whose Documents and Write coordinator use `cipher`, over the database `db` that
    /// `rig` reads.
    pub(crate) async fn with(
        db: Database,
        rig: Arc<Rig<Database>>,
        cipher: Arc<C>,
        directory: TestDirectory,
    ) -> Self {
        let (backend, faults) = Faulty::over(&db, &rig, directory);
        let registry = Arc::new(Registry::default());
        let (coordinator, coordinator_loop) = CoordinatorHandle::start(
            coordinator::Config::default(),
            clock(),
            Arc::clone(&backend),
            Arc::clone(&cipher),
            Arc::clone(&registry),
        );
        let (reports, hub_inbox) = async_channel::unbounded();
        let (status_tx, statuses) = watch::channel(BTreeMap::new());
        let hub = {
            let registry = Arc::clone(&registry);
            async move {
                while let Ok((doc, _generation, report)) = hub_inbox.recv().await {
                    match report {
                        Report::Status(status) => {
                            status_tx.send_modify(|all| {
                                all.insert(doc, status);
                            });
                        }
                        Report::NeedsActor { call, .. } => {
                            registry.get(doc).send(Input::ActorAssigned {
                                call,
                                actor: ActorId::random(),
                            })
                        }
                        Report::Stopped => {
                            registry.docs.lock().unwrap().remove(&doc);
                        }
                        Report::Evictable | Report::StopRefused => {}
                    }
                }
            }
        };
        Self {
            db,
            rig,
            backend,
            cipher,
            coordinator,
            registry,
            reports,
            statuses,
            faults,
            loops: vec![
                tokio::task::spawn_local(coordinator_loop),
                tokio::task::spawn_local(hub),
            ],
            docs: BTreeMap::new(),
            generation: 0,
            keyhive: None,
        }
    }

    /// Start the loop of document `doc` (a byte, which is also its hub id) the way the Hub does
    /// when it executes `StartDocument`: from what storage says now.
    pub(crate) async fn start(&mut self, doc: u8) -> DocumentHandle<Out> {
        self.start_with(doc, true).await
    }

    /// [`start`](Self::start), with `heads` saying whether the document is in the heads scope:
    /// a document out of it applies content and publishes no frontier.
    pub(crate) async fn start_with(&mut self, doc: u8, heads: bool) -> DocumentHandle<Out> {
        let known_rev = self
            .rig
            .feed()
            .await
            .get(&tree(doc))
            .copied()
            .unwrap_or_default();
        let (frontier_rev, frontier_epoch) = self
            .rig
            .frontier(doc)
            .await
            .map_or((0, 0), |(frontier, _)| (frontier.rev, frontier.epoch));
        let epoch = self.rig.epoch(doc).await;
        // the document's own object is in the group, which its frontier joins
        let mut join = plan(vec![]).await;
        join.parts.add = vec![(doc_obj(doc), group())];
        committed(self.rig.exec.execute(join).await.unwrap());
        self.generation += 1;
        let (handle, document_loop) = DocumentHandle::start(
            crate::document::driver::Config {
                machine: crate::document::Config {
                    // These tests count the commits a write leaves, so no change is a fragment
                    // boundary: a hash with a leading zero byte (about one change in 256, and not
                    // one a test can choose) would be stored as a fragment instead of a commit.
                    // Fragments have tests of their own (`hub_keyhive`, the machine's simulation).
                    depth: |_| sedimentree_core::depth::Depth(0),
                    ..crate::document::Config::default()
                },
                ..crate::document::driver::Config::default()
            },
            clock(),
            DocId::from(doc),
            Start {
                generation: self.generation,
                // each writer's own actor, the same every time it is asked for
                actors: {
                    let actors = Mutex::new(BTreeMap::new());
                    ActorOf::new(move |by| {
                        actors
                            .lock()
                            .unwrap()
                            .entry(by)
                            .or_insert_with(ActorId::random)
                            .clone()
                    })
                },
                readable: true,
                heads,
                known_rev,
                frontier_rev,
                epoch,
                frontier_epoch,
            },
            Arc::clone(&self.backend),
            Arc::clone(&self.cipher),
            self.coordinator.clone(),
            self.reports.clone(),
        );
        self.registry
            .docs
            .lock()
            .unwrap()
            .insert(DocId::from(doc), handle.clone());
        self.docs
            .insert(DocId::from(doc), tokio::task::spawn_local(document_loop));
        handle
    }

    /// Stop the document's loop the way the Hub does, once nothing holds it, and wait for it to
    /// end. A machine that is not evictable yet (a frontier is being published, content is being
    /// caught up) refuses, and is asked again, as the Hub asks again on the refusal's status.
    pub(crate) async fn stop(&mut self, doc: u8, handle: DocumentHandle<Out>) {
        let mut ended = self
            .docs
            .remove(&DocId::from(doc))
            .expect("the document runs");
        loop {
            if ended.is_finished() {
                ended.await.expect("the document loop ended cleanly");
                break;
            }
            handle.send(Input::Stop);
            tokio::select! {
                biased;
                ended = &mut ended => {
                    ended.expect("the document loop ended cleanly");
                    break;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
            }
        }
        drop(handle);
    }

    /// Wait until the document has taken in `consumed` notices and has nothing left to catch up
    /// on, as its status reports.
    pub(crate) async fn caught_up(&self, doc: u8, consumed: u64) {
        self.statuses
            .clone()
            .wait_for(|all| {
                all.get(&DocId::from(doc))
                    .is_some_and(|status| status.consumed >= consumed && !status.catching_up)
            })
            .await
            .expect("the Hub stand-in outlives the test");
    }

    pub(crate) async fn tree_rev(&self, doc: u8) -> Rev {
        self.rig
            .feed()
            .await
            .get(&tree(doc))
            .copied()
            .unwrap_or_default()
    }

    /// The loose commits stored for document `doc`.
    pub(crate) async fn commits(&self, doc: u8) -> Vec<VerifiedMeta<LooseCommit>> {
        Storage::<Sendable>::load_loose_commits(&self.rig.trees, tree(doc))
            .await
            .expect("the tree's commits load")
    }

    /// The fragments stored for document `doc`.
    pub(crate) async fn fragments(
        &self,
        doc: u8,
    ) -> Vec<VerifiedMeta<sedimentree_core::fragment::Fragment>> {
        Storage::<Sendable>::load_fragments(&self.rig.trees, tree(doc))
            .await
            .expect("the tree's fragments load")
    }

    /// The stored tree of `doc` is the minimized sedimentree of the change DAG of `changes` with
    /// the fragments that are stored:
    ///
    /// - every stored fragment is an automerge fragment of the DAG (its head is a change of a
    ///   boundary depth, and its boundary is the fragment automerge computes for that head), so
    ///   none covers a set the history does not;
    /// - the stored loose commits are exactly the commits of the DAG that minimization leaves
    ///   uncovered by those fragments, each named by its change's hash and parented by the
    ///   change's dependencies, and nothing else; and no stored fragment is dominated by another.
    ///
    /// Which boundary changes have a fragment is the writer's (a peer's boundary commits arrive
    /// with or without one), so this does not say a fragment must exist.
    pub(crate) async fn assert_tree_is_the_minimized_dag(
        &self,
        doc: u8,
        changes: &[automerge::Change],
    ) {
        use sedimentree_core::blob::Blob;
        use sedimentree_core::blob::BlobMeta;
        use sedimentree_core::depth::DepthMetric;
        use sedimentree_core::sedimentree::Sedimentree;

        let replay = {
            let mut replay = automerge::Automerge::new();
            replay
                .apply_changes(changes.to_vec())
                .expect("the history applies");
            replay
        };
        let stored_fragments = self.fragments(doc).await;
        for fragment in &stored_fragments {
            let head = fragment.payload().head();
            assert!(
                CountLeadingZeroBytes.to_depth(head).is_boundary(),
                "doc {doc}: a fragment's head is a boundary change"
            );
            let want = replay
                .get_fragment(automerge::ChangeHash(*head.as_bytes()))
                .expect("a fragment's head is a change of the document");
            let boundary: BTreeSet<CommitId> = want
                .boundary
                .iter()
                .map(|hash| CommitId::new(hash.0))
                .collect();
            assert_eq!(
                fragment.payload().boundary(),
                &boundary,
                "doc {doc}: a stored fragment has the boundary automerge gives its head"
            );
        }
        let blob = BlobMeta::new(&Blob::new(Vec::new()));
        let loose: Vec<LooseCommit> = changes
            .iter()
            .map(|change| {
                LooseCommit::new(
                    tree(doc),
                    CommitId::new(change.hash().0),
                    change
                        .deps()
                        .iter()
                        .map(|dep| CommitId::new(dep.0))
                        .collect(),
                    blob,
                )
                .expect("a change has few enough dependencies")
            })
            .collect();
        let mut expected = Sedimentree::new(
            stored_fragments
                .iter()
                .map(|fragment| fragment.payload().clone())
                .collect(),
            loose,
        );
        expected.minimize_in_place(&CountLeadingZeroBytes);
        let want_commits: BTreeMap<CommitId, BTreeSet<CommitId>> = expected
            .loose_commits()
            .map(|commit| (commit.head(), commit.parents().clone()))
            .collect();
        let want_fragments: BTreeSet<CommitId> = expected
            .fragments()
            .map(|fragment| fragment.head())
            .collect();
        // (a checkpoint is no change of the DAG: the driver commits one when a member cannot
        // derive a head's epoch, which a generated membership change can bring about)
        let stored: BTreeMap<CommitId, BTreeSet<CommitId>> = self
            .commits(doc)
            .await
            .iter()
            .filter(|commit| !commit.payload().head().as_bytes().starts_with(b"ckpt"))
            .map(|commit| (commit.payload().head(), commit.payload().parents().clone()))
            .collect();
        assert_eq!(
            stored, want_commits,
            "doc {doc}: the stored commits are the DAG's, less what the stored fragments cover"
        );
        assert_eq!(
            stored_fragments
                .iter()
                .map(|fragment| fragment.payload().head())
                .collect::<BTreeSet<_>>(),
            want_fragments,
            "doc {doc}: the stored fragments are minimal"
        );
    }

    /// The published frontier of `doc`: its heads, the revision it reflects and its parts.
    pub(crate) async fn frontier(
        &self,
        doc: u8,
    ) -> Option<(
        Vec<automerge::ChangeHash>,
        Rev,
        BTreeSet<big_automata_rpc_core::PartKey>,
    )> {
        self.rig
            .frontier(doc)
            .await
            .map(|(frontier, parts)| (frontier.heads, frontier.rev, parts))
    }

    /// Wind the loops down and check that every loop ended without a panic and that no storage
    /// fault was trapped. Every handle the test made must be dropped first. Answers the cipher,
    /// which the caller may owe checks of its own.
    pub(crate) async fn finish_loops(mut self) -> Arc<C> {
        drop(self.reports);
        self.registry.docs.lock().unwrap().clear();
        drop(self.coordinator);
        for (_, document_loop) in std::mem::take(&mut self.docs) {
            document_loop.await.expect("a document loop ended cleanly");
        }
        for other in self.loops {
            other.await.expect("a loop ended cleanly");
        }
        assert!(
            self.faults.try_recv().is_err(),
            "a storage fault was trapped"
        );
        self.cipher
    }
}

/// A founding plan's writes go through the backend's own translator and executor, as in the
/// facade; the fault injection of [`Faulty`] does not reach them.
impl crate::keyhive_driver::Founder<Database> for Faulty {
    fn write<'a>(
        &'a self,
        tx: &'a mut big_automata_sqlite::SqlitePartTx<Database>,
        writes: Vec<crate::translate::Write>,
        rows: Option<crate::executor::Rows>,
    ) -> futures::future::BoxFuture<'a, Result<crate::keyhive_driver::Written, crate::executor::Stop>>
    {
        self.inner.write(tx, writes, rows)
    }

    fn committed(
        &self,
        written: crate::keyhive_driver::Written,
        parts_rev: Option<Rev>,
    ) -> crate::executor::Executed {
        self.inner.committed(written, parts_rev)
    }
}
