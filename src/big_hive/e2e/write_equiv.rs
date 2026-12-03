//! The two write paths, run against each other.
//!
//! The hive has one write protocol (make the change on the live document, encrypt, commit once,
//! apply) and two implementations of it. [`HubHandle::submit`] sends a plan of one document to the
//! Document machine's own pipeline, and a plan of several documents to the Write coordinator
//! (ADR 064, Review notes). Nothing in either machine says the two stay equal when one is edited,
//! so this suite does: every generated scenario is run twice over the real Hub, Documents,
//! coordinator, SQLite stores and a strict fake cipher, once as the Hub routes it and once with n = 1
//! forced through the coordinator ([`HubHandle::through_coordinator`], test-only), and the two
//! runs must be indistinguishable to an observer.
//!
//! # What is compared
//!
//! Per run ([`Trace`]): each submit's answer (the output, or the [`PlanError`]); what a live read
//! sees after every step (including keys of writes that failed, which must read nothing); the
//! notifications of each document, in order; the stored history of each document, read after a
//! restart (its changes, its content and its heads); the published frontier's heads; the number
//! of commits the backend ran; and the row count of every table that does not hold the sedimentree
//! (whose loose commits and fragments depend on the hashes, which depend on a random actor).
//! What is not compared: change hashes (so heads are compared by number), the answers of reads that
//! raced a write in a wave (either side of the write is a correct answer; the oracle bounds
//! them), and the order of a wave's changes (the wave's submits are concurrent).
//!
//! # The oracle
//!
//! [`check`] replays the scenario against a model (per document, the committed content and
//! changes) and says what each run must have shown: an answer is exact for every step (the
//! faults are deterministic, so what each does to a write is known), a failed write leaves nothing,
//! a read that raced a write is the state before or after it and never anything in between, a read
//! issued while the keyhive is locked waits for the commit, local writes land in the order of their
//! steps, and the frontier and the last notification name the heads the stored document has. The
//! oracle runs on each of the two runs, so the paths are also each checked alone.
//!
//! # Differences that are real
//!
//! - **A parked document.** A single write waits for keys that have not arrived, which a plan
//!   cannot (it holds other documents) and so refuses ([`Rejected::Parked`]):
//!   `parked_write_waits_alone_and_a_plan_of_one_refuses`. The scenarios do not park documents,
//!   because there the paths are meant to differ.
//! - **Batching.** The module docs of the Document machine speak of batching a burst. What it
//!   batches is the changes of one ingest, which the coordinator also commits as one batch of the
//!   document; the suite shows the commit counts of a burst equal. Two writes submitted to one
//!   document are two commits in both paths.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;

use automerge::AutomergeError;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;
use proptest::prelude::*;
use sedimentree_core::depth::Depth;

use super::hub_driver::HubWorld;
use super::hub_driver::TestCatalog;
use super::hub_driver::entry;
use super::*;
use crate::coordinator::Answer;
use crate::coordinator::PlanError;
use crate::document::Config as MachineConfig;
use crate::document::OpError;
use crate::document::Plant;
use crate::document::Rejected;
use crate::document::Work;
use crate::executor::suite::dump;
use crate::hub::driver::Config;
use crate::hub::driver::HubHandle;

const DOCS: u8 = 3;

type Hub = HubHandle<Out, u8, u8>;

// -- the scenario ------------------------------------------------------------------------------

/// One submit (or read) of a wave. The step number `s` and the position `i` in the wave name its
/// keys, values and commit message, so nothing two writes of a wave make collides.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    /// A put of a key of its own.
    Write { doc: u8 },
    /// A put of the document's one shared key, which later steps overwrite.
    Overwrite { doc: u8 },
    /// A closure that puts a key and then fails, with a failure of its own type or automerge's.
    Failing { doc: u8, typed: bool },
    /// The changes of an external author (one to three, the same ones whenever `id` recurs, so a
    /// second ingest is a duplicate and changes nothing).
    Burst { doc: u8, id: u8, len: u8 },
    /// One put in each of two documents.
    Plan { a: u8, b: u8 },
    /// A read of what some op of the wave writes (or the shared key).
    Read { doc: u8, of: u8 },
}

/// What goes wrong in a step of one write. Each is deterministic: which write it hits is not
/// left to a race.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The backend declines the commit and writes nothing.
    CommitFailsBefore,
    /// The commit lands and the backend then reports failure.
    CommitFailsAfter,
    /// A membership change lands between the encryption and the commit, once.
    StaleOnce,
    /// ... on every encryption of the write, past the retry limit.
    StaleForever,
    /// The keyhive refuses to encrypt for the document.
    Denied,
    /// The keyhive is locked (an operation holds it) while the write is encrypting, and a read of
    /// the document is issued then.
    Locked,
    /// As [`Fault::Locked`], and the commit then fails.
    LockedThenCommitFails,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    /// Ops submitted together.
    Wave(Vec<Op>),
    /// One write with a fault.
    Faulted(Fault, Op),
}

fn doc_of(op: &Op) -> u8 {
    match op {
        Op::Write { doc }
        | Op::Overwrite { doc }
        | Op::Failing { doc, .. }
        | Op::Burst { doc, .. }
        | Op::Read { doc, .. } => *doc,
        Op::Plan { a, .. } => *a,
    }
}

/// What an op puts, as `(document, key, value, message)`, if it commits.
fn puts(op: &Op, s: usize, i: usize) -> Vec<(u8, String, String, String)> {
    let message = format!("w{s}.{i}");
    let value = format!("v{s}_{i}");
    match op {
        Op::Write { doc } => vec![(*doc, format!("u{s}_{i}"), value, message)],
        Op::Overwrite { doc } => vec![(*doc, format!("s{doc}"), value, message)],
        Op::Plan { a, b } => vec![
            (*a, format!("u{s}_{i}"), value.clone(), message.clone()),
            (*b, format!("u{s}_{i}"), value, message),
        ],
        Op::Burst { doc, id, len } => (0..*len)
            .map(|j| {
                (
                    *doc,
                    format!("b{id}_{j}"),
                    "v".to_owned(),
                    format!("b{id}.{j}"),
                )
            })
            .collect(),
        Op::Failing { .. } | Op::Read { .. } => vec![],
    }
}

/// The keys an op touches whether or not it commits: what a probe must show as written or empty.
fn touches(op: &Op, s: usize, i: usize) -> Vec<(u8, String)> {
    match op {
        Op::Failing { doc, .. } => vec![(*doc, format!("x{s}_{i}"))],
        Op::Read { .. } => vec![],
        _ => puts(op, s, i)
            .into_iter()
            .map(|(doc, key, ..)| (doc, key))
            .collect(),
    }
}

/// The key and document a read of a wave reads: a key the op it names writes in its document,
/// otherwise the document's shared key.
fn read_target(wave: &[Op], doc: u8, of: u8, s: usize) -> (u8, String) {
    let i = usize::from(of) % wave.len();
    let named = touches(&wave[i], s, i)
        .into_iter()
        .find(|(touched, _)| *touched == doc);
    named.unwrap_or_else(|| (doc, format!("s{doc}")))
}

fn normalized(steps: Vec<Step>) -> Vec<Step> {
    let fixed = |op: Op| match op {
        Op::Plan { a, b } if a == b => Op::Plan {
            a,
            b: (b + 1) % DOCS,
        },
        other => other,
    };
    steps
        .into_iter()
        .map(|step| match step {
            Step::Wave(ops) => {
                let mut shared = BTreeSet::new();
                Step::Wave(
                    ops.into_iter()
                        .map(|op| match fixed(op) {
                            // one overwrite of a shared key per document and wave: two would leave
                            // the final value to a race
                            Op::Overwrite { doc } if !shared.insert(doc) => Op::Write { doc },
                            other => other,
                        })
                        .collect(),
                )
            }
            Step::Faulted(fault, op) => {
                let op = match fixed(op) {
                    // a lock is waited for at the cipher, which a duplicate burst never reaches
                    Op::Burst { doc, .. }
                        if matches!(fault, Fault::Locked | Fault::LockedThenCommitFails) =>
                    {
                        Op::Write { doc }
                    }
                    other => other,
                };
                Step::Faulted(fault, op)
            }
        })
        .collect()
}

fn doc_strategy() -> impl Strategy<Value = u8> {
    0..DOCS
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => doc_strategy().prop_map(|doc| Op::Write { doc }),
        2 => doc_strategy().prop_map(|doc| Op::Overwrite { doc }),
        2 => (doc_strategy(), any::<bool>()).prop_map(|(doc, typed)| Op::Failing { doc, typed }),
        2 => (doc_strategy(), 0..3u8, 1..=3u8).prop_map(|(doc, id, len)| Op::Burst { doc, id, len }),
        2 => (doc_strategy(), doc_strategy()).prop_map(|(a, b)| Op::Plan { a, b }),
        3 => (doc_strategy(), any::<u8>()).prop_map(|(doc, of)| Op::Read { doc, of }),
    ]
}

fn faulted_op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => doc_strategy().prop_map(|doc| Op::Write { doc }),
        1 => doc_strategy().prop_map(|doc| Op::Overwrite { doc }),
        2 => (doc_strategy(), 0..3u8, 1..=3u8).prop_map(|(doc, id, len)| Op::Burst { doc, id, len }),
        2 => (doc_strategy(), doc_strategy()).prop_map(|(a, b)| Op::Plan { a, b }),
    ]
}

fn fault_strategy() -> impl Strategy<Value = Fault> {
    prop_oneof![
        Just(Fault::CommitFailsBefore),
        Just(Fault::CommitFailsAfter),
        Just(Fault::StaleOnce),
        Just(Fault::StaleForever),
        Just(Fault::Denied),
        Just(Fault::Locked),
        Just(Fault::LockedThenCommitFails),
    ]
}

fn scenario_strategy() -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        5 => proptest::collection::vec(op_strategy(), 1..6).prop_map(Step::Wave),
        4 => (fault_strategy(), faulted_op_strategy()).prop_map(|(fault, op)| Step::Faulted(fault, op)),
    ];
    proptest::collection::vec(step, 1..7).prop_map(normalized)
}

// -- the world ---------------------------------------------------------------------------------

/// The fake cipher, with the two ways a keyhive can refuse to answer: locked (an operation holds
/// it, so an encryption waits) and denying a document.
///
/// This whole file stays on the fake: its scenarios are generated faults (a stale epoch at a
/// chosen write, a held lock, a forced denial, a commit that fails or half lands, withheld keys)
/// that real keyhive cannot produce on demand, and the property compares the two write routes
/// under them.
struct Gated {
    inner: Watched<FakeCipher>,
    locked: watch::Sender<bool>,
    denied: Mutex<BTreeSet<DocId>>,
    /// How many encryptions have reached the lock and wait on it.
    waiting: AtomicUsize,
}

impl Cipher for Gated {
    async fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<Prepared, Refused> {
        let mut open = self.locked.subscribe();
        self.waiting.fetch_add(1, Ordering::SeqCst);
        open.wait_for(|locked| !*locked)
            .await
            .expect("the cipher outlives its callers");
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        if self.denied.lock().unwrap().contains(&doc) {
            return Err(Refused);
        }
        self.inner.prepare_encrypt(doc, by, plains).await
    }

    fn settle(&self, token: u64, applied: bool) {
        self.inner.settle(token, applied);
    }

    async fn commit_plan(
        &self,
        op: &crate::cipher::PlanOp,
        entries: crate::cipher::PlanEntries,
        rows: Option<crate::executor::Rows>,
    ) -> Result<crate::executor::Executed, crate::keyhive_driver::PlanStop> {
        self.inner.commit_plan(op, entries, rows).await
    }

    async fn decrypt(&self, doc: DocId, sealed: Vec<Sealed>) -> Result<Vec<Opened>, Refused> {
        self.inner.decrypt(doc, sealed).await
    }

    async fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(sedimentree_core::loose_commit::id::CommitId, Vec<u8>)>,
    ) -> Result<Option<(IndividualId, Plain)>, Refused> {
        self.inner.checkpoint(doc, heads).await
    }
}

type World = HubWorld<Gated>;

fn hub_config(plant: Option<Plant>) -> Config {
    let mut config = Config::default();
    config.document.machine = MachineConfig {
        // a boundary change would be stored as a fragment instead of a commit, and which change is
        // one is up to the hash (see `World::start`)
        depth: |_| Depth(0),
        plant,
        ..MachineConfig::default()
    };
    config
}

async fn world_on(db: Database, rig: Arc<Rig<Database>>, plant: Option<Plant>) -> World {
    let config = hub_config(plant);
    let cipher = Arc::new(Gated {
        inner: Watched::new(FakeCipher::new(Arc::clone(&rig))),
        locked: watch::Sender::new(false),
        denied: Mutex::default(),
        waiting: AtomicUsize::new(0),
    });
    let world = HubWorld::with(
        db,
        rig,
        config,
        cipher,
        Arc::new(TestCatalog::default()),
        TestDirectory::default(),
    )
    .await;
    for doc in 0..DOCS {
        world.enroll(doc).await;
    }
    world
}

// -- what a run shows --------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct StepTrace {
    /// Each op's answer, as text (`-` for a read).
    answers: Vec<String>,
    /// What each read of the wave saw, by op position.
    reads: Vec<Option<Option<String>>>,
    /// What a live read sees of every key touched so far, after the step.
    probe: Vec<(u8, String, Option<String>)>,
    /// For a locked step: whether the read issued under the lock was still waiting, and what it
    /// saw once the lock was released.
    locked: Option<(bool, Option<String>)>,
}

/// A document's stored history, read after a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Stored {
    /// The messages of its changes, in the order automerge lists them.
    messages: Vec<String>,
    content: BTreeMap<String, String>,
    heads: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Trace {
    steps: Vec<StepTrace>,
    /// Per document: each notification's origin and the heads it carried.
    notified: BTreeMap<u8, Vec<(String, BTreeSet<String>)>>,
    stored: BTreeMap<u8, Stored>,
    /// Per document: the heads of the published frontier.
    frontier: BTreeMap<u8, Option<BTreeSet<String>>>,
    /// Rows per table, the sedimentree's aside.
    tables: BTreeMap<String, usize>,
    commit_calls: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Route {
    /// As the Hub routes it today: n = 1 to the Document machine.
    AsRouted,
    /// n = 1 through the Write coordinator.
    ThroughCoordinator,
}

fn edit(key: String, value: String, message: String) -> Edit<Out> {
    Edit::new(move |tx| {
        tx.put(ROOT, key.as_str(), value.as_str())?;
        Ok(Some(value))
    })
    .commit_with(CommitOptions::default().with_message(message))
}

fn failing(key: String, message: String, typed: bool) -> Edit<Out> {
    Edit::new(move |tx| {
        tx.put(ROOT, key.as_str(), "x")?;
        if typed {
            return Err(OpError::Typed(Some("typed".to_owned())));
        }
        // a map has no index
        tx.insert(ROOT, 0, 1)?;
        Err(OpError::Typed(None))
    })
    .commit_with(CommitOptions::default().with_message(message))
}

/// The changes of external author `id`: three, each depending on the one before.
fn author(id: u8) -> Vec<automerge::Change> {
    let mut author = automerge::Automerge::new();
    (0..3)
        .map(|j| {
            author
                .transact_with::<_, _, AutomergeError, _>(
                    |_| CommitOptions::default().with_message(format!("b{id}.{j}")),
                    |tx| {
                        tx.put(ROOT, format!("b{id}_{j}"), "v")?;
                        Ok(())
                    },
                )
                .expect("an author writes");
            author.get_last_local_change().expect("it wrote").clone()
        })
        .collect()
}

fn work(
    op: &Op,
    s: usize,
    i: usize,
    authors: &mut BTreeMap<u8, Vec<automerge::Change>>,
) -> Vec<coordinator::Entry<Out>> {
    let one = |doc: u8, key: String, value: String, message: String| {
        entry(DocId::from(doc), Work::Op(edit(key, value, message)))
    };
    match op {
        Op::Write { .. } | Op::Overwrite { .. } | Op::Plan { .. } => puts(op, s, i)
            .into_iter()
            .map(|(doc, key, value, message)| one(doc, key, value, message))
            .collect(),
        Op::Failing { doc, typed } => vec![entry(
            DocId::from(*doc),
            Work::Op(failing(format!("x{s}_{i}"), format!("w{s}.{i}"), *typed)),
        )],
        Op::Burst { doc, id, len } => {
            let chain = authors.entry(*id).or_insert_with(|| author(*id));
            vec![entry(
                DocId::from(*doc),
                Work::Changes(chain[..usize::from(*len)].to_vec()),
            )]
        }
        Op::Read { .. } => unreachable!("a read is not a write"),
    }
}

fn read_op(key: String) -> ReadOp<Out> {
    Box::new(move |doc| {
        doc.get(ROOT, key.as_str())
            .expect("a read of a key")
            .map(|(value, _)| value.as_str().expect("a string value").to_owned())
    })
}

/// Every key of a document, its changes' messages and its heads, in a form that crosses the
/// read closure's `Out`.
fn summary(doc: &automerge::Automerge) -> Out {
    let content: BTreeMap<String, String> = doc
        .keys(ROOT)
        .map(|key| {
            let value = doc.get(ROOT, &key).unwrap().unwrap().0;
            (key, value.into_string().expect("a string"))
        })
        .collect();
    let messages: Vec<String> = doc
        .get_changes(&[])
        .into_iter()
        .map(|change| change.message().unwrap_or_default().to_owned())
        .collect();
    let heads: BTreeSet<String> = doc.get_heads().iter().map(ToString::to_string).collect();
    Some(serde_json::to_string(&(messages, content, heads)).unwrap())
}

async fn stored_of(hub: &Hub, doc: u8) -> Stored {
    let held = hub.open(DocId::from(doc)).await.unwrap();
    let handle = held.document().open().await;
    let text = held
        .document()
        .read(handle, Box::new(summary))
        .await
        .unwrap()
        .expect("a summary");
    held.document().close(handle);
    let (messages, content, heads) = serde_json::from_str(&text).unwrap();
    Stored {
        messages,
        content,
        heads,
    }
}

/// Wait, in small steps of real time, until `condition` holds.
async fn until(condition: impl Fn() -> bool) {
    while !condition() {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// Run the scenario once, as `route` sends writes, over a fresh hive.
async fn run(steps: &[Step], route: Route, plant: Option<Plant>) -> Trace {
    let db = fresh_db().await;
    let rig = Arc::new(Rig::authored(db.clone()).await);
    let world = world_on(db.clone(), Arc::clone(&rig), plant).await;
    let hub: Hub = match route {
        Route::AsRouted => world.hub.clone(),
        Route::ThroughCoordinator => world.hub.clone().through_coordinator(),
    };

    // every document is held for the whole scenario, with a handle and a subscription
    let mut held = Vec::new();
    let mut handles = Vec::new();
    let mut listeners = Vec::new();
    for doc in 0..DOCS {
        let one = hub.open(DocId::from(doc)).await.unwrap();
        handles.push(one.document().open().await);
        listeners.push(one.document().subscribe());
        held.push(one);
    }
    let document = |doc: u8| held[usize::from(doc)].document().clone();

    let mut authors = BTreeMap::new();
    let mut touched: BTreeSet<(u8, String)> = BTreeSet::new();
    let mut traces = Vec::new();
    for (s, step) in steps.iter().enumerate() {
        let mut trace = StepTrace::default();
        let submit = |hub: &Hub, writes: Vec<coordinator::Entry<Out>>| {
            let hub = hub.clone();
            tokio::task::spawn_local(async move {
                // the heads of an answer are change hashes, which runs do not share (see above)
                let answer = hub.submit(writes).await.expect("the Hub is not draining");
                format!("{:?}", outputs_of(answer))
            })
        };
        match step {
            Step::Wave(ops) => {
                let mut tasks = Vec::new();
                for (i, op) in ops.iter().enumerate() {
                    touched.extend(touches(op, s, i));
                    if let Op::Read { doc, of } = op {
                        let (doc, key) = read_target(ops, *doc, *of, s);
                        let document = document(doc);
                        let handle = handles[usize::from(doc)];
                        tasks.push(tokio::task::spawn_local(async move {
                            let seen = document.read(handle, read_op(key)).await.unwrap();
                            (String::from("-"), Some(seen))
                        }));
                    } else {
                        let writes = work(op, s, i, &mut authors);
                        let answer = submit(&hub, writes);
                        tasks.push(tokio::task::spawn_local(async move {
                            (answer.await.unwrap(), None)
                        }));
                    }
                }
                for task in tasks {
                    let (answer, read) = task.await.unwrap();
                    trace.answers.push(answer);
                    trace.reads.push(read);
                }
            }
            Step::Faulted(fault, op) => {
                touched.extend(touches(op, s, 0));
                let doc = doc_of(op);
                let cipher = &world.cipher;
                match fault {
                    Fault::CommitFailsBefore | Fault::LockedThenCommitFails => {
                        world.backend.fail_next(Fail::Before)
                    }
                    Fault::CommitFailsAfter => world.backend.fail_next(Fail::After),
                    Fault::StaleOnce => cipher
                        .inner
                        .bump_epoch_after_next_encryption(DocId::from(doc)),
                    Fault::StaleForever => {
                        // the first encryption and each of the retries
                        for _ in 0..=3 {
                            cipher
                                .inner
                                .bump_epoch_after_next_encryption(DocId::from(doc));
                        }
                    }
                    Fault::Denied => {
                        cipher.denied.lock().unwrap().insert(DocId::from(doc));
                    }
                    Fault::Locked => {}
                }
                let locked = matches!(fault, Fault::Locked | Fault::LockedThenCommitFails);
                if locked {
                    cipher.locked.send_replace(true);
                }
                let write = submit(&hub, work(op, s, 0, &mut authors));
                if locked {
                    // the write is waiting at the lock: a read issued now is behind it
                    until(|| cipher.waiting.load(Ordering::SeqCst) > 0).await;
                    let (_, key) = touches(op, s, 0)
                        .into_iter()
                        .find(|(touched, _)| *touched == doc)
                        .expect("a write touches its document");
                    let read = {
                        let document = document(doc);
                        let handle = handles[usize::from(doc)];
                        tokio::task::spawn_local(async move {
                            document.read(handle, read_op(key)).await.unwrap()
                        })
                    };
                    // the read is queued behind the write: give the loop every chance to answer it
                    for _ in 0..200 {
                        tokio::task::yield_now().await;
                    }
                    let pending = !read.is_finished();
                    cipher.locked.send_replace(false);
                    trace.locked = Some((pending, read.await.unwrap()));
                }
                trace.answers.push(write.await.unwrap());
                trace.reads.push(None);
                // a fault that did not fire (a duplicate burst never commits or encrypts) must not
                // reach the next step
                world.backend.failures.lock().unwrap().clear();
                cipher.inner.bump.lock().unwrap().clear();
                cipher.denied.lock().unwrap().clear();
            }
        }
        for (doc, key) in &touched {
            let seen = document(*doc)
                .read(handles[usize::from(*doc)], read_op(key.clone()))
                .await
                .unwrap();
            trace.probe.push((*doc, key.clone(), seen));
        }
        traces.push(trace);
    }

    let mut notified = BTreeMap::new();
    for (doc, listener) in listeners.iter_mut().enumerate() {
        let mut seen = Vec::new();
        loop {
            match listener.try_recv() {
                Ok(note) => seen.push((
                    format!("{:?}", note.origin),
                    note.heads.iter().map(ToString::to_string).collect(),
                )),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                Err(other) => panic!("a subscriber that kept up: {other:?}"),
            }
        }
        notified.insert(doc as u8, seen);
    }
    let mut frontier = BTreeMap::new();
    for doc in 0..DOCS {
        frontier.insert(
            doc,
            rig.frontier(doc)
                .await
                .map(|(frontier, _)| frontier.heads.iter().map(ToString::to_string).collect()),
        );
    }
    let tables = dump(&db)
        .await
        .into_iter()
        // the Hub's saved feed cursor is written by a background save whenever the Hub loop gets
        // to it, so whether a row exists when the scenario ends is timing, not the write path
        .filter(|(table, _)| !table.contains("sedimentree") && table != "hub_feed_cursor")
        .map(|(table, rows)| (table, rows.len()))
        .collect();
    let commit_calls = world.backend.commits.load(Ordering::SeqCst);

    for (doc, handle) in handles.into_iter().enumerate() {
        held[doc].document().close(handle);
    }
    drop(held);
    drop(hub);
    let cipher = world.finish_loops().await;
    cipher.inner.assert_settled();
    drop(cipher);

    // the stored history is what a restart reads from the stores
    let world = world_on(db, rig, None).await;
    let mut stored = BTreeMap::new();
    for doc in 0..DOCS {
        stored.insert(doc, stored_of(&world.hub, doc).await);
    }
    world.finish_loops().await.inner.assert_settled();

    Trace {
        steps: traces,
        notified,
        stored,
        frontier,
        tables,
        commit_calls,
    }
}

// -- the oracle --------------------------------------------------------------------------------

/// What the committed state of every document should be.
#[derive(Default, Clone)]
struct Model {
    content: BTreeMap<(u8, String), String>,
    messages: BTreeMap<u8, BTreeSet<String>>,
}

impl Model {
    fn apply(&mut self, puts: &[(u8, String, String, String)]) {
        for (doc, key, value, message) in puts {
            self.content.insert((*doc, key.clone()), value.clone());
            self.messages
                .entry(*doc)
                .or_default()
                .insert(message.clone());
        }
    }

    fn holds(&self, doc: u8, message: &str) -> bool {
        self.messages
            .get(&doc)
            .is_some_and(|set| set.contains(message))
    }
}

/// An answer without the heads it names: the outputs by document, or why nothing committed.
fn outputs_of(answer: Answer<Out>) -> Result<Vec<(DocId, Option<Out>)>, PlanError<Out>> {
    answer.map(|docs| {
        docs.into_iter()
            .map(|(doc, written)| (doc, written.out))
            .collect()
    })
}

/// What an answer must be.
enum Expect {
    Exact(String),
    Prefix(String),
}

fn ok_answer(op: &Op, s: usize, i: usize) -> String {
    let answer: Result<Vec<(DocId, Option<Out>)>, PlanError<Out>> = Ok(match op {
        Op::Burst { doc, .. } => vec![(DocId::from(*doc), None)],
        _ => puts(op, s, i)
            .into_iter()
            .map(|(doc, _, value, _)| (DocId::from(doc), Some(Some(value))))
            .collect(),
    });
    format!("{answer:?}")
}

fn err_answer(error: PlanError<Out>) -> String {
    format!("{:?}", outputs_of(Answer::<Out>::Err(error)))
}

/// The answer an op gets, with no fault, and whether it committed.
fn clean(op: &Op, s: usize, i: usize) -> (Expect, bool) {
    match op {
        Op::Failing { doc, typed: true } => (
            Expect::Exact(err_answer(PlanError::Refused {
                doc: DocId::from(*doc),
                why: Rejected::Aborted(Some("typed".to_owned())),
            })),
            false,
        ),
        Op::Failing { doc, typed: false } => (
            Expect::Prefix(format!(
                "Err(Refused {{ doc: {}, why: Op(",
                DocId::from(*doc)
            )),
            false,
        ),
        _ => (Expect::Exact(ok_answer(op, s, i)), true),
    }
}

fn matches_expect(answer: &str, expect: &Expect) -> bool {
    match expect {
        Expect::Exact(text) => answer == text,
        Expect::Prefix(prefix) => answer.starts_with(prefix),
    }
}

/// Everything a run must show, given the scenario. `Err` says which law it broke.
fn check(steps: &[Step], trace: &Trace) -> Result<(), String> {
    let mut model = Model::default();
    let mut touched: BTreeSet<(u8, String)> = BTreeSet::new();
    for (s, step) in steps.iter().enumerate() {
        let seen = &trace.steps[s];
        match step {
            Step::Wave(ops) => {
                let before = model.clone();
                let mut wave_puts: Vec<(u8, String, String)> = Vec::new();
                for (i, op) in ops.iter().enumerate() {
                    touched.extend(touches(op, s, i));
                    if matches!(op, Op::Read { .. }) {
                        continue;
                    }
                    let (expect, commits) = clean(op, s, i);
                    if !matches_expect(&seen.answers[i], &expect) {
                        return Err(format!(
                            "step {s} op {i} {op:?}: answered {} (expected {})",
                            seen.answers[i],
                            match &expect {
                                Expect::Exact(text) | Expect::Prefix(text) => text,
                            }
                        ));
                    }
                    if commits {
                        let committed = puts(op, s, i);
                        wave_puts.extend(
                            committed
                                .iter()
                                .map(|(d, k, v, _)| (*d, k.clone(), v.clone())),
                        );
                        model.apply(&committed);
                    }
                }
                // a read that raced the wave saw the state before it or what some write of the
                // wave put under the key: never anything else
                for (i, op) in ops.iter().enumerate() {
                    let Op::Read { doc, of } = op else { continue };
                    let (doc, key) = read_target(ops, *doc, *of, s);
                    let saw = seen.reads[i].clone().expect("a read read");
                    let mut allowed = vec![before.content.get(&(doc, key.clone())).cloned()];
                    allowed.extend(
                        wave_puts
                            .iter()
                            .filter(|(d, k, _)| *d == doc && *k == key)
                            .map(|(_, _, v)| Some(v.clone())),
                    );
                    if !allowed.contains(&saw) {
                        return Err(format!(
                            "step {s} read {i} of {doc}/{key} saw {saw:?}, not one of {allowed:?}"
                        ));
                    }
                }
            }
            Step::Faulted(fault, op) => {
                touched.extend(touches(op, s, 0));
                let committed = puts(op, s, 0);
                let doc = doc_of(op);
                // a burst of changes the document holds commits and encrypts nothing, so no fault
                // that is in the commit or the encryption is met
                let fires = !matches!(op, Op::Burst { .. })
                    || committed
                        .iter()
                        .any(|(d, _, _, message)| !model.holds(*d, message));
                let failed = |error: PlanError<Out>| Some(err_answer(error));
                let (answer, lands) = match fault {
                    _ if !fires => (None, true),
                    Fault::CommitFailsBefore | Fault::LockedThenCommitFails => {
                        (failed(PlanError::Failed), false)
                    }
                    Fault::CommitFailsAfter => (failed(PlanError::Failed), true),
                    Fault::StaleOnce | Fault::Locked => (None, true),
                    Fault::StaleForever => (
                        failed(PlanError::Stale {
                            doc: DocId::from(doc),
                        }),
                        false,
                    ),
                    Fault::Denied => (
                        failed(PlanError::Denied {
                            doc: DocId::from(doc),
                        }),
                        false,
                    ),
                };
                let answer = answer.unwrap_or_else(|| ok_answer(op, s, 0));
                if seen.answers[0] != answer {
                    return Err(format!(
                        "step {s} {fault:?} {op:?}: answered {} (expected {answer})",
                        seen.answers[0]
                    ));
                }
                if lands {
                    model.apply(&committed);
                }
                if matches!(fault, Fault::Locked | Fault::LockedThenCommitFails) {
                    let (pending, after) = seen.locked.clone().expect("a locked step reads");
                    let key = committed[0].1.clone();
                    let expected = model.content.get(&(doc, key)).cloned();
                    if !pending {
                        return Err(format!(
                            "step {s} {fault:?}: a read issued while the keyhive was locked and the write waiting was answered before the commit"
                        ));
                    }
                    if after != expected {
                        return Err(format!(
                            "step {s} {fault:?}: the read held behind the write saw {after:?}, expected {expected:?}"
                        ));
                    }
                }
            }
        }
        let expected: Vec<_> = touched
            .iter()
            .map(|(doc, key)| {
                (
                    *doc,
                    key.clone(),
                    model.content.get(&(*doc, key.clone())).cloned(),
                )
            })
            .collect();
        if seen.probe != expected {
            return Err(format!(
                "step {s}: reads after the step saw {:?}, expected {expected:?}",
                seen.probe
            ));
        }
    }

    for doc in 0..DOCS {
        let stored = &trace.stored[&doc];
        let content: BTreeMap<String, String> = model
            .content
            .iter()
            .filter(|((d, _), _)| *d == doc)
            .map(|((_, key), value)| (key.clone(), value.clone()))
            .collect();
        if stored.content != content {
            return Err(format!(
                "document {doc} is stored as {:?}, expected {content:?}",
                stored.content
            ));
        }
        let messages: BTreeSet<String> = stored.messages.iter().cloned().collect();
        let expected = model.messages.get(&doc).cloned().unwrap_or_default();
        if messages != expected || messages.len() != stored.messages.len() {
            return Err(format!(
                "document {doc} holds changes {:?}, expected {expected:?}",
                stored.messages
            ));
        }
        // local writes are chained on the document's heads, so a later step's change is a
        // descendant of an earlier one's, whatever order automerge lists the rest in
        let steps_of_locals: Vec<usize> = stored
            .messages
            .iter()
            .filter_map(|message| message.strip_prefix('w'))
            .map(|rest| rest.split('.').next().unwrap().parse().unwrap())
            .collect();
        if !steps_of_locals.windows(2).all(|pair| pair[0] <= pair[1]) {
            return Err(format!(
                "document {doc}: local writes landed out of the order of their steps: {:?}",
                stored.messages
            ));
        }
        if let Some(Some(frontier)) = trace.frontier.get(&doc)
            && *frontier != stored.heads
        {
            return Err(format!(
                "document {doc}: the frontier names {frontier:?}, the stored document has heads {:?}",
                stored.heads
            ));
        }
        if let Some((_, heads)) = trace.notified[&doc].last()
            && *heads != stored.heads
        {
            return Err(format!(
                "document {doc}: the last notification carried {heads:?}, the stored document has heads {:?}",
                stored.heads
            ));
        }
    }
    Ok(())
}

/// The two runs of one scenario must not be told apart.
fn agree(routed: &Trace, forced: &Trace) -> Result<(), String> {
    let wave_reads_aside = |trace: &Trace| -> Vec<_> {
        trace
            .steps
            .iter()
            .map(|step| {
                (
                    step.answers.clone(),
                    step.probe.clone(),
                    step.locked.clone(),
                )
            })
            .collect()
    };
    if wave_reads_aside(routed) != wave_reads_aside(forced) {
        return Err(format!(
            "answers or reads differ:\n routed: {:?}\n forced: {:?}",
            wave_reads_aside(routed),
            wave_reads_aside(forced)
        ));
    }
    let shape = |trace: &Trace| -> BTreeMap<u8, (Vec<(String, usize)>, usize)> {
        trace
            .notified
            .iter()
            .map(|(doc, seen)| {
                (
                    *doc,
                    (
                        // (how many heads a notification carries depends on whether a burst of
                        // a wave landed before or after a local write of the wave: the burst is
                        // a branch the write merges only if it came first. `check` holds each
                        // run's last notification to the stored heads.)
                        seen.iter().map(|(origin, _)| (origin.clone(), 0)).collect(),
                        seen.len(),
                    ),
                )
            })
            .collect()
    };
    if shape(routed) != shape(forced) {
        return Err(format!(
            "notifications differ:\n routed: {:?}\n forced: {:?}",
            routed.notified, forced.notified
        ));
    }
    let stored = |trace: &Trace| -> BTreeMap<u8, _> {
        trace
            .stored
            .iter()
            .map(|(doc, stored)| {
                (
                    *doc,
                    (
                        stored.messages.iter().cloned().collect::<BTreeSet<_>>(),
                        stored.content.clone(),
                    ),
                )
            })
            .collect()
    };
    if stored(routed) != stored(forced) {
        return Err(format!(
            "stored documents differ:\n routed: {:?}\n forced: {:?}",
            routed.stored, forced.stored
        ));
    }
    let frontier = |trace: &Trace| -> BTreeMap<u8, Option<usize>> {
        trace
            .frontier
            .iter()
            .map(|(doc, heads)| (*doc, heads.as_ref().map(|_| 0)))
            .collect()
    };
    if frontier(routed) != frontier(forced) {
        return Err(format!(
            "frontiers differ:\n routed: {:?}\n forced: {:?}",
            routed.frontier, forced.frontier
        ));
    }
    if routed.tables != forced.tables {
        return Err(format!(
            "rows differ:\n routed: {:?}\n forced: {:?}",
            routed.tables, forced.tables
        ));
    }
    if routed.commit_calls != forced.commit_calls {
        return Err(format!(
            "commits differ: routed {}, forced {}",
            routed.commit_calls, forced.commit_calls
        ));
    }
    Ok(())
}

/// Run `steps` both ways and check each run alone and the two against each other.
fn equivalent(steps: &[Step], plant: Option<Plant>) -> Result<(), String> {
    let routed = local(run(steps, Route::AsRouted, plant));
    let forced = local(run(steps, Route::ThroughCoordinator, plant));
    check(steps, &routed).map_err(|why| format!("as routed: {why}"))?;
    check(steps, &forced).map_err(|why| format!("through the coordinator: {why}"))?;
    agree(&routed, &forced)
}

// -- the tests ---------------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 24,
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn the_two_write_paths_cannot_be_told_apart(steps in scenario_strategy()) {
        if let Err(why) = equivalent(&steps, None) {
            return Err(TestCaseError::fail(why));
        }
    }
}

#[test]
fn a_stale_write_the_direct_path_calls_applied_is_caught() {
    // the Document machine's own commit step is planted: a commit found stale (so one that wrote
    // nothing) is taken to have landed. The coordinator's is not.
    let steps = [Step::Faulted(Fault::StaleOnce, Op::Write { doc: 0 })];
    let routed = local(run(&steps, Route::AsRouted, Some(Plant::ApplyOnStale)));
    let forced = local(run(
        &steps,
        Route::ThroughCoordinator,
        Some(Plant::ApplyOnStale),
    ));
    assert!(
        check(&steps, &routed).is_err(),
        "the oracle sees a write answered and never stored"
    );
    check(&steps, &forced).expect("the coordinator's path is not planted");
    assert!(
        agree(&routed, &forced).is_err(),
        "the paths differ, and the suite says so"
    );
}

#[test]
fn a_read_served_during_a_write_is_caught_on_either_path() {
    let steps = [Step::Faulted(
        Fault::LockedThenCommitFails,
        Op::Write { doc: 1 },
    )];
    for route in [Route::AsRouted, Route::ThroughCoordinator] {
        let trace = local(run(&steps, route, Some(Plant::ServeReadsDuringWrite)));
        let why = check(&steps, &trace).expect_err("a read saw an uncommitted change");
        assert!(why.contains("Locked"), "{why}");
    }
}

#[test]
fn parked_write_waits_alone_and_a_plan_of_one_refuses() {
    // the documented difference: a document with content whose keys this node does not hold
    for route in [Route::AsRouted, Route::ThroughCoordinator] {
        local(async move {
            let db = fresh_db().await;
            let rig = Arc::new(Rig::authored(db.clone()).await);
            let world = world_on(db.clone(), Arc::clone(&rig), None).await;
            let hub = world.hub.clone();
            hub.submit(vec![entry(1, Work::Op(put("old", "x")))])
                .await
                .unwrap()
                .expect("the first write commits");
            drop(hub);
            let cipher = world.finish_loops().await;
            cipher.inner.assert_settled();
            drop(cipher);

            // the restarted hive finds content it cannot read
            let world = world_on(db, rig, None).await;
            world.cipher.inner.withheld.lock().unwrap().insert(1);
            let hub = match route {
                Route::AsRouted => world.hub.clone(),
                Route::ThroughCoordinator => world.hub.clone().through_coordinator(),
            };
            let write = {
                let hub = hub.clone();
                tokio::task::spawn_local(async move {
                    hub.submit(vec![entry(1, Work::Op(put("new", "y")))])
                        .await
                        .unwrap()
                })
            };
            match route {
                Route::ThroughCoordinator => {
                    assert_eq!(
                        write.await.unwrap(),
                        Err(PlanError::Refused {
                            doc: 1,
                            why: Rejected::Parked
                        }),
                        "a plan holds other documents, so it does not wait on keys"
                    );
                }
                Route::AsRouted => {
                    for _ in 0..200 {
                        tokio::task::yield_now().await;
                    }
                    assert!(
                        !write.is_finished(),
                        "a single write waits for the keys that have not arrived"
                    );
                    // the keys arrive: the keyhive's epoch for the document moved
                    world.cipher.inner.withheld.lock().unwrap().clear();
                    hub.epoch_moved(vec![1]);
                    write
                        .await
                        .unwrap()
                        .expect("the write that waited commits once the keys are here");
                }
            }
            drop(hub);
            drop(world.finish_loops().await);
        });
    }
}

/// An ingest of changes that depend on one the document does not hold is not a refusal of the
/// writer: keyhive holds no key for the missing predecessor, which used to surface as
/// `Denied`. It is answered as what it is, on both paths, and changes nothing; the same burst
/// with its first change lands.
#[test]
fn ingest_whose_dependency_is_not_held_is_not_ready_rather_than_denied() {
    for route in [Route::AsRouted, Route::ThroughCoordinator] {
        local(async move {
            // no injected fault: on the real keyhive
            let world = HubWorld::real(hub_config(None), &[0]).await;
            world.enroll(0).await;
            let hub = match route {
                Route::AsRouted => world.hub.clone(),
                Route::ThroughCoordinator => world.hub.clone().through_coordinator(),
            };
            let chain = author(7);
            let first = automerge::ChangeHash(chain[0].hash().0);
            let answer = hub
                .submit(vec![entry(0, Work::Changes(chain[1..].to_vec()))])
                .await
                .unwrap();
            assert_eq!(
                answer,
                Err(PlanError::Refused {
                    doc: 0,
                    why: Rejected::MissingDependencies(vec![first])
                }),
                "{route:?}"
            );
            assert_eq!(world.backend.commits.load(Ordering::SeqCst), 0);
            hub.submit(vec![entry(0, Work::Changes(chain))])
                .await
                .unwrap()
                .expect("the whole burst lands");
            drop(hub);
            world.finish().await;
        });
    }
}

/// A node that does not hold `Edit` over a document refuses to write it, as `big_repo` did on the
/// local commit path ("local access is not writable"): the plan is answered
/// [`PlanError::Denied`] naming the document, on every route (one document as the Hub routes it,
/// one through the coordinator, and a plan of two documents of which only one is unwritable, which
/// refuses the writable one's part too), before anything is prepared, encrypted or stored. keyhive
/// lets a reader encrypt, so without the Hub's gate such a write would commit. Once the standing
/// is back the same write lands.
#[test]
fn a_write_without_write_standing_is_denied_on_every_route_and_stores_nothing() {
    for route in [Route::AsRouted, Route::ThroughCoordinator] {
        local(async move {
            // no injected fault: the real keyhive would encrypt for a reader
            let world = HubWorld::real(hub_config(None), &[0, 1]).await;
            world.enroll(0).await;
            world.enroll(1).await;
            world.catalog.unwritable.lock().unwrap().insert(0);
            let hub = match route {
                Route::AsRouted => world.hub.clone(),
                Route::ThroughCoordinator => world.hub.clone().through_coordinator(),
            };
            let one = hub
                .submit(vec![entry(
                    0,
                    Work::Op(edit("k".into(), "v".into(), "m".into())),
                )])
                .await
                .unwrap();
            assert_eq!(one, Err(PlanError::Denied { doc: 0 }), "{route:?}");
            let plan = hub
                .submit(vec![
                    entry(1, Work::Op(edit("k".into(), "v".into(), "m".into()))),
                    entry(0, Work::Op(edit("k".into(), "v".into(), "m".into()))),
                ])
                .await
                .unwrap();
            assert_eq!(plan, Err(PlanError::Denied { doc: 0 }), "{route:?}");
            let burst = hub
                .submit(vec![entry(0, Work::Changes(author(7)))])
                .await
                .unwrap();
            assert_eq!(burst, Err(PlanError::Denied { doc: 0 }), "{route:?}");
            assert_eq!(
                world.backend.commits.load(Ordering::SeqCst),
                0,
                "{route:?}: nothing was stored, not even the writable document's part"
            );
            world.catalog.unwritable.lock().unwrap().clear();
            hub.submit(vec![entry(
                0,
                Work::Op(edit("k".into(), "v".into(), "m".into())),
            )])
            .await
            .unwrap()
            .expect("the write lands once the standing is back");
            drop(hub);
            world.finish().await;
        });
    }
}
