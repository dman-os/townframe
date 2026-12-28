//! Generated operations over the real stack: the real Document and Write coordinator loops on the
//! real keyhive driver as their cipher, over real SQLite and real sedimentree storage, checked
//! against a plain automerge document per hive document.
//!
//! Every bug of the stack's first week lived where generated inputs meet composed components (raw
//! bytes concatenated and a real decode panicking, parents taken from the wrong place, compression
//! dropped, a burst encrypting before its predecessor's key was stored), and none of them showed
//! in a machine simulation with fakes or in a hand-written test with one author and one value.
//!
//! # The oracle
//!
//! An automerge document per hive document, to which the same edits are applied. Automerge names
//! a change by a hash of its actor, its time and its content, and the Document's actor is
//! assigned by the hub and its clock is the wall's, so no independent replay of a local write can
//! make the same change. The oracle therefore does two independent things with a local write: it
//! applies the same edit to a fork and requires the resulting state to equal what the Document
//! holds, and it takes the one change the Document made (which must depend on each of the
//! oracle's heads before it, and on nothing the oracle has not seen) as the write's change. Changes of other authors (a burst, a
//! founder's remote commit) are the oracle's own and arrive at the Document unchanged.
//!
//! # The laws
//!
//! After every operation, for the document it touched, once the document has settled on the
//! oracle's heads (a document that never gets there is a hang, reported after a deadline):
//!
//! - **Read equality.** A read through a handle is the oracle's whole state, conflicts included,
//!   and its heads.
//! - **Notification** (the Document's law 9, made precise). A subscriber that has been told
//!   nothing since it subscribed while a handle was open hears, once the document has settled,
//!   the oracle's heads; it is never told the heads it was last told (no duplicate), and a
//!   subscriber that has lost notifications (broadcast lag) is a failure. How many steps a burst
//!   is announced in is the machine's own business, so only the last heads heard are compared. A
//!   subscriber is disarmed while no handle is open (law 9 promises nothing then) and is brought
//!   back to the oracle's heads at the next settlement.
//!
//! At the end of each run of the hive, and again on a fresh instance over the same database after
//! a whole-hive restart:
//!
//! - **DAG equality.** The stored commits are the oracle's change graph, one commit per change,
//!   named by the change's hash and parented by its dependencies.
//! - **Fresh-node equality.** A document started afresh reads the oracle's state.
//! - **Size.** What is stored for a change is exactly `stored_len` of its automerge chunk form (which
//!   is compressed when the change is over 256 bytes): the encoding of keyhive's encrypted block,
//!   with nothing else and nothing twice.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use automerge::Automerge;
use automerge::ChangeHash;
use automerge::ObjId;
use automerge::ObjType;
use automerge::ROOT;
use automerge::ReadDoc;
use automerge::ScalarValue;
use automerge::Value;
use automerge::transaction::Transactable;
use automerge::transaction::Transaction;
use keyhive_content::encrypted::CHUNK_LEN;
use keyhive_content::encrypted::CHUNK_OVERHEAD;
use keyhive_content::padding::padded_len;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::membered::id::MemberedId;
use keyline::power::Power;
use proptest::prelude::*;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;

use super::documents::remote_commit;
use super::world::DOC;
use super::world::Mine;
use super::world::Peer;
use super::world::Scene;
use super::world::World;
use super::world::driven;
use super::world::introduction;
use super::world::peer;
use super::world::quick;
use crate::coordinator::DocId;
use crate::document::Handle as Open;
use crate::document::driver::DocumentHandle;
use crate::document::driver::Input;
use crate::document::driver::Notified;
use crate::executor::suite::Rig;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Membership;
use crate::tests::Out;
use crate::tests::TestDirectory;
use crate::tests::World as Hive;
use crate::tests::local;

const SOURCE: u64 = 7;
const DOCS: usize = 3;
const PEERS: usize = 2;
const KEYS: [&str; 3] = ["k0", "k1", "k2"];
/// How long a document may take to reach heads that are durable, and a notification to arrive.
/// Nothing waits this long unless a law is broken; it only turns a hang into a report.
/// How long a whole case may take before its thread is declared blocked.
const CASE_DEADLINE: Duration = Duration::from_secs(90);
const DEADLINE: Duration = Duration::from_secs(20);

/// A value to put, of the sizes that matter: empty, small, and over the 256 bytes automerge
/// compresses a change beyond, both compressible and not.
#[derive(Debug, Clone)]
enum Val {
    Empty,
    Short(String),
    /// A text over 256 bytes that compresses well.
    Repeated(String, usize),
    /// Bytes over 256 that do not compress.
    Noise(Vec<u8>),
    Bytes(Vec<u8>),
}

impl Val {
    fn scalar(&self) -> ScalarValue {
        match self {
            Val::Empty => ScalarValue::Str("".into()),
            Val::Short(text) => ScalarValue::Str(text.as_str().into()),
            Val::Repeated(unit, times) => ScalarValue::Str(unit.repeat(*times).into()),
            Val::Noise(bytes) | Val::Bytes(bytes) => ScalarValue::Bytes(bytes.clone()),
        }
    }
}

fn val() -> impl Strategy<Value = Val> {
    prop_oneof![
        1 => Just(Val::Empty),
        3 => "[a-z0-9]{1,16}".prop_map(Val::Short),
        2 => ("[a-z ]{6,12}", 40..120_usize).prop_map(|(unit, times)| Val::Repeated(unit, times)),
        1 => proptest::collection::vec(any::<u8>(), 280..600).prop_map(Val::Noise),
        1 => proptest::collection::vec(any::<u8>(), 0..32).prop_map(Val::Bytes),
    ]
}

/// An edit of one document, as one change.
#[derive(Debug, Clone)]
enum Edit {
    Put(usize, Val),
    Delete(usize),
    /// Splice into the text at `t`, created if it is not there: delete `del` characters at `at`
    /// and insert `ins`, both clamped to the text.
    Splice {
        at: usize,
        del: usize,
        ins: String,
    },
}

impl Edit {
    fn apply(&self, tx: &mut Transaction<'_>) -> Result<(), automerge::AutomergeError> {
        match self {
            Edit::Put(key, val) => {
                tx.put(ROOT, KEYS[key % KEYS.len()], val.scalar())?;
            }
            Edit::Delete(key) => {
                tx.delete(ROOT, KEYS[key % KEYS.len()])?;
            }
            Edit::Splice { at, del, ins } => {
                let text = match tx.get(ROOT, "t")? {
                    Some((Value::Object(ObjType::Text), id)) => id,
                    _ => tx.put_object(ROOT, "t", ObjType::Text)?,
                };
                let len = tx.length(&text);
                let at = at % (len + 1);
                let del = (*del).min(len - at);
                tx.splice_text(&text, at, del as isize, ins)?;
            }
        }
        Ok(())
    }
}

fn edit() -> impl Strategy<Value = Edit> {
    prop_oneof![
        4 => (0..KEYS.len(), val()).prop_map(|(key, val)| Edit::Put(key, val)),
        1 => (0..KEYS.len()).prop_map(Edit::Delete),
        2 => (0..64_usize, 0..8_usize, "[a-z ]{0,40}")
            .prop_map(|(at, del, ins)| Edit::Splice { at, del, ins }),
    ]
}

#[derive(Debug, Clone)]
enum Op {
    /// A local write through a handle.
    Write(usize, Edit),
    /// Changes an external author made, ingested together. The author's document is the oracle's
    /// as of now, or (`concurrent`) as it was when the author last made changes, so the burst
    /// branches off an earlier point of the history.
    Burst {
        doc: usize,
        edits: Vec<Edit>,
        concurrent: bool,
    },
    Open(usize),
    Close(usize, usize),
    Read(usize, usize),
    Subscribe(usize),
    Start(usize),
    Stop(usize),
    /// A new instance of the whole hive over the same database.
    Restart,
    Add(usize),
    Revoke(usize),
    /// A change the founder made and encrypted on its own keyhive, committed to the tree.
    Remote(usize, Val),
    /// Every law that is only checked at the end of a run.
    Check,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        8 => (0..DOCS, edit()).prop_map(|(doc, edit)| Op::Write(doc, edit)),
        3 => (0..DOCS, proptest::collection::vec(edit(), 1..5), any::<bool>())
            .prop_map(|(doc, edits, concurrent)| Op::Burst { doc, edits, concurrent }),
        2 => (0..DOCS).prop_map(Op::Open),
        2 => (0..DOCS, 0..4_usize).prop_map(|(doc, which)| Op::Close(doc, which)),
        2 => (0..DOCS, 0..4_usize).prop_map(|(doc, which)| Op::Read(doc, which)),
        2 => (0..DOCS).prop_map(Op::Subscribe),
        1 => (0..DOCS).prop_map(Op::Start),
        2 => (0..DOCS).prop_map(Op::Stop),
        1 => Just(Op::Restart),
        1 => (0..PEERS).prop_map(Op::Add),
        1 => (0..PEERS).prop_map(Op::Revoke),
        2 => (0..DOCS, val()).prop_map(|(doc, val)| Op::Remote(doc, val)),
    ]
}

/// The whole state of `doc` as text: every value at every key and index, conflicts included, and
/// the heads.
fn dump(doc: &Automerge) -> String {
    fn walk(doc: &Automerge, obj: &ObjId, out: &mut String) {
        let entries: Vec<(String, Vec<(Value<'_>, ObjId)>)> =
            match doc.object_type(obj).expect("a live object") {
                ObjType::Map | ObjType::Table => doc
                    .keys(obj)
                    .map(|key| {
                        let all = doc.get_all(obj, key.as_str()).expect("a key's values");
                        (key, all)
                    })
                    .collect(),
                ObjType::List => (0..doc.length(obj))
                    .map(|at| {
                        let all = doc.get_all(obj, at).expect("an index's values");
                        (at.to_string(), all)
                    })
                    .collect(),
                ObjType::Text => {
                    out.push_str(&format!("{:?}", doc.text(obj).expect("a text")));
                    return;
                }
            };
        out.push('{');
        for (key, values) in entries {
            out.push_str(&format!("{key}:["));
            for (value, id) in values {
                match value {
                    Value::Object(_) => walk(doc, &id, out),
                    Value::Scalar(scalar) => out.push_str(&format!("{scalar:?}")),
                }
                out.push(',');
            }
            out.push_str("],");
        }
        out.push('}');
    }
    let mut out = String::new();
    walk(doc, &ROOT, &mut out);
    out.push_str(&format!(" heads={:?}", sorted_heads(doc)));
    out
}

fn sorted_heads(doc: &Automerge) -> Vec<ChangeHash> {
    let mut heads = doc.get_heads();
    heads.sort();
    heads
}

/// What a plain automerge document says should be true of one hive document.
struct Oracle {
    doc: Automerge,
    /// The external author of bursts, remembered for the concurrent ones.
    author: Option<Automerge>,
}

/// A subscriber, and the heads it has last heard.
struct Sub {
    rx: broadcast::Receiver<Notified>,
    heard: Vec<ChangeHash>,
    /// Checked at settlement. Not while no handle was open: law 9 promises nothing then.
    armed: bool,
}

/// A running Document loop and what the test holds of it.
struct Live {
    doc: DocumentHandle<Out>,
    open: Vec<Open>,
    subs: Vec<Sub>,
}

/// What the keyhive side of the run is, and has been told, across instances of the hive.
struct Keys {
    /// One keyhive document, founded by its own peer, per test document: a view is a keyhive
    /// document as one individual reads it, so no two test documents may be the same one.
    scenes: Vec<Scene>,
    peers: Vec<Peer>,
    introduced: BTreeSet<usize>,
    members: BTreeSet<usize>,
    /// How many remote commits the founder has made, which names their keys.
    remotes: usize,
}

/// Everything that outlives an instance of the hive: the oracle and the keyhive peers.
struct Model {
    oracles: Vec<Oracle>,
    keys: Keys,
}

/// One instance of the hive, run through some operations.
struct Run<'a> {
    model: &'a mut Model,
    handle: &'a Mine,
    hive: Hive<Mine>,
    live: Vec<Option<Live>>,
    us: keyhive_crypto::identifier::Identifier,
}

fn hive_id(doc: usize) -> u8 {
    (DOC as usize + doc) as u8
}

impl Run<'_> {
    /// The document's loop, started from what storage holds, with a subscriber that hears from the
    /// start. `will_open`: a handle is opened straight away, so the subscriber is armed.
    async fn running(&mut self, doc: usize, will_open: bool) -> &mut Live {
        if self.live[doc].is_none() {
            let machine = self.hive.start(hive_id(doc)).await;
            let rx = machine.subscribe();
            self.live[doc] = Some(Live {
                doc: machine,
                open: vec![],
                subs: vec![Sub {
                    rx,
                    heard: vec![],
                    armed: will_open,
                }],
            });
        }
        self.live[doc].as_mut().unwrap()
    }

    async fn opened(&mut self, doc: usize) -> &mut Live {
        let live = self.running(doc, true).await;
        if live.open.is_empty() {
            live.open.push(live.doc.open().await);
        }
        live
    }

    /// Wait until `doc` reads the oracle's heads, then check read equality and the notification
    /// law. Needs a handle open.
    async fn settle(&mut self, doc: usize, which: usize) {
        let expected = dump(&self.model.oracles[doc].doc);
        let expected_heads = sorted_heads(&self.model.oracles[doc].doc);
        let live = self.live[doc].as_mut().expect("a running document");
        let handle = live.open[which % live.open.len()];
        // remote content is applied after the notice that names it, so a read may be early
        let mut last = String::new();
        let reached = tokio::time::timeout(DEADLINE, async {
            loop {
                last = live
                    .doc
                    .read(handle, Box::new(|doc| Some(dump(doc))))
                    .await
                    .expect("a read is answered")
                    .expect("a dump");
                if last == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "doc {doc}: a read through a handle never became the oracle's state\n read: {last}\n want: {expected}"
        );
        for (nth, sub) in live.subs.iter_mut().enumerate() {
            loop {
                match sub.rx.try_recv() {
                    Ok(told) => {
                        let mut heads = told.heads;
                        heads.sort();
                        if sub.armed {
                            assert_ne!(
                                heads, sub.heard,
                                "doc {doc}: subscriber {nth} was told the heads it was last told"
                            );
                        }
                        sub.heard = heads;
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Lagged(missed)) => {
                        panic!("doc {doc}: subscriber {nth} lost {missed} notifications")
                    }
                    Err(TryRecvError::Closed) => panic!("the loop outlives its subscribers"),
                }
            }
            if !sub.armed {
                sub.heard = expected_heads.clone();
                sub.armed = true;
            }
            while sub.heard != expected_heads {
                let told = tokio::time::timeout(DEADLINE, sub.rx.recv())
                    .await
                    .unwrap_or_else(|_| {
                        panic!(
                            "doc {doc}: subscriber {nth} heard {:?} and was never told {:?}",
                            sub.heard, expected_heads
                        )
                    })
                    .expect("no notification is lost");
                let mut heads = told.heads;
                heads.sort();
                assert_ne!(
                    heads, sub.heard,
                    "doc {doc}: subscriber {nth} was told the heads it was last told"
                );
                sub.heard = heads;
            }
        }
    }

    /// Settle if a handle is open.
    async fn settled(&mut self, doc: usize) {
        if self.live[doc]
            .as_ref()
            .is_some_and(|live| !live.open.is_empty())
        {
            self.settle(doc, 0).await;
        }
    }

    async fn stop(&mut self, doc: usize) {
        if let Some(live) = self.live[doc].take() {
            for handle in live.open {
                live.doc.close(handle);
            }
            self.hive.stop(hive_id(doc), live.doc).await;
        }
    }

    async fn step(&mut self, op: &Op) {
        match op {
            Op::Write(doc, edit) => {
                let doc = *doc;
                self.opened(doc).await;
                // a write is made on the oracle's heads only once the document has caught up with
                // what was ingested or committed remotely before it
                self.settle(doc, 0).await;
                let live = self.live[doc].as_ref().unwrap();
                let (machine, handle) = (live.doc.clone(), live.open[0]);
                let oracle = &mut self.model.oracles[doc].doc;
                let before = sorted_heads(oracle);
                // the same edit on a fork: what the write must have made of the state
                let mut fork = oracle.fork();
                fork.transact::<_, _, automerge::AutomergeError>(|tx| edit.apply(tx))
                    .expect("the oracle edits");
                let edit = edit.clone();
                machine
                    .write(
                        handle,
                        self.handle.us,
                        crate::document::Edit::new(move |tx| {
                            edit.apply(tx)?;
                            Ok(None)
                        }),
                    )
                    .await
                    .expect("the write commits");
                let made = Arc::new(Mutex::new(Vec::new()));
                let sink = Arc::clone(&made);
                let since = before.clone();
                machine
                    .read(
                        handle,
                        Box::new(move |doc| {
                            *sink.lock().unwrap() = doc.get_changes(&since).into_iter().collect();
                            None
                        }),
                    )
                    .await
                    .expect("the read is answered");
                let made = std::mem::take(&mut *made.lock().unwrap());
                assert!(
                    made.len() <= 1,
                    "doc {doc}: one write made {} changes",
                    made.len()
                );
                for change in &made {
                    // automerge also names the actor's own previous change, which may be an ancestor of
                    // the heads: so every head is a dependency, and nothing else but a known change is
                    for head in &before {
                        assert!(
                            change.deps().contains(head),
                            "doc {doc}: the write's change does not depend on head {head:?}"
                        );
                    }
                    for dep in change.deps() {
                        assert!(
                            oracle.get_change_by_hash(dep).is_some(),
                            "doc {doc}: the write's change depends on a change the oracle has not seen"
                        );
                    }
                }
                oracle
                    .apply_changes(made.clone())
                    .expect("the oracle applies");
                assert_eq!(
                    dump(oracle).rsplit_once(" heads=").unwrap().0,
                    dump(&fork).rsplit_once(" heads=").unwrap().0,
                    "doc {doc}: the write did not make the state the same edit makes on the oracle"
                );
                assert_eq!(
                    made.is_empty(),
                    fork.get_heads() == before,
                    "doc {doc}: the write and the oracle disagree on whether anything changed"
                );
                self.settle(doc, 0).await;
            }
            Op::Burst {
                doc,
                edits,
                concurrent,
            } => {
                let doc = *doc;
                // The author forks the oracle, so its changes depend on everything the oracle holds,
                // remote commits included. A burst is ingested only once the document has read them
                // (as a write is): a change whose predecessor the document has not read has no key
                // for it yet, and keyhive refuses to encrypt it (`NoKeyForPredecessor`, answered
                // `Denied`). An author that sends changes built on content the node has not read is
                // not what is under test.
                self.opened(doc).await;
                self.settle(doc, 0).await;
                let oracle = &mut self.model.oracles[doc];
                let author = match &mut oracle.author {
                    Some(author) if *concurrent => author,
                    slot => slot.insert(oracle.doc.fork()),
                };
                let before = author.get_heads();
                for edit in edits {
                    author
                        .transact::<_, _, automerge::AutomergeError>(|tx| edit.apply(tx))
                        .expect("the author edits");
                }
                let changes: Vec<_> = author.get_changes(&before).into_iter().collect();
                oracle
                    .doc
                    .apply_changes(changes.clone())
                    .expect("the oracle applies");
                let us = self.handle.us;
                let live = self.running(doc, false).await;
                live.doc
                    .ingest(us, changes)
                    .await
                    .expect("the author's changes commit");
                self.settled(doc).await;
            }
            Op::Open(doc) => {
                let live = self.running(*doc, true).await;
                let handle = live.doc.open().await;
                live.open.push(handle);
                self.settle(*doc, usize::MAX).await;
            }
            Op::Close(doc, which) => {
                if let Some(live) = self.live[*doc].as_mut()
                    && !live.open.is_empty()
                {
                    let handle = live.open.remove(which % live.open.len());
                    live.doc.close(handle);
                    if live.open.is_empty() {
                        for sub in &mut live.subs {
                            sub.armed = false;
                        }
                    }
                }
            }
            Op::Read(doc, which) => {
                self.opened(*doc).await;
                self.settle(*doc, *which).await;
            }
            Op::Subscribe(doc) => {
                self.opened(*doc).await;
                self.settle(*doc, 0).await;
                let heard = sorted_heads(&self.model.oracles[*doc].doc);
                let live = self.live[*doc].as_mut().unwrap();
                if live.subs.len() < 4 {
                    let rx = live.doc.subscribe();
                    live.subs.push(Sub {
                        rx,
                        heard,
                        armed: true,
                    });
                }
            }
            Op::Start(doc) => {
                self.running(*doc, false).await;
            }
            Op::Stop(doc) => self.stop(*doc).await,
            Op::Restart => unreachable!("a restart ends the run of the hive"),
            Op::Add(who) => {
                let keys = &mut self.model.keys;
                if keys.introduced.insert(*who) {
                    let intro = introduction(&keys.peers[*who]).await;
                    self.handle.ingest(SOURCE, &intro).await.unwrap();
                }
                if keys.members.insert(*who) {
                    for scene in &keys.scenes {
                        self.handle
                            .membership(Membership::Add {
                                who: keys.peers[*who].id().into(),
                                resource: MemberedId::DocumentId(scene.doc),
                                can: Power::Read,
                            })
                            .await
                            .expect("the member is added");
                    }
                }
            }
            Op::Revoke(who) => {
                let keys = &mut self.model.keys;
                if keys.members.remove(who) {
                    for scene in &keys.scenes {
                        self.handle
                            .membership(Membership::Revoke {
                                who: keys.peers[*who].id().into(),
                                resource: MemberedId::DocumentId(scene.doc),
                                retain_others: true,
                            })
                            .await
                            .expect("the member is revoked");
                    }
                }
            }
            Op::Remote(doc, val) => {
                let doc = *doc;
                let keys = &mut self.model.keys;
                let key = format!("r{}", keys.remotes);
                keys.remotes += 1;
                let mut founder = Automerge::new();
                founder
                    .transact::<_, _, automerge::AutomergeError>(|tx| {
                        tx.put(ROOT, key.as_str(), val.scalar())?;
                        Ok(())
                    })
                    .expect("the founder writes");
                let change = founder.get_last_local_change().expect("it wrote").clone();
                self.model.oracles[doc]
                    .doc
                    .apply_changes([change.clone()])
                    .expect("the oracle applies");
                let rev = remote_commit(
                    &self.hive.backend,
                    hive_id(doc) as DocId,
                    &self.model.keys.scenes[doc],
                    &change,
                )
                .await;
                // the founder's write left keyhive events we have not been sent; they arrive after
                // the notice that the tree moved, so the document may be parked on them
                let events: Vec<StaticEvent<_>> = self.model.keys.scenes[doc]
                    .founder
                    .events_for_agent(self.us)
                    .await
                    .unwrap()
                    .into_values()
                    .map(StaticEvent::from)
                    .collect();
                if let Some(live) = self.live[doc].as_ref() {
                    live.doc.send(Input::Notice(crate::hub::Notice {
                        tree: Some(rev),
                        ..Default::default()
                    }));
                }
                self.handle.ingest(SOURCE, &events).await.unwrap();
                if let Some(live) = self.live[doc].as_ref() {
                    live.doc.send(Input::Notice(crate::hub::Notice {
                        readable: Some(true),
                        epoch: Some(0),
                        ..Default::default()
                    }));
                }
                self.settled(doc).await;
            }
            Op::Check => self.check().await,
        }
    }

    /// The laws that are only checked once a run is over.
    async fn check(&mut self) {
        for doc in 0..DOCS {
            // a document that is not running is started from storage: what a fresh node does
            self.opened(doc).await;
            self.settle(doc, 0).await;
            let oracle = &self.model.oracles[doc].doc;
            let changes: Vec<_> = oracle.get_changes(&[]).into_iter().collect();
            self.hive
                .assert_tree_is_the_minimized_dag(hive_id(doc), &changes)
                .await;
            for commit in self.hive.commits(hive_id(doc)).await {
                // a checkpoint is no change (the driver writes one when a member cannot derive a
                // head's epoch, which a generated membership change can bring about)
                if commit.payload().head().as_bytes().starts_with(b"ckpt") {
                    continue;
                }
                let mut change = changes
                    .iter()
                    .find(|change| CommitId::new(change.hash().0) == commit.payload().head())
                    .expect("a stored commit is a change of the oracle")
                    .clone();
                let chunk = change.bytes().len();
                let stored = commit.blob().as_slice().len();
                let expected = stored_len(chunk, change.deps().len());
                assert_eq!(
                    stored,
                    expected,
                    "doc {doc}: {stored} bytes stored for a change of {} raw and {chunk} chunk bytes and {} parents, which should be {expected}",
                    change.raw_bytes().len(),
                    change.deps().len()
                );
            }
        }
    }
}

/// The bytes stored for a change of `chunk` bytes (automerge's chunk form, compressed over 256
/// bytes) that names `parents` predecessors, which is keyhive's encoding of the encrypted block
/// (`keyhive_content::encrypted`), exactly:
///
/// - 4 bytes of tag and version, then four 32-byte fields: the content ref, the digest of the
///   predecessor refs, the group secret's hash and the hash of the CGKA operation it came from;
/// - `CHUNK_OVERHEAD` (a 24-byte nonce and a 16-byte AEAD tag) for the one chunk a body under 64 KiB
///   fills;
/// - the body, which is the envelope padded by PADME to `padded_len` (256 at the least, marker
///   included): a 1-byte count of ancestors, a 32-byte content ref and a 32-byte key for each
///   parent, then the chunk.
fn stored_len(chunk: usize, parents: usize) -> usize {
    const HEADER: usize = 4 + 4 * 32;
    const ANCESTOR: usize = 32 + 32;
    assert!(parents < 128, "the ancestors' count is one byte");
    let envelope = 1 + ANCESTOR * parents + chunk;
    assert!(envelope < CHUNK_LEN, "a body of one chunk");
    HEADER + CHUNK_OVERHEAD + padded_len(envelope)
}

/// Run `ops`: the hive restarts at each `Restart`, and a last run on a fresh instance reads
/// everything back.
async fn run(ops: Vec<Op>) {
    // `RUST_LOG_TEST=warn` shows why keyhive refused an encryption (the `Denied` of a flake)
    if std::env::var_os("RUST_LOG_TEST").is_some() {
        utils_rs::testing::setup_tracing_once();
    }
    let world = &mut World::on(fresh_db().await).await;
    let mut scenes = Vec::new();
    for _ in 0..DOCS {
        scenes.push(world.founded().await);
    }
    let mut model = Model {
        oracles: (0..DOCS)
            .map(|_| Oracle {
                doc: Automerge::new(),
                author: None,
            })
            .collect(),
        keys: Keys {
            scenes,
            peers: vec![],
            introduced: BTreeSet::new(),
            members: BTreeSet::new(),
            remotes: 0,
        },
    };
    for _ in 0..PEERS {
        model.keys.peers.push(peer().await);
    }
    let mut runs: Vec<Vec<Op>> = ops
        .split(|op| matches!(op, Op::Restart))
        .map(<[Op]>::to_vec)
        .collect();
    runs.last_mut().unwrap().push(Op::Check);
    // a fresh instance over the same database reads everything back
    runs.push(vec![Op::Check]);
    let (db, us): (Database, _) = (world.db.clone(), world.identifier());
    let individual = world.us;
    for (nth, ops) in runs.iter().enumerate() {
        if nth > 0 {
            world.restart().await;
        }
        let model = &mut model;
        let db = db.clone();
        let (_, exit) = driven(world, quick(), async |handle, _| {
            let scenes = &model.keys.scenes;
            for (doc, scene) in scenes.iter().enumerate() {
                handle.ingest(SOURCE, &scene.events).await.unwrap();
                handle.name_doc(DOC + doc as DocId, scene.doc).await;
            }
            // the peers the previous instance was told of are known to the database, but the
            // membership of each document is as the keyhive has it
            // each of the test documents is its own scene's keyhive document
            let hive = Hive::with(
                db.clone(),
                Arc::new(Rig::on_as(db.clone(), individual).await),
                Arc::new(handle.clone()),
                TestDirectory::of(
                    scenes
                        .iter()
                        .enumerate()
                        .map(|(doc, scene)| (hive_id(doc), scene.doc)),
                ),
            )
            .await;
            let mut run = Run {
                hive,
                handle: &handle,
                live: (0..DOCS).map(|_| None).collect(),
                us,
                model,
            };
            for op in ops {
                // an await that nothing wakes is a hang of the stack, and is reported with the
                // operation it hung on
                tokio::time::timeout(DEADLINE * 2, run.step(op))
                    .await
                    .unwrap_or_else(|_| panic!("{op:?} did not complete in {:?}", DEADLINE * 2));
            }
            for doc in 0..DOCS {
                tokio::time::timeout(DEADLINE * 2, run.stop(doc))
                    .await
                    .unwrap_or_else(|_| {
                        panic!("document {doc} did not stop at the end of the run")
                    });
            }
            let Run { hive, .. } = run;
            tokio::time::timeout(DEADLINE * 2, hive.finish_loops())
                .await
                .unwrap_or_else(|_| panic!("the hive's loops did not end"));
            drop(handle);
        })
        .await;
        assert!(matches!(exit, Exit::Closed));
    }
}

/// The cases a run checks: few by default, as each is a whole hive over a database, and
/// `PROPTEST_CASES` says otherwise.
fn config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|cases| cases.parse().ok())
        .unwrap_or(24);
    ProptestConfig {
        cases,
        ..ProptestConfig::default()
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn generated_operations_over_the_real_stack_agree_with_a_plain_automerge_document_long_test(
        ops in proptest::collection::vec(op(), 1..24),
    ) {
        // `RUST_LOG_TEST=warn` shows why keyhive refused an encryption (the `Denied` of a flake)
        if std::env::var_os("RUST_LOG_TEST").is_some() {
            utils_rs::testing::setup_tracing_once();
        }
        // A case runs on a thread of its own so that a blocked one fails the test: a deadlock on
        // this thread is invisible to the deadlines inside `run`, which are awaited on it.
        let (done, finished) = std::sync::mpsc::channel();
        let case = format!("{ops:?}");
        std::thread::spawn(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| local(run(ops))));
            // the receiver is gone once the case was reported hung
            done.send(outcome).ok();
        });
        match finished.recv_timeout(CASE_DEADLINE) {
            Ok(Ok(())) => {}
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(_) => panic!("a case blocked its thread for {CASE_DEADLINE:?}: {case}"),
        }
    }
}

/// The shrunk sequences of two failures the generator found, pinned as plain cases so that they
/// are read and run without the generator. A peer is added, writes are made, and a remote commit
/// arrives from the founder; a write was then refused (`Denied`), because keyhive said `NotLoaded`.
/// The cause was the generator's own scene: its three test documents were ONE keyhive document, so
/// the machine of one view believed the document loaded after the instance had evicted it for a
/// sibling view (an individual has one view of a keyhive document, which the driver now enforces,
/// see `individuals.rs`). Each test document is now its own keyhive document, and these cases pass.
#[test]
fn a_checkpoint_after_a_membership_change_and_a_remote_commit_finds_its_document_loaded() {
    local(run(vec![
        Op::Add(0),
        Op::Write(0, Edit::Put(0, Val::Empty)),
        Op::Remote(1, Val::Bytes(vec![164])),
    ]));
}

#[test]
fn a_checkpoint_after_a_remote_commit_and_a_membership_change_finds_its_document_loaded() {
    local(run(vec![
        Op::Write(1, Edit::Put(0, Val::Empty)),
        Op::Add(0),
        Op::Remote(2, Val::Bytes(vec![164])),
        Op::Subscribe(2),
        Op::Write(
            1,
            Edit::Splice {
                at: 45,
                del: 5,
                ins: "rtf  vcluwzm i".into(),
            },
        ),
        Op::Write(0, Edit::Put(2, Val::Short("w".into()))),
    ]));
}
