//! The [`Cipher`] contract against content a peer wrote, run on both implementations. The parent
//! module's scripts are about this node's own writes; what is checked here is what the node can
//! and cannot open of someone else's: content from before its grant, content under an epoch it
//! cannot derive, content after its revocation, batches opened through a descendant's ancestor
//! keys, the keys it remembers, and what a refusal leaves behind.
//!
//! A script is a sequence of [`Fo`]s over a history of automerge changes. The real subject has a
//! founder peer write them on its own keyhive, grant and revoke the node, and send it events when
//! the script says so ([`Fo::Deliver`]). The fake cannot grow keyhive's membership, so the runner
//! tells it what keyhive answers ([`FakeStage`]): which of the peer's items are closed to the node,
//! whether the node has any definition of the document at all, whether it was revoked. That is a
//! model, and it is what is under test: when real keyhive answers differently the two traces
//! differ, and the model is wrong (any divergence is a bug in the fake).
//!
//! What real keyhive does that is not obvious, and the model reproduces: content the peer wrote
//! before the node was granted opens once the grant arrives (an invitation carries what the
//! group's earlier key material needs), so content closed to a member is only content under an
//! epoch concurrent with its grant ([`Fo::WriteConcurrent`]), which is GAP4. That content is in
//! real keyhive's own shape: an editor rotates its key and writes under that update while the
//! founder grants the node, neither having seen the other, so the invitation wraps nothing of the
//! epoch. It stays closed until a member that holds both writes (any write, a checkpoint or not:
//! its rotation follows both and wraps the old secret for the whole tree) and the node is sent that
//! write's update, and then it opens by itself, named by a descendant or not. A node that was
//! revoked before it was ever sent the document's membership has no definition of the document, and
//! keyhive refuses what it is asked of it rather than answering that it has no key.

use std::collections::BTreeSet;

use automerge::transaction::Transactable;
use keyhive_codec::traits::Encode;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;

use super::Opened;
use super::Strict;
use super::plain_of;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Plain;
use crate::cipher::Refused;
use crate::cipher::Sealed;
use crate::executor::suite::fixture_individual;
use crate::executor::suite::fresh_db;
use crate::keyhive_driver::tests::world::DOC;
use crate::keyhive_driver::tests::world::Mine;
use crate::keyhive_driver::tests::world::Peer;
use crate::keyhive_driver::tests::world::Scene;
use crate::keyhive_driver::tests::world::World;
use crate::keyhive_driver::tests::world::driven;
use crate::keyhive_driver::tests::world::introduction;
use crate::keyhive_driver::tests::world::peer;
use crate::keyhive_driver::tests::world::quick;
use crate::keyhive_driver::tests::world::sync;
use crate::tests::MAGIC;
use crate::tests::MASK;

const SOURCE: u64 = 7;

/// One step of a script. Changes are numbered in the order they are made, by [`Fo::Write`],
/// [`Fo::WriteConcurrent`] and [`Fo::Prepare`] alike.
#[derive(Debug, Clone)]
enum Fo {
    /// The peer writes the next change on top of changes `over`.
    Write { over: Vec<usize> },
    /// The peer writes the next change (it has no predecessors) under an epoch the node cannot
    /// derive: one concurrent with the node's grant, which the invitation does not cover. Its
    /// key is reachable only through a later write that follows both (the epoch it starts wraps
    /// the secret) or through a later change that names it.
    WriteConcurrent,
    /// The peer writes a checkpoint of changes `over`: a commit whose parents are those changes,
    /// whose plaintext is the marker no change has (what an editor holding them writes when a
    /// member cannot derive their epoch).
    Checkpoint { over: Vec<usize> },
    /// The peer makes the node a member of the document (it can write).
    Grant,
    /// The peer takes the node's standing away.
    Revoke,
    /// The peer adds a third party to the document: a membership change that is not about the
    /// node, which blanks the group's key tree, so the peer's next write rotates.
    AddOther,
    /// Everything the peer has done so far reaches the node (what a revoked node is sent is
    /// nothing).
    Deliver,
    /// The node opens these changes (the peer's) as one batch, in this order.
    Decrypt { changes: Vec<usize> },
    /// The same, with a blob that is not keyhive's encoding at the end.
    DecryptWithGarbage { changes: Vec<usize> },
    /// The node encrypts the next change on top of changes `over`, and drops the preparation.
    Prepare { over: Vec<usize> },
    /// The node reads the document again from its rows, as after a restart.
    Reload,
}

/// What a step answered, in terms both subjects share.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Said {
    Done,
    /// Each item opened to its plaintext (`Some(true)`), to something else, or has no key (`None`).
    Opened(Vec<Option<bool>>),
    OpenRefused,
    Prepared(bool),
}

/// The peer, as the node meets it: what it writes, and what it does to the node's standing.
trait Stage {
    fn cipher(&self) -> &impl Cipher;
    /// The individual the node's document is a view of, which is who writes it.
    fn who(&self) -> IndividualId;
    /// The peer writes `plain`, whose predecessors are its parents: the blob that is stored.
    /// `concurrent` is [`Fo::WriteConcurrent`].
    async fn write(&mut self, plain: &Plain, concurrent: bool) -> Sealed;
    async fn grant(&mut self);
    async fn revoke(&mut self);
    async fn add_other(&mut self);
    async fn deliver(&mut self);
    async fn reload(&mut self);
    /// Called before the node is asked something: a subject that has to be told what its
    /// standing makes of the content does so here.
    fn about_to_ask(&mut self);
}

/// The changes of a script, each with the state of its history after it so that the next one can
/// build on any of them.
struct History {
    states: Vec<automerge::AutoCommit>,
    plains: Vec<Plain>,
}

impl History {
    fn new() -> Self {
        Self {
            states: Vec::new(),
            plains: Vec::new(),
        }
    }

    /// A change on top of changes `over` (none: the first of a history of its own).
    fn make(&mut self, over: &[usize]) -> Plain {
        let mut doc = match over.split_first() {
            Some((first, rest)) => {
                let mut doc = self.states[*first].clone();
                for other in rest {
                    doc.merge(&mut self.states[*other].clone())
                        .expect("histories merge");
                }
                doc
            }
            None => automerge::AutoCommit::new(),
        };
        doc.put(
            automerge::ROOT,
            format!("k{}", self.plains.len()),
            "v".repeat(40),
        )
        .expect("a put");
        doc.commit();
        let plain = plain_of(&doc.get_last_local_change().expect("the change just made"));
        self.states.push(doc);
        self.plains.push(plain.clone());
        plain
    }

    /// A checkpoint of changes `over`, numbered like a change (its state is the empty document:
    /// nothing is made on top of a checkpoint).
    fn checkpoint(&mut self, over: &[usize]) -> Plain {
        let covered = over
            .iter()
            .map(|change| self.plains[*change].head)
            .collect();
        // (the epoch only names the commit: what opens is decided by the keyhive writer's real
        // rotation under it, not by the id, so a constant will do here)
        let plain = crate::cipher::checkpoint_of(&BTreeSet::from([[0xc0; 32]]), covered);
        self.states.push(automerge::AutoCommit::new());
        self.plains.push(plain.clone());
        plain
    }
}

/// Run `script` on `stage`, answering what each step said.
async fn play<S: Stage>(stage: &mut S, script: &[Fo]) -> Vec<Said> {
    let mut history = History::new();
    // the stored item of each of the peer's changes
    let mut sealed: Vec<Option<Sealed>> = Vec::new();
    let mut said = Vec::new();
    for step in script {
        let answer = match step {
            Fo::Write { over } => {
                let plain = history.make(over);
                sealed.push(Some(stage.write(&plain, false).await));
                Said::Done
            }
            Fo::WriteConcurrent => {
                let plain = history.make(&[]);
                sealed.push(Some(stage.write(&plain, true).await));
                Said::Done
            }
            Fo::Checkpoint { over } => {
                let plain = history.checkpoint(over);
                sealed.push(Some(stage.write(&plain, false).await));
                Said::Done
            }
            Fo::Grant => {
                stage.grant().await;
                Said::Done
            }
            Fo::Revoke => {
                stage.revoke().await;
                Said::Done
            }
            Fo::AddOther => {
                stage.add_other().await;
                Said::Done
            }
            Fo::Deliver => {
                stage.deliver().await;
                Said::Done
            }
            Fo::Reload => {
                stage.reload().await;
                Said::Done
            }
            Fo::Decrypt { changes } | Fo::DecryptWithGarbage { changes } => {
                let mut items: Vec<Sealed> = changes
                    .iter()
                    .map(|change| sealed[*change].clone().expect("a change of the peer's"))
                    .collect();
                if matches!(step, Fo::DecryptWithGarbage { .. }) {
                    items.push(Sealed {
                        kind: Kind::Commit,
                        head: CommitId::new([0xEE; 32]),
                        parents: BTreeSet::new(),
                        blob: vec![1, 2, 3],
                    });
                }
                stage.about_to_ask();
                match stage.cipher().decrypt(DOC, items).await {
                    Ok(opened) => Said::Opened(
                        opened
                            .into_iter()
                            .zip(changes)
                            .map(|(opened, change)| match opened {
                                Opened::Plain(bytes) => {
                                    Some(bytes == history.plains[*change].bytes)
                                }
                                Opened::NoKey => None,
                            })
                            .collect(),
                    ),
                    Err(Refused) => Said::OpenRefused,
                }
            }
            Fo::Prepare { over } => {
                let plain = history.make(over);
                sealed.push(None);
                stage.about_to_ask();
                match stage
                    .cipher()
                    .prepare_encrypt(DOC, stage.who(), vec![plain])
                    .await
                {
                    Ok(prepared) => {
                        stage.cipher().settle(prepared.token, false);
                        Said::Prepared(true)
                    }
                    Err(Refused) => Said::Prepared(false),
                }
            }
        };
        said.push(answer);
    }
    said
}

/// The real keyhive: a founder peer that knows the node, and the driver.
struct RealStage<'a> {
    handle: &'a Mine,
    world: &'a World<Database>,
    scene: &'a Scene,
    /// The events of the founder the node has been sent.
    known: BTreeSet<[u8; 32]>,
    /// The third parties added so far.
    others: Vec<Peer>,
    /// The editor that writes in concurrent epochs ([`Fo::WriteConcurrent`]), once there is one,
    /// and after it every other write too: it holds the history. Founded by an invitation from
    /// the founder before the node is granted, it then does what an offline writer does in real
    /// keyhive: rotates its own key and writes under that update while the founder grants the
    /// node, neither having seen the other (the shape of `keys.rs`'s
    /// `a_head_under_a_concurrent_epoch_opens_once_an_editor_who_holds_both_writes`).
    editor: Option<Peer>,
}

impl RealStage<'_> {
    /// The editor, founded now if there is none: a member with `Edit` that the founder and the
    /// node both know, in sync with the founder as of now.
    async fn editor(&mut self) -> &Peer {
        if self.editor.is_none() {
            let editor = peer().await;
            for event in introduction(&editor).await {
                self.scene
                    .founder
                    .receive_static_event(event)
                    .await
                    .unwrap();
            }
            self.scene
                .founder
                .add_member(editor.id(), self.scene.doc, Power::Edit)
                .await
                .expect("the founder adds the editor");
            self.world.introduce_us_to(&editor).await;
            sync(&self.scene.founder, &editor).await;
            self.editor = Some(editor);
        }
        self.editor.as_ref().expect("founded above")
    }
}

impl Stage for RealStage<'_> {
    fn cipher(&self) -> &impl Cipher {
        self.handle
    }

    fn who(&self) -> IndividualId {
        self.handle.us
    }

    async fn write(&mut self, plain: &Plain, concurrent: bool) -> Sealed {
        let preds: Vec<[u8; 32]> = plain
            .parents
            .iter()
            .map(|parent| *parent.as_bytes())
            .collect();
        let doc = self.scene.doc;
        let blob = if concurrent {
            assert!(preds.is_empty(), "a concurrent write has no predecessors");
            // An editor writes under an update of its own, which the founder's grant of the node
            // has not seen (the grant is made without syncing), so the node's invitation wraps
            // nothing of the epoch the write is under: GAP4 as real keyhive makes it.
            let editor = self.editor().await;
            editor
                .force_pcs_update(doc)
                .await
                .expect("the editor rotates its key");
            editor
                .try_encrypt_content(doc, plain.head.as_bytes(), &[], &plain.bytes)
                .await
                .expect("the editor encrypts")
                .encrypted_content()
                .encode()
                .into_bytes()
        } else if self.editor.is_some() {
            // The editor holds the history, and a write of it after the founder's grant has seen
            // the grant: its write rotates under an update after both, which is what closes the
            // gap for the node once it is sent.
            let editor = self.editor.as_ref().expect("checked");
            sync(&self.scene.founder, editor).await;
            editor
                .try_encrypt_content(doc, plain.head.as_bytes(), &preds, &plain.bytes)
                .await
                .expect("the editor encrypts")
                .encrypted_content()
                .encode()
                .into_bytes()
        } else {
            self.scene
                .founder
                .try_encrypt_content(doc, plain.head.as_bytes(), &preds, &plain.bytes)
                .await
                .expect("the founder encrypts")
                .encrypted_content()
                .encode()
                .into_bytes()
        };
        Sealed {
            kind: Kind::Commit,
            head: plain.head,
            parents: plain.parents.clone(),
            blob,
        }
    }

    async fn grant(&mut self) {
        self.world.grant(self.scene, Power::Edit).await;
    }

    async fn revoke(&mut self) {
        self.scene
            .founder
            .revoke_member(
                self.world.identifier(),
                false,
                MemberedId::DocumentId(self.scene.doc),
            )
            .await
            .expect("the founder revokes the node");
    }

    async fn add_other(&mut self) {
        let other = peer().await;
        for op in &other.identity().await.prekey_ops {
            self.scene.founder.receive_prekey_op(op).await.unwrap();
        }
        let who: Identifier = other.id().into();
        self.scene
            .founder
            .add_member(who, self.scene.doc, Power::Read)
            .await
            .expect("the founder adds a third party");
        // the node learns of the party from its introduction
        self.handle
            .ingest(SOURCE, &introduction(&other).await)
            .await
            .unwrap();
        self.others.push(other);
    }

    async fn deliver(&mut self) {
        // the founder serves the node what it holds, which includes the editor's updates once it
        // has been sent them
        if let Some(editor) = &self.editor {
            sync(editor, &self.scene.founder).await;
        }
        let fresh: Vec<StaticEvent<_>> = self
            .scene
            .founder
            .events_for_agent(self.world.identifier())
            .await
            .expect("the founder serves the node")
            .into_iter()
            .filter(|(digest, _)| self.known.insert((*digest).into()))
            .map(|(_, event)| StaticEvent::from(event))
            .collect();
        if !fresh.is_empty() {
            self.handle.ingest(SOURCE, &fresh).await.unwrap();
        }
    }

    async fn reload(&mut self) {
        self.handle.evict(DOC);
    }

    fn about_to_ask(&mut self) {}
}

/// The fake, told what keyhive answers. A change the peer writes is a blob this cipher did not
/// make (as another node's would be). Whether it opens is the model:
///
/// - A write rotates the peer's leaf, and so starts an epoch, when the group's membership changed
///   since its last write (any grant, revocation or addition) and the first write ever. The
///   epoch's other writes are under the same key. An item is closed to the node if its epoch is
///   one that began after the node's revocation, one whose starting write the node has not been
///   sent (the update operation travels in the events), or one concurrent with the grant
///   (GAP4: the invitation wraps only what its adder could derive) *and not yet closed by a later
///   epoch*: a write after the grant starts an epoch whose update follows both the old epoch and
///   the grant, and wraps the old secret for every member of the tree, so once the node has been
///   sent that update the old content opens by itself, named by a descendant or not (the editor's
///   later write, or its checkpoint, is such a write).
/// - The peer serves a node that is not a member nothing, so what a revoked node was not sent
///   before its revocation stays unsent.
/// - The document is unknown if the node was never sent anything as a member.
/// - The node's writes are refused once its revocation was sent.
struct FakeStage {
    strict: Strict,
    /// Whether the peer currently counts the node a member, and whether it revoked it.
    member: bool,
    revoked: bool,
    /// Steps taken.
    clock: usize,
    /// When the node was last sent events while it was a member; zero if it never was.
    served: usize,
    /// When the node was last granted; zero if it never was.
    granted: usize,
    /// The membership changed since the peer's last write.
    dirty: bool,
    /// The peer's current epoch: when its first write was, and whether it began after a revocation.
    epoch: Option<(usize, bool)>,
    /// For each change of the peer: its head, whether it is under an epoch concurrent with the
    /// grant, and its epoch.
    written: Vec<(CommitId, bool, (usize, bool))>,
    revocation_sent: bool,
}

impl FakeStage {
    async fn new() -> Self {
        Self {
            strict: Strict::new().await,
            member: false,
            revoked: false,
            clock: 0,
            served: 0,
            granted: 0,
            dirty: true,
            epoch: None,
            written: Vec::new(),
            revocation_sent: false,
        }
    }
}

impl Stage for FakeStage {
    fn cipher(&self) -> &impl Cipher {
        &self.strict.cipher
    }

    fn who(&self) -> IndividualId {
        fixture_individual()
    }

    async fn write(&mut self, plain: &Plain, concurrent: bool) -> Sealed {
        self.clock += 1;
        if self.dirty {
            self.epoch = Some((self.clock, self.revoked));
            self.dirty = false;
        }
        let epoch = self.epoch.expect("a write has an epoch");
        self.written.push((plain.head, concurrent, epoch));
        let mut blob = MAGIC.to_vec();
        blob.extend(plain.bytes.iter().map(|byte| byte ^ MASK));
        Sealed {
            kind: Kind::Commit,
            head: plain.head,
            parents: plain.parents.clone(),
            blob,
        }
    }

    async fn grant(&mut self) {
        self.clock += 1;
        self.member = true;
        self.granted = self.clock;
        self.dirty = true;
    }

    async fn revoke(&mut self) {
        self.clock += 1;
        self.member = false;
        self.revoked = true;
        self.dirty = true;
    }

    async fn add_other(&mut self) {
        self.clock += 1;
        self.dirty = true;
    }

    async fn deliver(&mut self) {
        self.clock += 1;
        if self.member {
            self.served = self.clock;
        } else if self.revoked && self.served > 0 {
            self.revocation_sent = true;
        }
    }

    async fn reload(&mut self) {}

    fn about_to_ask(&mut self) {
        // an epoch that began after the grant and whose starting write the node was sent: its
        // update follows the grant and every epoch before it
        let closes_the_gap = self
            .written
            .iter()
            .any(|(_, _, (began, after_revocation))| {
                *began > self.granted && *began <= self.served && !*after_revocation
            });
        let closed = self
            .written
            .iter()
            .filter(|(_, concurrent, (began, after_revocation))| {
                (*concurrent && !closes_the_gap) || *after_revocation || *began > self.served
            })
            .map(|(head, _, _)| *head)
            .collect();
        let cipher = &self.strict.cipher;
        *cipher.withheld_commits.lock().unwrap() = closed;
        let mut unknown = cipher.unknown.lock().unwrap();
        if self.served == 0 {
            unknown.insert(DOC);
        } else {
            unknown.remove(&DOC);
        }
        if self.revocation_sent {
            cipher.revoked.lock().unwrap().insert(DOC);
        }
    }
}

/// What real keyhive said to `script`.
async fn real_run(script: &[Fo]) -> Vec<Said> {
    let world = World::on(fresh_db().await).await;
    let scene = world.unshared().await;
    driven(&world, quick(), async |handle, _| {
        handle.name_doc(DOC, scene.doc).await;
        play(
            &mut RealStage {
                handle: &handle,
                world: &world,
                scene: &scene,
                known: BTreeSet::new(),
                others: Vec::new(),
                editor: None,
            },
            script,
        )
        .await
    })
    .await
    .0
}

/// Run `script` on both subjects and answer what they said, after checking that they agree.
async fn both(script: &[Fo]) -> Vec<Said> {
    let fake = play(&mut FakeStage::new().await, script).await;
    let real = real_run(script).await;
    assert_eq!(
        fake,
        real,
        "the fake and the real cipher disagree:\n{}",
        script
            .iter()
            .zip(fake.iter().zip(&real))
            .enumerate()
            .map(|(at, (step, (fake, real)))| format!(
                "{at}: {step:?}\n    fake {fake:?}\n    real {real:?}\n"
            ))
            .collect::<String>()
    );
    real
}

fn write(over: &[usize]) -> Fo {
    Fo::Write {
        over: over.to_vec(),
    }
}

fn prepare(over: &[usize]) -> Fo {
    Fo::Prepare {
        over: over.to_vec(),
    }
}

fn decrypt(changes: &[usize]) -> Fo {
    Fo::Decrypt {
        changes: changes.to_vec(),
    }
}

/// Content the peer wrote before the node's grant opens once the grant arrives, with or without a
/// later write that names it.
#[tokio::test(flavor = "current_thread")]
async fn content_from_before_the_grant_opens_when_the_grant_arrives() {
    let said = both(&[
        write(&[]),
        Fo::AddOther,
        write(&[]),
        Fo::Grant,
        write(&[0]),
        Fo::Deliver,
        decrypt(&[0]),
        decrypt(&[1]),
        decrypt(&[2, 1, 0]),
    ])
    .await;
    assert_eq!(said[6], Said::Opened(vec![Some(true)]));
    assert_eq!(said[7], Said::Opened(vec![Some(true)]));
    assert_eq!(said[8], Said::Opened(vec![Some(true); 3]));
}

/// Content under an epoch the node cannot derive (the editor's update is concurrent with the
/// node's grant, GAP4) opens once an editor that holds both writes: the write rotates under an
/// update after both, which wraps the old secret for every member, so the node opens it once it
/// has been sent that update, alone or in a batch with the write that names it as a predecessor,
/// in whatever order the batch is. The key it learned is remembered, so a write of the node's own
/// can name the old content, and a read again from the rows keeps it.
#[tokio::test(flavor = "current_thread")]
async fn content_under_an_epoch_we_cannot_derive_opens_once_an_editor_who_holds_both_writes() {
    for batch in [[1, 0], [0, 1]] {
        let said = both(&[
            Fo::WriteConcurrent,
            Fo::Grant,
            write(&[0]),
            Fo::Deliver,
            decrypt(&[0]),
            decrypt(&batch),
            // remembered: a write on the old content names its key
            prepare(&[0]),
            Fo::Reload,
            prepare(&[0]),
        ])
        .await;
        assert_eq!(
            said[4],
            Said::Opened(vec![Some(true)]),
            "alone, from the later update"
        );
        assert_eq!(
            said[5],
            Said::Opened(vec![Some(true), Some(true)]),
            "{batch:?}"
        );
        assert_eq!(said[6], Said::Prepared(true));
        assert_eq!(said[8], Said::Prepared(true), "the key is durable");
    }
}

/// Once a batch has taught the node the key of old content (through a descendant's listing), the
/// content opens on its own from the learned key, and after a read again from the rows. The key is
/// durable, so it is not the batch that opens it. Real and the fake agree.
#[tokio::test(flavor = "current_thread")]
async fn old_content_opens_alone_once_its_key_was_learned_even_after_a_reload() {
    let said = both(&[
        Fo::WriteConcurrent,
        Fo::Grant,
        write(&[0]),
        Fo::Deliver,
        decrypt(&[1, 0]),
        decrypt(&[0]),
        Fo::Reload,
        decrypt(&[0]),
    ])
    .await;
    assert_eq!(said[4], Said::Opened(vec![Some(true), Some(true)]));
    assert_eq!(
        said[5],
        Said::Opened(vec![Some(true)]),
        "from the learned key"
    );
    assert_eq!(
        said[7],
        Said::Opened(vec![Some(true)]),
        "after a reload too"
    );
}

/// GAP4 closed (docs/scratch/big-hive-known-problems.md, P4): content under an epoch the node
/// cannot derive, with nothing descending from it, opens once an editor who holds it writes a
/// checkpoint of it (a commit whose parent it is and whose envelope carries its key). The
/// checkpoint is a write like any other, so what closes the gap is the rotation it makes after
/// both the epoch and the grant, which travels to the node in the events: the content opens before
/// the checkpoint's own item is read, and the key it learned lets a write name it. This is the
/// shape the Document machine's `Command::Cover` exists to produce when nobody else writes.
#[tokio::test(flavor = "current_thread")]
async fn a_checkpoint_of_the_old_content_opens_it_though_nothing_descends_from_it() {
    let said = both(&[
        Fo::WriteConcurrent,
        Fo::Grant,
        Fo::Checkpoint { over: vec![0] },
        Fo::Deliver,
        decrypt(&[0]),
        decrypt(&[1, 0]),
        decrypt(&[0]),
        prepare(&[0]),
    ])
    .await;
    assert_eq!(
        said[4],
        Said::Opened(vec![Some(true)]),
        "alone, before the checkpoint is read: its update was sent with the events"
    );
    assert_eq!(said[5], Said::Opened(vec![Some(true), Some(true)]));
    assert_eq!(said[6], Said::Opened(vec![Some(true)]), "learned");
    assert_eq!(said[7], Said::Prepared(true));
}

/// The gap is closed by what is *sent*, not by what is written: with no later write at all (no
/// editor that holds the content has written anything since the grant) content under an epoch the
/// node cannot derive stays closed, and a write on it is refused: its key is not held. The first
/// write after, once sent, opens it.
#[tokio::test(flavor = "current_thread")]
async fn until_a_later_write_is_sent_the_old_content_stays_closed_and_unlearned() {
    let said = both(&[
        Fo::WriteConcurrent,
        Fo::Grant,
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[0]),
        Fo::Checkpoint { over: vec![0] },
        decrypt(&[0]),
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[0]),
    ])
    .await;
    assert_eq!(said[3], Said::Opened(vec![None]));
    assert_eq!(said[4], Said::Prepared(false));
    assert_eq!(
        said[6],
        Said::Opened(vec![None]),
        "written but not sent: the node cannot know of it"
    );
    assert_eq!(said[8], Said::Opened(vec![Some(true)]), "sent");
    assert_eq!(said[9], Said::Prepared(true));
}

/// What a later write names does not matter to the gap: a write that names nothing, written
/// after the grant and sent, closes it just as the one that names the content.
#[tokio::test(flavor = "current_thread")]
async fn a_later_write_that_names_nothing_closes_the_gap_too() {
    let said = both(&[
        Fo::WriteConcurrent,
        Fo::Grant,
        write(&[]),
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[0]),
    ])
    .await;
    assert_eq!(said[4], Said::Opened(vec![Some(true)]));
    assert_eq!(said[5], Said::Prepared(true));
}

/// A descendant read in an earlier batch opens its ancestor when the ancestor arrives in a later
/// batch (the listing it carried is remembered), and the key is then held for a write. The key
/// learned is durable: asked alone again, and after a reload, the content stays open.
#[tokio::test(flavor = "current_thread")]
async fn a_descendant_read_earlier_opens_its_ancestor_when_that_arrives_later() {
    let said = both(&[
        Fo::WriteConcurrent,
        Fo::Grant,
        write(&[0]),
        Fo::Deliver,
        decrypt(&[1]),
        prepare(&[0]),
        decrypt(&[0]),
        prepare(&[0]),
        decrypt(&[0]),
        Fo::Reload,
        decrypt(&[0]),
    ])
    .await;
    assert_eq!(said[4], Said::Opened(vec![Some(true)]));
    assert_eq!(said[5], Said::Prepared(false), "not arrived, no key yet");
    assert_eq!(
        said[6],
        Said::Opened(vec![Some(true)]),
        "the listing opens it"
    );
    assert_eq!(said[7], Said::Prepared(true));
    assert_eq!(
        said[8],
        Said::Opened(vec![Some(true)]),
        "the key stays learned"
    );
    assert_eq!(
        said[10],
        Said::Opened(vec![Some(true)]),
        "after a reload too"
    );
}

/// Several closed items open through the one descendant that names them all, in any of the six
/// orders of the batch.
#[tokio::test(flavor = "current_thread")]
async fn several_closed_items_open_through_one_descendant_in_every_order() {
    for batch in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let said = both(&[
            Fo::WriteConcurrent,
            Fo::WriteConcurrent,
            Fo::Grant,
            write(&[0, 1]),
            Fo::Deliver,
            decrypt(&batch),
        ])
        .await;
        assert_eq!(
            said[5],
            Said::Opened(vec![Some(true); 3]),
            "order {batch:?}"
        );
    }
}

/// A missing key is an answer, in position: the items around it open.
#[tokio::test(flavor = "current_thread")]
async fn a_closed_item_is_no_key_in_position_and_the_rest_of_the_batch_opens() {
    // two writes before the grant open with it; the concurrent one has no later write to close it
    let said = both(&[
        write(&[]),
        write(&[]),
        Fo::WriteConcurrent,
        Fo::Grant,
        Fo::Deliver,
        decrypt(&[1, 2, 0]),
    ])
    .await;
    assert_eq!(said[5], Said::Opened(vec![Some(true), None, Some(true)]));
}

/// A blob that is not keyhive's encoding refuses the whole batch before any item is opened, so
/// the keys of the items before it are not kept either: a write naming one of them is refused.
#[tokio::test(flavor = "current_thread")]
async fn a_blob_that_is_not_keyhives_refuses_the_batch_and_keeps_no_key() {
    let said = both(&[
        Fo::Grant,
        write(&[]),
        Fo::Deliver,
        Fo::DecryptWithGarbage { changes: vec![0] },
        prepare(&[0]),
        decrypt(&[0]),
        prepare(&[0]),
    ])
    .await;
    assert_eq!(said[3], Said::OpenRefused);
    assert_eq!(
        said[4],
        Said::Prepared(false),
        "nothing was opened, nothing kept"
    );
    assert_eq!(said[5], Said::Opened(vec![Some(true)]));
    assert_eq!(
        said[6],
        Said::Prepared(true),
        "opened for real, the key is kept"
    );
}

/// Content the node opened is a predecessor it may name; content it never opened is not.
#[tokio::test(flavor = "current_thread")]
async fn opened_content_may_be_named_as_a_predecessor_and_unopened_content_may_not() {
    let said = both(&[
        Fo::Grant,
        write(&[]),
        write(&[]),
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[0]),
        prepare(&[1]),
        prepare(&[0, 1]),
    ])
    .await;
    assert_eq!(said[5], Said::Prepared(true));
    assert_eq!(said[6], Said::Prepared(false), "never opened");
    assert_eq!(
        said[7],
        Said::Prepared(false),
        "one of the two was never opened"
    );
}

/// After the node's revocation: content the peer wrote while the node was a member still opens
/// (and a key the node learned is not forgotten), content written afterwards has no key, and the
/// node cannot write, whatever it names.
#[tokio::test(flavor = "current_thread")]
async fn after_a_revocation_old_content_opens_new_content_does_not_and_writes_are_refused() {
    let said = both(&[
        Fo::Grant,
        write(&[]),
        Fo::Deliver,
        decrypt(&[0]),
        Fo::Revoke,
        write(&[0]),
        Fo::Deliver,
        decrypt(&[1]),
        decrypt(&[0]),
        decrypt(&[1, 0]),
        prepare(&[0]),
        prepare(&[]),
    ])
    .await;
    assert_eq!(said[3], Said::Opened(vec![Some(true)]));
    assert_eq!(
        said[7],
        Said::Opened(vec![None]),
        "written after the revocation"
    );
    assert_eq!(
        said[8],
        Said::Opened(vec![Some(true)]),
        "written while a member"
    );
    assert_eq!(said[9], Said::Opened(vec![None, Some(true)]));
    assert_eq!(said[10], Said::Prepared(false), "no standing to write");
    assert_eq!(said[11], Said::Prepared(false));
}

/// What the node can open after its revocation depends on what it was sent before it, not on when
/// the content was written: a write in an epoch whose starting write the node was sent opens
/// though that write was itself not sent (it needs no new key material), while a write that
/// starts an epoch the node was not sent does not (the peer serves a revoked node nothing).
#[tokio::test(flavor = "current_thread")]
async fn what_was_sent_before_the_revocation_opens_and_what_was_not_does_not() {
    let said = both(&[
        Fo::Grant,
        Fo::Deliver,
        write(&[]),
        Fo::Deliver,
        write(&[]),
        Fo::Revoke,
        Fo::Deliver,
        decrypt(&[0]),
        decrypt(&[1]),
    ])
    .await;
    assert_eq!(said[7], Said::Opened(vec![Some(true)]));
    assert_eq!(
        said[8],
        Said::Opened(vec![Some(true)]),
        "the same epoch as the one the node was sent"
    );

    // a write that starts an epoch the node was not sent before its revocation: the first write
    // after the grant rotates
    let said = both(&[
        Fo::Grant,
        Fo::Deliver,
        write(&[]),
        Fo::Revoke,
        Fo::Deliver,
        decrypt(&[0]),
    ])
    .await;
    assert_eq!(said[5], Said::Opened(vec![None]));
}

/// A node revoked before it was ever sent the document's membership has no definition of the
/// document: keyhive refuses to open or write anything of it, which is not the same answer as
/// having no key. (`Policy(DocumentNotFound)`: the case big_sync's reschedule waits out.)
#[tokio::test(flavor = "current_thread")]
async fn a_document_the_node_was_never_sent_is_refused_not_closed() {
    let said = both(&[
        write(&[]),
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[]),
        Fo::Grant,
        Fo::Revoke,
        Fo::Deliver,
        decrypt(&[0]),
        prepare(&[]),
    ])
    .await;
    assert_eq!(said[2], Said::OpenRefused);
    assert_eq!(said[3], Said::Prepared(false));
    assert_eq!(said[7], Said::OpenRefused);
    assert_eq!(said[8], Said::Prepared(false));
}
