//! What the drivers ask of the Keyhive boundary: encrypting a change for a document, opening
//! content that was encrypted for it, and settling an encryption once its commit is decided. The
//! boundary's own driver (the one that owns the keyhive instance and its lock) implements
//! [`Cipher`]; the [Document](crate::document::driver) and
//! [Write coordinator](crate::coordinator::driver) drivers call it and nothing else of keyhive.
//!
//! The trait is shaped by what a Document needs, not by what keyhive offers, so the boundary can
//! change how it reaches keyhive without touching the drivers:
//!
//! - **[`prepare_encrypt`](Cipher::prepare_encrypt)** encrypts a batch of changes, each as the
//!   content of one sedimentree commit, as ONE preparation, and changes no keyhive memory. It
//!   answers a ciphertext and a PCS update hash (the hash the stored blob is indexed by) per
//!   change, the key epoch the batch was made under, and the keyhive rows the commits must carry
//!   for it (the content keys, and a rotation's CGKA operation and secret when one was due).
//!   The caller commits those rows with the commits, in one transaction.
//! - **[`settle`](Cipher::settle)** says whether that commit landed (`applied`: keyhive applies the
//!   preparation, every change of the batch in order) or will not (dropped). Every preparation is
//!   settled exactly once.
//! - **[`decrypt`](Cipher::decrypt)** opens a batch of stored commits and fragments of one document. A commit
//!   whose key has not arrived is not an error: it comes back [`Opened::NoKey`], which is how a
//!   Document learns that it must park.
//!
//! A keyhive refusal (a writer without write access, say) is [`Refused`]. A storage failure is
//! not an answer at all: the boundary traps it (see the boundary machine) and never replies, so
//! the hive is torn down.
//!
//! # The contract
//!
//! What the real implementation ([`Handle`](crate::keyhive_driver::Handle), over keyhive) enforces
//! or relies on its callers for, so that a stand-in can be held to the same. The strict fake the
//! machines' tests use (`tests::FakeCipher`) implements every line, and the conformance suite
//! (`keyhive_driver::tests::conformance`: the node's own writes, and `conformance::foreign`: a
//! peer's content, grants and revocations) runs both against the same scripts, so a line that is
//! missing from the fake shows up as a disagreement. Tests that need no injected fault run on the
//! real one (`tests::real`); the fake stays for the faults keyhive cannot produce on demand. Where a rule is refused it is [`Refused`];
//! where the real implementation does not detect a violation (it relies on the caller), the fake
//! panics.
//!
//! **Encrypting** ([`prepare_encrypt`](Cipher::prepare_encrypt)):
//!
//! 1. *Each item's bytes are one change.* [`Plain::bytes`] is exactly one automerge change in chunk form
//!    (`Change::bytes`, which DEFLATEs a change over 256 bytes: ciphertext cannot be compressed
//!    afterwards, so the compression is done before). Concatenated changes are not a change and
//!    crash a reader (`LeftoverData`). The cipher does not look inside the bytes; the fake does.
//! 2. *`head` and `parents` are the change's own.* `head` is the change's hash and `parents` its
//!    dependencies, because keyhive stores the content's key under `head`, and a later write finds
//!    it by naming `head` among its predecessors.
//! 3. *Every predecessor's key is held, or is an earlier item of the batch.* keyhive's
//!    `prepare_encrypt_content` takes each parent's key from the earlier items of the same batch
//!    (items are prepared in order, each with the earlier ones handed to keyhive as `earlier`, so
//!    a parent that one of them wrote is found though nothing of it is stored yet) or else from
//!    the keys it holds: those of content it applied, opened, or finds stored for the document
//!    (`get_cached_content_key`, which a commit's [`KeyhiveRows::content_keys`] row puts there).
//!    A parent that is neither is refused (`NoKeyForPredecessor`), which is [`Refused`]. A
//!    key is held once the parent's commit landed (the row is stored) or it was applied; a
//!    preparation that is only prepared holds nothing, except for the items of its own batch. So
//!    a batch is prepared only after the in-hive predecessors outside it have landed: the Document
//!    machine keeps one batch of a document between preparation and settle, and the Keyhive
//!    boundary holds a document's next preparation until the apply of the one before has ended
//!    (its law 10). A rotation by an earlier item of the batch does not make a later one stale:
//!    they are applied in order, as one.
//! 4. *Preparing changes no keyhive memory*, so it can be dropped without a trace; only the
//!    keyhive's CGKA catch-up that a write needs (replayed operations, a refreshed prekey) is
//!    reported in the rows (`rows.cgka_ops`, `rows.key_pairs`) for the commit to carry.
//!
//! **4a.** *A fragment is a second encryption of the same content.* When [`Plain::fragment`] is set
//!    the change heads a fragment, and the preparation also answers its slot of [`Prepared::fragments`]: the
//!    bundle encrypted under the change's own application secret (same content reference, same
//!    predecessors, hence the same key), with the change's predecessors' keys in its envelope.
//!    Keyhive derives a block's key from its content reference and predecessors alone, so no new
//!    key is made and no row is added; the blob is indexed by the change's PCS update hash. In a batch every item may carry a fragment, built from the live document after that item's change and encrypted under that item's own key in the batch's one call.
//!    Encrypting under the head's key (and not under a fresh key for the fragment's boundary) is
//!    what lets a reader who only ever sees the fragment learn the head's key, which a later
//!    write needs to name the head as a predecessor once the head's loose commit is minimized
//!    away.
//!
//! **Epochs.** [`Prepared::epoch`] is the document's key epoch at the moment of preparation: how
//! many CGKA operations the store holds for it, which only grows and moves with each operation
//! the store takes in (a membership change's, an ingest's, and the rotation a preparation made
//! when its commit lands, which is among its rows). The commit executor compares it with the
//! store's at commit time and answers stale if it moved, so a preparation made before a membership
//! change, or before another preparation's rotation landed, is never committed, and a stale one is
//! settled as dropped and prepared again.
//!
//! *Rotation.* A write rotates the writer's leaf whenever keyhive cannot derive the document's
//! current root secret: on the first write, and on the first after each membership change (which
//! blanks the tree above the changed leaf). The rotation is a CGKA operation among the rows, so the
//! epoch moves by one when that commit lands, and a preparation made while a landed rotation is
//! not yet applied rotates again. A membership change, Add or Revoke, moves the epoch by one.
//!
//! **Settling** ([`settle`](Cipher::settle)):
//!
//! 5. *Exactly once.* Every preparation is settled once, after its answer. A token that was never
//!    prepared, or was settled already, is a bug of the caller; the machine behind the real
//!    implementation panics on it (`settling a preparation that is held`).
//! 6. *Applied only after the commit landed.* `applied` is the caller's word that the commit that
//!    carries the preparation's rows (its content key, its rotation) is durable; keyhive then
//!    makes the preparation current in memory, and the content's key is held. Applying a
//!    preparation whose commit did not land keeps a key and a rotation that no store has, which a
//!    restart forgets. A commit whose outcome is undecided is neither: the caller reads the store
//!    to learn which. This is the caller's obligation: the real
//!    implementation does not check it (a read of the store on every settle would be IO on a hot
//!    path to catch a caller bug), and the fake does (`FakeCipher::audit`). A preparation whose document's CGKA group moved since it was prepared is
//!    refused by keyhive when applied; the real implementation then reloads the document from the
//!    rows, which hold the key and the rotation, so the content opens either way (rule 9a).
//! 7. *Dropped leaves no memory of it, and does not claim that the commit did not land.*
//!    `applied: false` forgets the preparation in memory: no key, no rotation. It is not a claim that the
//!    commit failed: one whose outcome was lost is dropped, and may have landed. What a landed
//!    commit needs to be opened is in its rows, so a dropped preparation that carried a rotation
//!    (`rows.cgka_ops` not empty) has its document read again from the rows before the next call
//!    for it (rule 9a). Settle never blocks and never answers; a loop that has gone ignores it.
//!
//! **Decrypting** ([`decrypt`](Cipher::decrypt)):
//!
//! 8. *Items are stored items.* [`Sealed::blob`] is what [`Prepared::ciphertexts`] made (or what
//!    another node's keyhive made for the same document), with `head` and `parents` of its
//!    commit. A blob that is not keyhive's encoding is [`Refused`]; a store error is a trap.
//!    A fragment's blob is opened exactly as a commit's: it is encrypted under its head's content
//!    key (see rule 4a), so its header names the head as its content reference and the same key
//!    opens it. The plaintext is the automerge bundle.
//! 9. *A missing key is an answer.* Content whose key keyhive cannot derive (the encryption was
//!    made under a CGKA update this instance has not received) is [`Opened::NoKey`], in position,
//!    which is how a Document parks; it is neither an error nor a refusal. This includes a write's
//!    own content between its commit landing and its apply: a rotation (`rows.cgka_ops` not empty)
//!    is a CGKA operation the instance holds only once the preparation is applied, so until then
//!    even the content it made answers [`Opened::NoKey`] (the stored row holds the content key for
//!    a later predecessor, law 3, not the root secret to open with) until the preparation is settled,
//!    which is applied or a reload from the rows (rule 9a).
//!
//! **9a.** *What a landed commit needs to be opened is durable with it, so any reload opens it.*
//!     The commit's transaction carries the rotation's CGKA operation (`rows.cgka_ops`), the leaf
//!     secret that operation was made with (`rows.key_pairs`) and the content key; none of it depends on
//!     the preparation being applied. Keyhive's memory takes the rotation in only at the apply, so
//!     until then, and after a reload that did not read these rows, the content answers
//!     [`Opened::NoKey`]. Reading the document again from the rows (the real implementation
//!     evicts it) rebuilds the CGKA graph from the stored operations and adopts the stored leaf
//!     secrets, which opens the content, and it happens on every path that leaves memory behind the
//!     rows:
//!     - a membership change (Add or Revoke) that ran after a rotating preparation's commit landed and
//!       before it was applied: the two are concurrent CGKA operations, the apply is refused, the
//!       document is reloaded, and the write opens afterwards, for the author as for the other
//!       members (the rotation is among the rows they are served);
//!     - a preparation settled as dropped that carried a rotation, whether its commit landed or not (a
//!       lost outcome is reported failed): the document is reloaded, and a write that did land opens.
//!     Until the reload, and while the preparation is held, the content is [`Opened::NoKey`].
//!     A reload waits for the preparations of the document that are still held, and so does
//!     the next call for it.
//!     A ciphertext opens with the rotation it was made under, which only a landed commit has in the rows:
//!     of two preparations of one change, only the one whose commit landed opens.
//!
//! 10. *Opening stores the key.* The key of opened content is kept, so a later write can name it as
//!     a predecessor. A blob that is not keyhive's encoding refuses the batch before any item is
//!     opened; any other refusal ends it, the items before it were opened and their keys kept.
//!
//! **10a.** *A batch opens causally.* An item whose key keyhive cannot derive from the CGKA group
//!     opens if another item of the batch that opens lists it among its `parents` (a write's
//!     envelope carries the key of each predecessor it names), or one that opened that way does:
//!     content written concurrently with the reader's grant opens through a later write. The
//!     order of the batch does not matter, and the key learned is kept as any other (rule 10).
//!     What an item that opened lists for content that has no key yet (and is in no batch) is
//!     remembered while the cipher lives, so the content opens when it arrives in a later batch
//!     that holds nothing that names it. A key that opened content this way is kept (apart from
//!     the keys of content the cipher wrote, which open nothing until their rotation is applied,
//!     rule 9) and opens that content on its own from then on, a reload included. Old big_repo did this with keyhive's causal decrypt over
//!     the whole stored ciphertext set; per-item opening lost it.
//!
//! 11. *The plaintext is whatever was encrypted.* A peer may encrypt anything; the cipher returns
//!     it as it is, and the caller parses it.
//!
//! 12. *Standing decides what is refused and what has no key.* A document the instance holds no
//!     definition of (it was never sent a membership that made the node a member, or was revoked
//!     before it was sent one) is [`Refused`] for a decryption and for an encryption alike, which
//!     is not the answer that a key has not arrived ([`Opened::NoKey`]). Once its membership
//!     arrived, content written before the grant opens (the invitation carries what the group's
//!     earlier key material needs); what stays closed is content under an epoch the instance has not
//!     been sent the key material of (a write that rotated and whose update has not arrived, one
//!     concurrent with the grant, one after the instance's revocation), and that is
//!     [`Opened::NoKey`]. After a revocation the instance still opens what it was sent, and its
//!     writes are [`Refused`], whatever predecessors they name.
//!
//! **Checkpointing** ([`checkpoint`](Cipher::checkpoint)):
//!
//! 13. *A checkpoint is due when a member cannot derive a head's epoch.* Given the tree's heads
//!     with the CGKA operation each ciphertext was made under, the answer is the checkpoint
//!     ([`checkpoint_of`]: a commit covering the heads the rule names, its id a hash of the group's
//!     epoch and what it covers) or none. It changes nothing; the caller encrypts it as a write
//!     (which a reader cannot do: [`Refused`]) and commits it. Once an update follows both the
//!     member's add and the head's epoch, nothing is due. The fake answers by plant
//!     ([`FakeCipher::due`](crate::tests::FakeCipher)), having no operation graph.
//!
//! **Failure.** A keyhive refusal is [`Refused`] (a predecessor without a key, a writer without
//! access, ciphertext keyhive rejects). A storage failure is not an answer: the boundary traps and
//! never replies. Contention never surfaces.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::OnceLock;

use sedimentree_core::loose_commit::id::CommitId;

use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::executor::Executed;
use crate::executor::KeyhiveRows;
use crate::executor::Rows;
use crate::keyhive_driver::BatchStep;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::PlanStop;
use crate::translate::Genesis;
use crate::translate::Unsealed;
use crate::translate::Write;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;

/// A content reference as keyhive stores it: the 32 bytes of a commit's id.
pub type Ref = [u8; 32];

/// Keyhive's own rules said no. The store is fine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("keyhive refused")]
pub struct Refused;

/// One change to encrypt, as the content of the sedimentree commit `head`. In a batch, the
/// changes are in causal order: a parent may be the head of an earlier one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plain {
    /// The commit's id (the automerge change's hash): keyhive's content reference.
    pub head: CommitId,
    /// The commit's causal parents (the automerge change's dependencies): the predecessors whose
    /// keys the content's envelope carries.
    pub parents: BTreeSet<CommitId>,
    /// The automerge change's bytes.
    pub bytes: Vec<u8>,
    /// The automerge bundle of the fragment this change heads, when it is a fragment boundary
    /// (`Automerge::bundle` of the fragment's members). It is encrypted in the same call as the
    /// change, under the change's own content key and with the change's predecessors in its
    /// envelope, so whoever can open the change can open the fragment and the other way round.
    pub fragment: Option<Vec<u8>>,
}

/// What an encryption of a batch made, not yet applied in keyhive.
#[derive(Clone)]
pub struct Prepared {
    /// Names the preparation for [`Cipher::settle`]. Unique for the boundary's lifetime.
    pub token: u64,
    /// The encoded encrypted blob of each change, in order: what the commits store.
    pub ciphertexts: Vec<Vec<u8>>,
    /// The document's key epoch the content was encrypted under. The commit is refused as stale
    /// if the document's epoch has moved.
    pub epoch: Epoch,
    /// The hash of the PCS update each blob was encrypted under, in order.
    pub pcs_update_hashes: Vec<[u8; 32]>,
    /// The keyhive rows that go in the commit's transaction, for the whole batch.
    pub rows: KeyhiveRows<Ref>,
    /// The encoded blob of each [`Plain::fragment`], in order: `Some` exactly where the request
    /// carried one. It is stored as the fragment headed by that change's commit, indexed by the
    /// same entry of [`pcs_update_hashes`](Self::pcs_update_hashes), and adds no row: its key is
    /// the change's.
    pub fragments: Vec<Option<Vec<u8>>>,
}

/// What a stored item is. A fragment and the loose commit at its head may share an id, so the
/// kind is part of an item's identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// A loose commit: its plaintext is one automerge change.
    Commit,
    /// A fragment: its plaintext is the automerge bundle of the changes it covers (the bytes of
    /// `Automerge::bundle_fragments`; for a fragment of one change, that change's own bytes).
    Fragment,
}

/// A stored item's identity: its kind and its head.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealedId {
    pub kind: Kind,
    pub head: CommitId,
}

/// A stored item to open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    pub kind: Kind,
    pub head: CommitId,
    /// A commit's causal parents, or a fragment's boundary: the predecessors whose keys the
    /// content's envelope carries.
    pub parents: BTreeSet<CommitId>,
    /// The stored blob, as [`Prepared::ciphertexts`] made it (for a fragment, as the fragment's
    /// encryption made it: its nonce context differs, which is the boundary's concern).
    pub blob: Vec<u8>,
}

impl Sealed {
    pub fn id(&self) -> SealedId {
        SealedId {
            kind: self.kind,
            head: self.head,
        }
    }
}

/// One stored item, opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    /// The plaintext: a change's bytes for a commit, a bundle's for a fragment.
    Plain(Vec<u8>),
    /// The key for this content has not arrived.
    NoKey,
}

/// The Keyhive boundary, as the drivers use it. The futures are `Send` because the Hub driver
/// spawns the Document loops that await them, and a harness generic over the cipher has to prove
/// that loop `Send` itself (ADR 062 section 7, rule 3).
pub trait Cipher {
    /// Encrypt `plains` for `doc` as one preparation, in order, as the individual `by` that wrote
    /// them: its leaf's keys seal them and its standing is what keyhive judges ([`Refused`] if it
    /// may not write the document). Changes no keyhive memory.
    fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> impl Future<Output = Result<Prepared, Refused>> + Send;

    /// The preparation `token` was committed (`applied`) or will not be. Never blocks: the
    /// boundary takes it as an input.
    fn settle(&self, token: u64, applied: bool);

    /// Open `sealed`, answering one [`Opened`] per item, in order.
    fn decrypt(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> impl Future<Output = Result<Vec<Opened>, Refused>> + Send;

    /// The checkpoint `doc` is due, if any (rule 13), with the individual that is to write it:
    /// `heads` are the heads of the document's tree, each with its stored ciphertext (whose
    /// header names the CGKA operation it was encrypted under). Changes nothing; the checkpoint is
    /// encrypted ([`prepare_encrypt`](Self::prepare_encrypt) as that individual) and committed
    /// like a write.
    fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(CommitId, Vec<u8>)>,
    ) -> impl Future<Output = Result<Option<(IndividualId, Plain)>, Refused>> + Send;

    /// Run `op` as a locked keyhive operation whose transaction also commits the plan's
    /// `entries`, so the operation and the plan are one commit or neither is. The operation takes
    /// the exclusive lock first; the plan's documents are held by the caller (lock order: keyhive,
    /// then documents in `DocId` order).
    ///
    /// A founding's entries come already encrypted ([`PlanEntries::Sealed`], [`Prepared`]'s rows
    /// travel in each write): founding moves no other document's epoch. Each write's epoch is
    /// checked against the store inside the transaction, and a document that moved stops
    /// everything ([`PlanStop::Stale`]) with nothing stored. A membership batch's entries come as
    /// changes ([`PlanEntries::Unsealed`]) and are encrypted inside the run, after the batch, under
    /// the epochs it produced: the batch moves the epoch of every document it touches, so an
    /// encryption made before it would always be stale, and under the exclusive lock nothing else
    /// can move an epoch between that encryption and the commit.
    ///
    /// Answers what each document's tree reported, the operation's own documents included.
    fn commit_plan(
        &self,
        op: &PlanOp,
        entries: PlanEntries,
        rows: Option<Rows>,
    ) -> impl Future<Output = Result<Executed, PlanStop>> + Send;
}

/// A locked keyhive operation a plan carries ([`Cipher::commit_plan`]): the founding of a
/// document, or a batch of membership changes (which may found the document too). A founding
/// moves no other document's key epoch, so the plan's entries are encrypted before it; a batch
/// moves the epochs of the documents it touches, so its entries are encrypted by its own run.
#[derive(Clone)]
pub enum PlanOp {
    Found(Box<Foundation>),
    Batch(Box<Batched>),
}

/// What a plan's entries are when they reach [`Cipher::commit_plan`]: encrypted by the shared
/// path ([`PlanOp::Found`]), or the changes for the run to encrypt ([`PlanOp::Batch`]).
pub enum PlanEntries {
    Sealed(Vec<Write>),
    Unsealed(Vec<Unsealed>),
}

/// A membership batch a plan carries, run as `by`: its steps in the order the caller wrote them,
/// and the documents the plan founds, in order (founded after the batch's groups and before its
/// changes). `groups` is where the run leaves the id of each group the steps founded, by step
/// position, once the plan committed; `reserved` the key each group founded under a reservation
/// signs under, by step position.
#[derive(Clone)]
pub struct Batched {
    pub by: IndividualId,
    pub(crate) steps: Vec<BatchStep>,
    pub(crate) annotations: Option<crate::certificates::Annotations>,
    pub(crate) reserved: Vec<(usize, Arc<ReservedKey>)>,
    pub documents: Vec<Foundation>,
    pub groups: Arc<OnceLock<BTreeMap<usize, GroupId>>>,
}

/// The signing key a document's or a group's identity is reserved under ([`crate::DocReservation`],
/// [`crate::GroupReservation`]), shared by the reservation and the foundings that take it: they
/// hold the one cell, never a copy of the key.
/// The key is read (as its seed, to be signed under inside the keyhive run) while a founding runs,
/// and **spent** by the founding that commits, which drops it (and so wipes it). A founding that
/// does not commit leaves it in the cell, for the caller's retry under the same identity.
pub struct ReservedKey(std::sync::Mutex<Option<ed25519_dalek::SigningKey>>);

/// Only whether the key is spent: the key is the identity's signing authority.
impl std::fmt::Debug for ReservedKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let spent = self.0.lock().expect("never held across a panic").is_none();
        f.debug_struct("ReservedKey")
            .field("spent", &spent)
            .finish()
    }
}

impl ReservedKey {
    pub fn new(key: ed25519_dalek::SigningKey) -> Self {
        Self(std::sync::Mutex::new(Some(key)))
    }

    /// The seed of the key, wiped when dropped. Founding under a spent reservation is a
    /// programming error: a committed founding makes the document, and a second founding finds it
    /// by its identity before it reads the key.
    pub fn seed(&self) -> zeroize::Zeroizing<[u8; 32]> {
        zeroize::Zeroizing::new(
            self.0
                .lock()
                .expect("never held across a panic")
                .as_ref()
                .expect("a reservation that is not spent by a founding")
                .to_bytes(),
        )
    }

    /// Drop the key: the founding that holds it committed, or its document is held already.
    pub fn spend(&self) {
        self.0.lock().expect("never held across a panic").take();
    }

    #[cfg(test)]
    pub fn is_spent(&self) -> bool {
        self.0.lock().expect("never held across a panic").is_none()
    }
}

/// A document founded as `by` under `reserved`, with its coparents and members and its first
/// history ([`Cipher::commit_plan`]; see [`crate::keyhive_driver::Handle::found_document`] for
/// what each is).
#[derive(Clone)]
pub struct Foundation {
    pub by: IndividualId,
    /// The hive's name for the view being founded, reserved before the call.
    pub doc: DocId,
    pub reserved: Arc<ReservedKey>,
    pub founding: Founding,
    pub genesis: Option<Genesis>,
}

/// What a checkpoint's plaintext is: nothing for Automerge, and no change.
pub const CHECKPOINT: &[u8] = b"townframe/hive/checkpoint/v1";

/// The checkpoint that covers `covered`, written under the CGKA group's current `epoch` (the heads
/// of its operation graph). A checkpoint is a commit whose parents are the covered heads and whose
/// envelope therefore carries their keys; its id is a hash of the epoch and what it covers, so
/// writers that see the same group write the same commit. The id starts with `ckpt`, which keeps
/// its depth at zero under every depth metric the tree uses: a checkpoint is never a fragment
/// boundary, and a checkpoint is told from a change by its plaintext ([`CHECKPOINT`]).
pub fn checkpoint_of(epoch: &BTreeSet<[u8; 32]>, covered: BTreeSet<CommitId>) -> Plain {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"townframe/hive/checkpoint/id/v1");
    for op in epoch {
        hasher.update(op);
    }
    for head in &covered {
        hasher.update(head.as_bytes());
    }
    let mut id = *hasher.finalize().as_bytes();
    id[..4].copy_from_slice(b"ckpt");
    Plain {
        head: CommitId::new(id),
        parents: covered,
        bytes: CHECKPOINT.to_vec(),
        fragment: None,
    }
}
