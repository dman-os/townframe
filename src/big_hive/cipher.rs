//! What the drivers ask of the Keyhive boundary: encrypting a change for a document, opening
//! content that was encrypted for it, and settling an encryption once its commit is decided. The
//! boundary's own driver (the one that owns the keyhive instance and its lock) implements
//! [`Cipher`]; the [Document](crate::document::driver) and
//! [Write coordinator](crate::coordinator::driver) drivers call it and nothing else of keyhive.
//!
//! The trait is shaped by what a Document needs, not by what keyhive offers, so the boundary can
//! change how it reaches keyhive without touching the drivers:
//!
//! - **[`prepare_encrypt`](Cipher::prepare_encrypt)** encrypts one change as the content of one
//!   sedimentree commit and changes no keyhive memory. It answers the ciphertext, the key epoch
//!   it was made under, the PCS update hash the stored blob is indexed by, and the keyhive rows
//!   the commit must carry for it (the content key, and a rotation's CGKA operation and secret
//!   when one was due). The caller commits those rows with the commit, in one transaction.
//! - **[`settle`](Cipher::settle)** says whether that commit landed (`applied`: keyhive applies the
//!   preparation) or will not (dropped). Every preparation is settled exactly once.
//! - **[`decrypt`](Cipher::decrypt)** opens a batch of stored commits and fragments of one document. A commit
//!   whose key has not arrived is not an error: it comes back [`Opened::NoKey`], which is how a
//!   Document learns that it must park.
//!
//! A keyhive refusal (a writer without write access, say) is [`Refused`]. A storage failure is
//! not an answer at all: the boundary traps it (see the boundary machine) and never replies, so
//! the hive is torn down.

use std::collections::BTreeSet;

use sedimentree_core::loose_commit::id::CommitId;

use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::executor::KeyhiveRows;

/// A content reference as keyhive stores it: the 32 bytes of a commit's id.
pub type Ref = [u8; 32];

/// Keyhive's own rules said no. The store is fine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("keyhive refused")]
pub struct Refused;

/// One change to encrypt, as the content of the sedimentree commit `head`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plain {
    /// The commit's id (the automerge change's hash): keyhive's content reference.
    pub head: CommitId,
    /// The commit's causal parents (the automerge change's dependencies): the predecessors whose
    /// keys the content's envelope carries.
    pub parents: BTreeSet<CommitId>,
    /// The automerge change's bytes.
    pub bytes: Vec<u8>,
}

/// What an encryption made, not yet applied in keyhive.
#[derive(Clone)]
pub struct Prepared {
    /// Names the preparation for [`Cipher::settle`]. Unique for the boundary's lifetime.
    pub token: u64,
    /// The encoded encrypted blob: what the commit stores.
    pub ciphertext: Vec<u8>,
    /// The document's key epoch the content was encrypted under. The commit is refused as stale
    /// if the document's epoch has moved.
    pub epoch: Epoch,
    /// The hash of the PCS update the blob was encrypted under.
    pub pcs_update_hash: [u8; 32],
    /// The keyhive rows that go in the commit's transaction.
    pub rows: KeyhiveRows<Ref>,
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
    /// The stored blob, as [`Prepared::ciphertext`] made it (for a fragment, as the fragment's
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

/// The Keyhive boundary, as the drivers use it. No `Send` bound on the futures, as for the other
/// drivers' backends: the loop is `Send` exactly when the implementation's futures are.
pub trait Cipher {
    /// Encrypt `plain` for `doc`. Changes no keyhive memory.
    fn prepare_encrypt(
        &self,
        doc: DocId,
        plain: Plain,
    ) -> impl Future<Output = Result<Prepared, Refused>>;

    /// The preparation `token` was committed (`applied`) or will not be. Never blocks: the
    /// boundary takes it as an input.
    fn settle(&self, token: u64, applied: bool);

    /// Open `sealed`, answering one [`Opened`] per item, in order.
    fn decrypt(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> impl Future<Output = Result<Vec<Opened>, Refused>>;
}
