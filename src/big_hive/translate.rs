//! Plan translation: the one place the machines' abstract rows become the stores' concrete ones,
//! and the other way round. The [Document](crate::document) and
//! [Write coordinator](crate::coordinator) machines name what a write is by kind (an opaque
//! ciphertext, a frontier row, an epoch) and never see an id, a signature or a SQL row. The
//! [executor](crate::executor) takes the resolved form. This module is the difference, used by
//! both drivers so the two cannot disagree.
//!
//! # Encrypting a change ([`encrypt`])
//!
//! A change becomes the content of one sedimentree commit. Its id (`head`) is the automerge
//! change's own hash, so the commit and the change are the same name everywhere. Its parents are
//! the tree's heads when the change is encrypted, which is also what the encryption's envelope
//! carries keys for, so the parents must be fixed *here*, before encryption, and travel with the
//! preparation ([`Extras`]) to the commit. The machines carry the ciphertext and the epoch;
//! everything else an encryption leaves is in [`Extras`], which the driver keeps by the
//! preparation's token until the commit or the settlement.
//!
//! # Committing ([`Translator::plan`])
//!
//! For each [`Write`]:
//!
//! - **The sedimentree commit** is built from the ciphertext as the blob and the `head`/`parents`
//!   from the encryption, with the PCS update hash the encryption reported, and **signed by the
//!   node's signer**. Trust lives on this signature (the automerge author footer is only a claim
//!   checked against it at read time), so it is made here, once, over exactly the bytes stored.
//! - **The names** come from the [`Directory`]: the machine's [`DocId`] is the hub's, and the
//!   store needs the sedimentree id (the tree), the keyhive document id (whose key epoch is
//!   checked) and the frontier object's key.
//! - **The frontier row** keeps its `if_prior_rev` and is given the group parts the frontier
//!   object belongs to, so the executor adds its membership in the same transaction.
//! - **The epoch** the content was encrypted under is carried as [`DocCommit::if_epoch`].
//! - **The keyhive rows** of every encryption (content keys, rotations) are merged into the one
//!   plan-wide set.
//!
//! A write with no change is a frontier-only commit, which is how the frontier of remote content
//! is published.
//!
//! # Reading back ([`materialize`])
//!
//! The Document machine hydrates from automerge changes. [`materialize`] turns a read of the
//! stored commits and the boundary's answers into a [`Materialized`]: every opened commit that
//! parses is a change; every commit whose key has not arrived is a blocked [`ContentRef`]. A
//! commit that opens but is not an automerge change was written by a member with a key and is
//! skipped with a warning (it is never retried, so it cannot wedge the document); author
//! filtering at read time is the hook for refusing such writers properly.
//!
//! # Laws
//!
//! 1. A change's commit id is its hash, and its parents are the heads it was encrypted against.
//! 2. Every commit is signed by the node's signer over its blob, its id and its parents.
//! 3. A plan's commit carries the epoch of its encryption and the frontier row's `if_prior_rev`
//!    unchanged.

use std::collections::BTreeSet;

use automerge::Change;
use big_automata::ObjKey;
use big_automata::PartKey;
use big_automata::rev::Rev;
use future_form::Local;
use keyhive_core::principal::document::id::DocumentId;
use sedimentree_core::blob::Blob;
use sedimentree_core::blob::verified::VerifiedBlobMeta;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::loose_commit::MAX_PARENTS;
use sedimentree_core::loose_commit::id::CommitId;
use subduction_crypto::signer::Signer;
use subduction_crypto::verified_meta::VerifiedMeta;

use crate::backend::Backend;
use crate::backend::CommitFailed;
use crate::cipher::Cipher;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Ref;
use crate::cipher::Refused;
use crate::coordinator::DocId;
use crate::document::ContentRef;
use crate::document::EncryptedChange;
use crate::document::Epoch;
use crate::document::FrontierRow;
use crate::document::Landed;
use crate::document::Materialized;
use crate::document::Outcome;
use crate::executor::DocCommit;
use crate::executor::FrontierWrite;
use crate::executor::KeyhiveRows;
use crate::executor::Verdict;
use crate::sedimentree::Save;

/// What the store names a hive document by.
#[derive(Debug, Clone)]
pub struct DocNames {
    /// The document's sedimentree.
    pub tree: SedimentreeId,
    /// The keyhive document whose key epoch a commit is validated against.
    pub keyhive: DocumentId,
    /// The frontier object in the part store.
    pub frontier: ObjKey,
}

/// The hub's naming of its documents. Implemented by whatever owns the registry of documents.
pub trait Directory {
    /// The store's names for `doc`.
    fn names(&self, doc: DocId) -> DocNames;

    /// The group parts `doc`'s frontier object is a member of now. Read at commit time, because
    /// the executor writes the frontier's membership with the row.
    fn frontier_parts(&self, doc: DocId) -> impl Future<Output = Vec<PartKey>>;
}

/// What an encryption leaves for its commit, besides the ciphertext and the epoch the machines
/// carry.
#[derive(Clone)]
pub struct Extras {
    pub head: CommitId,
    pub parents: BTreeSet<CommitId>,
    pub pcs_update_hash: [u8; 32],
    pub rows: KeyhiveRows<Ref>,
}

/// One document's part of a commit.
#[derive(Clone)]
pub struct Write {
    pub doc: DocId,
    /// The ciphertext and what the encryption left; `None` for a frontier-only write.
    pub change: Option<(Vec<u8>, Box<Extras>)>,
    pub frontier: Option<FrontierRow>,
    pub if_epoch: Option<Epoch>,
}

/// Turns [`Write`]s into the executor's rows, signing with the node's signer.
pub struct Translator<S, N> {
    signer: S,
    directory: N,
}

impl<S: Signer<Local>, N: Directory> Translator<S, N> {
    pub fn new(signer: S, directory: N) -> Self {
        Self { signer, directory }
    }

    pub fn names(&self, doc: DocId) -> DocNames {
        self.directory.names(doc)
    }

    /// The executor's rows for `writes`: one [`DocCommit`] per write, in order, and the merged
    /// keyhive rows.
    pub async fn plan(&self, writes: Vec<Write>) -> (Vec<DocCommit>, KeyhiveRows<Ref>) {
        let mut docs = Vec::with_capacity(writes.len());
        let mut keyhive = KeyhiveRows::default();
        for write in writes {
            let names = self.directory.names(write.doc);
            let mut commits = Vec::new();
            if let Some((ciphertext, extras)) = write.change {
                let verified = VerifiedMeta::<LooseCommit>::seal::<Local, _>(
                    &self.signer,
                    (names.tree, extras.head, extras.parents),
                    VerifiedBlobMeta::new(Blob::new(ciphertext)),
                )
                .await
                .expect("the parents were checked against the wire limit when encrypting");
                commits.push(Save {
                    verified,
                    pcs_update_hash: Some(extras.pcs_update_hash),
                });
                absorb(&mut keyhive, extras.rows);
            }
            let frontier = match write.frontier {
                None => None,
                Some(row) => Some(FrontierWrite {
                    obj: names.frontier,
                    parts: self.directory.frontier_parts(write.doc).await,
                    heads: row.heads,
                    if_prior_rev: row.if_prior_rev,
                }),
            };
            docs.push(DocCommit {
                doc: write.doc,
                tree: names.tree,
                commits,
                fragments: Vec::new(),
                frontier,
                keyhive_doc: names.keyhive,
                if_epoch: write.if_epoch,
            });
        }
        (docs, keyhive)
    }
}

fn absorb(into: &mut KeyhiveRows<Ref>, from: KeyhiveRows<Ref>) {
    let KeyhiveRows {
        key_pairs,
        prekey_ops,
        cgka_ops,
        content_heads,
        content_keys,
        pending_put,
        pending_drop,
    } = from;
    into.key_pairs.extend(key_pairs);
    into.prekey_ops.extend(prekey_ops);
    into.cgka_ops.extend(cgka_ops);
    into.content_heads.extend(content_heads);
    into.content_keys.extend(content_keys);
    into.pending_put.extend(pending_put);
    into.pending_drop.extend(pending_drop);
}

/// Encrypt the change `change` (the bytes the Document machine made) for `doc`: the machines'
/// [`EncryptedChange`] and what the commit needs besides. [`Outcome::Failed`] if keyhive refuses
/// or the tree has more heads than a commit can name parents.
pub(crate) async fn encrypt<B: Backend, C: Cipher>(
    backend: &B,
    cipher: &C,
    doc: DocId,
    change: Vec<u8>,
) -> Outcome<(EncryptedChange, Box<Extras>)> {
    let change = Change::from_bytes(change).expect("the machine hands over a change it made");
    let head = CommitId::new(change.hash().0);
    let parents = backend.heads(doc).await;
    if parents.len() > MAX_PARENTS {
        tracing::warn!(
            doc,
            heads = parents.len(),
            "a tree has too many heads to parent a commit"
        );
        return Outcome::Failed;
    }
    let plain = Plain {
        head,
        parents: parents.clone(),
        bytes: change.raw_bytes().to_vec(),
    };
    match cipher.prepare_encrypt(doc, plain).await {
        Err(Refused) => Outcome::Failed,
        Ok(prepared) => Outcome::Done((
            EncryptedChange {
                token: prepared.token,
                ciphertext: prepared.ciphertext,
                epoch: prepared.epoch,
            },
            Box::new(Extras {
                head,
                parents,
                pcs_update_hash: prepared.pcs_update_hash,
                rows: prepared.rows,
            }),
        )),
    }
}

/// What a commit's verdict means to the machines: what each document's tree reported, or stale.
pub(crate) fn landed(verdict: Result<Verdict, CommitFailed>) -> Outcome<Vec<(DocId, Landed)>> {
    match verdict {
        Ok(Verdict::Committed(executed)) => Outcome::Done(executed.landed()),
        Ok(Verdict::Stale { doc }) => Outcome::Stale { doc },
        Err(CommitFailed) => Outcome::Failed,
    }
}

/// The Document machine's [`Materialized`] from what a read found (`heads` are its commits' ids, in order) and the boundary's answers to it, and the
/// ids of the commits the machine has now been given (or will never be, if they do not parse).
pub(crate) fn materialize(
    rev: Rev,
    frontier_rev: Rev,
    heads: &[CommitId],
    opened: Vec<Opened>,
) -> (Materialized, Vec<CommitId>) {
    assert_eq!(
        heads.len(),
        opened.len(),
        "the boundary answers one result per commit"
    );
    let mut changes = Vec::new();
    let mut blocked = Vec::new();
    let mut delivered = Vec::new();
    for (head, opened) in heads.iter().zip(opened) {
        match opened {
            Opened::NoKey => blocked.push(ContentRef(*head.as_bytes())),
            Opened::Plain(bytes) => {
                delivered.push(*head);
                match Change::from_bytes(bytes) {
                    Ok(change) => changes.push(change),
                    Err(error) => tracing::warn!(
                        head = %head,
                        %error,
                        "a commit opened but is not an automerge change; skipped"
                    ),
                }
            }
        }
    }
    (
        Materialized {
            changes,
            rev,
            frontier_rev,
            blocked,
        },
        delivered,
    )
}
