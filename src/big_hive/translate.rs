//! Plan translation: the one place the machines' abstract rows become the stores' concrete ones,
//! and the other way round. The [Document](crate::document) and
//! [Write coordinator](crate::coordinator) machines name what a write is by kind (an opaque
//! ciphertext, a frontier row, an epoch) and never see an id, a signature or a SQL row. The
//! [executor](crate::executor) takes the resolved form. This module is the difference, used by
//! both drivers so the two cannot disagree.
//!
//! # Encrypting changes ([`encrypt`])
//!
//! A write's changes (one for a closure, a burst's for an author) are encrypted as one batch,
//! one preparation, in order. Each change becomes the content of one sedimentree commit. Its id (`head`) is the automerge
//! change's own hash, so the commit and the change are the same name everywhere. Its parents are
//! the change's own dependencies (`Change::deps`), never the tree's heads: the encryption's
//! envelope carries the keys of its predecessors, so they must be commits whose keys we hold and the change
//! causally follows. The tree's heads also hold content the document has not applied (a commit
//! whose key has not arrived, or one pending in the machine), which the change does not depend on.
//! The parents are fixed *here*, before encryption, and travel with the preparation ([`Extras`])
//! to the commit. The machines carry the ciphertext and the epoch;
//! everything else an encryption leaves is in [`Extras`], which the driver keeps by the
//! preparation's token until the commit or the settlement.
//!
//! # Committing ([`Translator::plan`])
//!
//! For each [`Write`]:
//!
//! - **The sedimentree commits**, one per change of the batch, each built from the ciphertext as the blob and the `head`/`parents`
//!   from the encryption, with the PCS update hash the encryption reported, and **signed by the
//!   node's signer**. Trust lives on this signature (the automerge author footer is only a claim
//!   checked against it at read time), so it is made here, once, over exactly the bytes stored.
//! - **The names** come from the [`Directory`]: the machine's [`DocId`] is the hub's, and the
//!   store needs the sedimentree id (the tree), the keyhive document id (whose key epoch is
//!   checked) and the frontier object's key.
//! - **The frontier row** keeps its `if_prior_rev` and names the document's own object, whose
//!   parts the frontier joins, in the local frontier scope of the heads namespace
//!   (`executor::frontier_part`: executor law 6). The parts themselves are resolved by the executor *inside* its transaction (after
//!   the plan's own membership rows), so a membership change that lands between translating a
//!   plan and running it is followed, not raced.
//! - **The epoch** the content was encrypted under is carried as [`DocCommit::if_epoch`].
//! - **The fragment** of a boundary change (the Document machine's [`Draft::fragment`]) is
//!   encrypted with it ([`encrypt`] hands the bundle to the cipher in the same call) and sealed
//!   here as a [`Fragment`] of the same tree: its head is the change's id, its boundary and
//!   checkpoints are the machine's, its blob is the cipher's fragment ciphertext, and it is
//!   signed and indexed by the PCS update hash exactly like the commit. It travels in the same
//!   [`DocCommit`], so the executor stores it in the commit's transaction and the tree minimizes
//!   the head's loose commit away with it.
//! - **The keyhive rows** of every encryption (content keys, rotations) are merged into the one
//!   plan-wide set.
//!
//! A write with no change is a frontier-only commit, which is how the frontier of remote content
//! is published.
//!
//! # A document's first history ([`Genesis`])
//!
//! A document founded with content (or importing an existing Automerge document) stores its
//! history as the commits and fragments the same writes would have made: [`Genesis::of`] replays
//! the history change by change through the Document's own drafting (so a boundary change's
//! fragment is built as it is after that change, as in every write), and [`Genesis::write`] is the
//! [`Write`] that the founding's own transaction stores once the keyhive run has encrypted the
//! batch. Every commit is signed by the individual that founds, with the history's own actors left
//! inside the changes.
//!
//! # Reading back ([`materialize`])
//!
//! The Document machine hydrates from automerge changes and bundles. [`materialize`] turns a read
//! of the stored commits and fragments, and the boundary's answers, into a [`Materialized`]: an
//! opened commit that parses is a change, an opened fragment that loads is a bundle (the plaintext
//! of a fragment is `Automerge::bundle_fragments`' output, as `big_repo` stored it), and every
//! item whose key has not arrived is a blocked [`ContentRef`]. An item that opens but is not what
//! its kind says was written by a member with a key and is *skipped*, never retried (so it cannot
//! wedge the document) and never crashed on, and it is reported in [`Found::skipped`] for the
//! driver to count; author filtering at read time is the hook for refusing such writers
//! properly.
//!
//! # Laws
//!
//! 1. A change's commit id is its hash, and its parents are the automerge change's dependencies.
//! 2. Every commit is signed by the node's signer over its blob, its id and its parents.
//! 3. A plan's commit carries the epoch of its encryption and the frontier row's `if_prior_rev`
//!    unchanged.
//! 4. A change's fragment is sealed under the change's own id and PCS update hash, in the same
//!    [`DocCommit`] as the change, or not at all.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use automerge::Automerge;
use automerge::Change;
use automerge::ChangeHash;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::Rev;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use sedimentree_core::blob::Blob;
use sedimentree_core::blob::verified::VerifiedBlobMeta;
use sedimentree_core::depth::Depth;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::fragment::MAX_BOUNDARIES;
use sedimentree_core::fragment::MAX_CHECKPOINTS;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::loose_commit::MAX_PARENTS;
use sedimentree_core::loose_commit::id::CommitId;
use subduction_crypto::signer::Signer;
use subduction_crypto::verified_meta::VerifiedMeta;

use crate::backend::CommitFailed;
use crate::cipher::Cipher;
use crate::cipher::Kind;
use crate::cipher::Opened;
use crate::cipher::Plain;
use crate::cipher::Prepared;
use crate::cipher::Ref;
use crate::cipher::Refused;
use crate::cipher::SealedId;
use crate::coordinator::DocId;
use crate::document::ContentRef;
use crate::document::Draft;
use crate::document::EncryptedBatch;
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

/// What the store names a hive document by: the names of one document, a keyhive document (what a
/// [`DocId`] names).
#[derive(Debug, Clone)]
pub struct DocNames {
    /// The document's sedimentree.
    pub tree: SedimentreeId,
    /// The keyhive document whose key epoch a commit is validated against.
    pub keyhive: DocumentId,
    /// The frontier object in the part store: a member of the frontier scope's parts only.
    pub frontier: ObjKey,
    /// The document's own (tree) object in the part store: a member of the parts of the
    /// principals served the document, with the sedimentree heads as its payload. Its frontier
    /// joins the frontier-scope parts of the parts it is in.
    pub object: ObjKey,
}

/// The hub's registry of its documents: the one place a document is told from its names, read
/// by the translator and the Hub driver (through [`Catalog`](crate::hub::driver::Catalog)) and by
/// sync's keyline policy. Implemented by whatever owns the registry of documents.
///
/// A [`DocId`] names a *document*: one keyhive document, however many of our individuals stand over
/// it. What an individual decides (the signature and actor of its writes, whose keys open the
/// content) is named by each write, not by the document.
pub trait Directory {
    /// The store's names for the document `doc`.
    fn names(&self, doc: DocId) -> DocNames;

    /// The keyhive document whose sedimentree is `tree`, or `None` if this hive holds no such
    /// document (yet). A tree is named by [`DocNames::tree`], not assumed to be its
    /// document's own id.
    fn document_of(&self, tree: SedimentreeId) -> Option<DocumentId>;

    /// The document whose sedimentree is `tree`, if it is registered: where a change of the tree
    /// is delivered.
    fn doc_of(&self, tree: SedimentreeId) -> Option<DocId>;
}

/// What an encryption leaves for the commit of one of its changes, besides the ciphertext.
#[derive(Clone)]
pub struct ItemExtras {
    pub head: CommitId,
    pub parents: BTreeSet<CommitId>,
    pub pcs_update_hash: [u8; 32],
    /// The shape of the fragment the change heads, whose ciphertext is the batch's fragment slot
    /// of this change ([`EncryptedBatch::fragments`]).
    pub fragment: Option<FragmentShape>,
}

/// What an encryption leaves for its commits, besides the ciphertexts and the epoch the machines
/// carry: what each change's commit needs, and the keyhive rows of the whole batch.
#[derive(Clone)]
pub struct Extras {
    /// The individual that wrote the changes: it signs their commits, and its keyhive made `rows`.
    pub by: IndividualId,
    pub items: Vec<ItemExtras>,
    pub rows: KeyhiveRows<Ref>,
}

/// What a fragment's record names besides its head and its blob.
#[derive(Clone)]
pub struct FragmentShape {
    pub boundary: BTreeSet<CommitId>,
    pub checkpoints: Vec<CommitId>,
}

/// One document's part of a commit.
#[derive(Clone)]
pub struct Write {
    pub doc: DocId,
    /// The encryption (each change's ciphertext, and the fragment's where the change heads one)
    /// and what it left; `None` for a frontier-only write.
    pub changes: Option<(EncryptedBatch, Box<Extras>)>,
    pub frontier: Option<FrontierRow>,
    pub if_epoch: Option<Epoch>,
    /// The live document's heads with this write's changes in them: the heads the document has
    /// applied, which keyhive records as a revocation's content watermark. A write that applies
    /// no content (a checkpoint) leaves it `None`, and the register keeps what the last content
    /// write or publication put there. A frontier-only publication carries the heads it
    /// publishes, because a hydration applies the tree's content without a commit of its own and
    /// the publication is then the first place those heads are named.
    pub applied: Option<Vec<ChangeHash>>,
}

/// The signer of an individual of ours: how a [`Translator`] signs a write as the individual that
/// wrote it. An individual whose keys the hive has not opened has none, and asking for it is a
/// programming error: a write is encrypted by the individual's keyhive first, which opens it.
pub type Signers<S> = std::sync::Arc<dyn Fn(IndividualId) -> S + Send + Sync>;

/// Turns [`Write`]s into the executor's rows, signing each as the individual that wrote it.
///
/// The signer is subduction's `Signer`, a `future_form` trait, used in its `Sendable` form: a browser signer wraps its JS handles in `SendWrapper` (ADR 039 section 1).
pub struct Translator<S, N> {
    signers: Signers<S>,
    directory: N,
}

impl<S: Signer<Sendable>, N: Directory> Translator<S, N> {
    pub fn new(signers: Signers<S>, directory: N) -> Self {
        Self { signers, directory }
    }

    pub fn names(&self, doc: DocId) -> DocNames {
        self.directory.names(doc)
    }

    /// The executor's rows for `writes`: one [`DocCommit`] per write, in order, the merged
    /// keyhive rows of each individual that wrote one, and the content heads the writes record
    /// (one copy every individual shares, so no individual's rows).
    pub async fn plan(&self, writes: Vec<Write>) -> Planned {
        let mut docs = Vec::with_capacity(writes.len());
        let mut keyhive: BTreeMap<IndividualId, KeyhiveRows<Ref>> = BTreeMap::new();
        let mut content_heads = Vec::new();
        for write in writes {
            let names = self.directory.names(write.doc);
            let mut commits = Vec::new();
            let mut fragments = Vec::new();
            if let Some((encrypted, extras)) = write.changes {
                let Extras { by, items, rows } = *extras;
                // each change is signed as the individual that wrote it
                let signer = (self.signers)(by);
                assert_eq!(
                    encrypted.ciphertexts.len(),
                    items.len(),
                    "an encryption leaves one set of extras per ciphertext"
                );
                assert_eq!(
                    encrypted.fragments.len(),
                    items.len(),
                    "an encryption leaves one fragment slot per ciphertext"
                );
                for ((ciphertext, blob), item) in encrypted
                    .ciphertexts
                    .into_iter()
                    .zip(encrypted.fragments)
                    .zip(items)
                {
                    let ItemExtras {
                        head,
                        parents,
                        pcs_update_hash,
                        fragment,
                    } = item;
                    let verified = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
                        &signer,
                        (names.tree, head, parents),
                        VerifiedBlobMeta::new(Blob::new(ciphertext)),
                    )
                    .await
                    .expect("the parents were checked against the wire limit when encrypting");
                    commits.push(Save {
                        verified,
                        pcs_update_hash: Some(pcs_update_hash),
                    });
                    match (fragment, blob) {
                        (Some(shape), Some(blob)) => {
                            let verified = VerifiedMeta::<Fragment>::seal::<Sendable, _>(
                                &signer,
                                (names.tree, head, shape.boundary, shape.checkpoints),
                                VerifiedBlobMeta::new(Blob::new(blob)),
                            )
                            .await
                            .expect(
                                "the fragment was checked against the wire limits when encrypting",
                            );
                            fragments.push(Save {
                                verified,
                                pcs_update_hash: Some(pcs_update_hash),
                            });
                        }
                        (None, None) => {}
                        _ => {
                            unreachable!("encrypting made each fragment's shape and blob together")
                        }
                    }
                }
                absorb(keyhive.entry(by).or_default(), rows);
            }
            // The heads the document has applied are the content heads keyhive records in a
            // revocation's watermark (see `keyhive_driver`'s revocation), and a change's hash is
            // its content reference. They are written with the commit that applies them, in the
            // same transaction, not with the frontier that publishes them: a document under
            // churn applies content while `Behind` and publishes nothing, and a watermark that
            // waited for publication would freeze at the last frontier.
            if let Some(heads) = &write.applied {
                content_heads.push((names.keyhive, heads.iter().map(|head| head.0).collect()));
            }
            let frontier = write.frontier.map(|row| FrontierWrite {
                obj: names.frontier,
                like: names.object,
                heads: row.heads,
                if_prior_rev: row.if_prior_rev,
                epoch: row.epoch,
            });
            docs.push(DocCommit {
                doc: write.doc,
                tree: names.tree,
                commits,
                fragments,
                frontier,
                keyhive_doc: names.keyhive,
                if_epoch: write.if_epoch,
            });
        }
        Planned {
            docs,
            keyhive,
            content_heads,
        }
    }
}

/// What [`Translator::plan`] makes of a commit's writes.
pub struct Planned {
    pub docs: Vec<DocCommit>,
    pub keyhive: BTreeMap<IndividualId, KeyhiveRows<Ref>>,
    pub content_heads: Vec<(DocumentId, Vec<Ref>)>,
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

/// What each change of a batch is, besides its plaintext: its commit id, its parents and the
/// shape of the fragment it heads.
type Item = (CommitId, BTreeSet<CommitId>, Option<FragmentShape>);

/// The batch the cipher takes for `drafts`, and what each commit needs of it. `None` if a change
/// has more dependencies than a commit can name parents, or a fragment more boundary or
/// checkpoints than the wire format holds.
fn plain_batch(drafts: Vec<Draft>) -> Option<(Vec<Plain>, Vec<Item>)> {
    let mut plains = Vec::with_capacity(drafts.len());
    let mut items = Vec::with_capacity(drafts.len());
    for Draft {
        bytes,
        fragment: bundle,
    } in drafts
    {
        let mut change =
            Change::from_bytes(bytes).expect("the machine hands over a change it made");
        let head = CommitId::new(change.hash().0);
        // The change's own dependencies, not the tree's heads: the heads include commits the
        // document holds unapplied (no key yet, or pending in the machine), which this change
        // does not depend on and whose keys the envelope could not carry.
        let parents: BTreeSet<CommitId> = change
            .deps()
            .iter()
            .map(|dep| CommitId::new(dep.0))
            .collect();
        if parents.len() > MAX_PARENTS {
            tracing::warn!(
                deps = parents.len(),
                "a change has too many dependencies to parent a commit"
            );
            return None;
        }
        let (shape, fragment) = match bundle {
            None => (None, None),
            Some(bundle) => {
                let boundary: BTreeSet<CommitId> = bundle
                    .boundary
                    .iter()
                    .map(|hash| CommitId::new(hash.0))
                    .collect();
                let checkpoints: Vec<CommitId> = bundle
                    .checkpoints
                    .iter()
                    .map(|hash| CommitId::new(hash.0))
                    .collect();
                if boundary.len() > MAX_BOUNDARIES || checkpoints.len() > MAX_CHECKPOINTS {
                    tracing::warn!(
                        boundary = boundary.len(),
                        checkpoints = checkpoints.len(),
                        "a fragment is too large for the wire format"
                    );
                    return None;
                }
                (
                    Some(FragmentShape {
                        boundary,
                        checkpoints,
                    }),
                    Some(bundle.bytes),
                )
            }
        };
        plains.push(Plain {
            head,
            parents: parents.clone(),
            bytes: change.bytes().into_owned(),
            fragment,
        });
        items.push((head, parents, shape));
    }
    Some((plains, items))
}

/// What an encryption of `items` answered, as the machines' batch and what the commits need
/// besides.
fn extras(prepared: Prepared, by: IndividualId, items: Vec<Item>) -> (EncryptedBatch, Box<Extras>) {
    assert_eq!(
        prepared.pcs_update_hashes.len(),
        items.len(),
        "an encryption answers a PCS update hash per change"
    );
    assert_eq!(
        prepared.fragments.len(),
        items.len(),
        "an encryption answers a fragment slot per change"
    );
    let items = items
        .into_iter()
        .zip(prepared.pcs_update_hashes)
        .map(|((head, parents, fragment), pcs_update_hash)| ItemExtras {
            head,
            parents,
            pcs_update_hash,
            fragment,
        })
        .collect();
    (
        EncryptedBatch {
            token: prepared.token,
            ciphertexts: prepared.ciphertexts,
            fragments: prepared.fragments,
            epoch: prepared.epoch,
        },
        Box::new(Extras {
            by,
            items,
            rows: prepared.rows,
        }),
    )
}

/// Encrypt the changes in `drafts` (the bytes the Document machine made, in causal order, each
/// with the bundle of the fragment it heads, if it does) for `doc` as one batch: the machines'
/// [`EncryptedBatch`] and what the commits need besides. [`Outcome::Denied`] if keyhive refuses
/// (`by`, the writer, may not write the document), [`Outcome::Failed`] if a change has more
/// dependencies than a commit can name parents, or a fragment more boundary or checkpoints than
/// the wire format holds.
pub(crate) async fn encrypt<C: Cipher>(
    cipher: &C,
    doc: DocId,
    by: IndividualId,
    drafts: Vec<Draft>,
) -> Outcome<(EncryptedBatch, Box<Extras>)> {
    let Some((plains, items)) = plain_batch(drafts) else {
        return Outcome::Failed;
    };
    match cipher.prepare_encrypt(doc, by, plains).await {
        Err(Refused) => Outcome::Denied,
        Ok(prepared) => Outcome::Done(extras(prepared, by, items)),
    }
}

/// A document's first history, ready to be encrypted by the founding that makes the document:
/// the plaintext batch and what its commits need besides, in causal order, and the heads the
/// history leaves (the document's first frontier).
///
/// The founding hands it to the keyhive driver's locked run, which encrypts it as ONE batch under
/// the epoch the document has at its founding, so every predecessor of every change is an
/// earlier item of the same batch and its key is taken from there: nothing of any earlier
/// document's keys is needed to import a history.
#[derive(Clone)]
pub struct Genesis {
    pub(crate) plains: Vec<Plain>,
    items: Vec<Item>,
    pub(crate) heads: Vec<ChangeHash>,
}

impl Genesis {
    /// The genesis of `history`, fragmented by `depth` as a Document fragments what it writes.
    /// `None` if the history cannot be stored: a change has more dependencies than a commit can
    /// name parents (a merge of more than [`MAX_PARENTS`] heads), or a fragment is too large for
    /// the wire format.
    pub fn of(history: &Automerge, depth: fn(CommitId) -> Depth) -> Option<Self> {
        let (plains, items) = plain_batch(crate::document::drafts_of(history, depth))?;
        Some(Self {
            plains,
            items,
            heads: history.get_heads(),
        })
    }

    /// The write that stores this genesis once it is `prepared`: one commit per change and the
    /// fragments, with the first frontier. The tree has no revision yet, so the frontier is
    /// written against revision 0, and the document has no earlier epoch to validate.
    pub(crate) fn write(self, doc: DocId, by: IndividualId, prepared: Prepared) -> Write {
        let epoch = prepared.epoch;
        Write {
            doc,
            changes: Some(extras(prepared, by, self.items)),
            frontier: Some(FrontierRow {
                heads: self.heads.clone(),
                if_prior_rev: 0,
                epoch,
            }),
            if_epoch: None,
            applied: Some(self.heads),
        }
    }
}

/// One document's changes of a plan whose keyhive run encrypts them itself (a membership batch's
/// plan): the plaintext batch the shared path would have encrypted, and what its commit needs
/// besides, with the frontier the Document built. The run encrypts it after its batch, under the
/// epoch the batch produced, then [`write`](Self::write) makes the commit's part.
#[derive(Clone)]
pub struct Unsealed {
    pub(crate) doc: DocId,
    /// The individual that wrote the changes: the run encrypts them as it.
    pub by: IndividualId,
    pub(crate) plains: Vec<Plain>,
    items: Vec<Item>,
    frontier: Option<FrontierRow>,
    /// The live document's heads with these changes in them, as the Document prepared them.
    heads: Vec<ChangeHash>,
}

impl Unsealed {
    /// `None` if a change has more dependencies than a commit can name parents, or a fragment is
    /// larger than the wire format holds (as [`encrypt`] answers [`Outcome::Failed`]).
    pub fn of(
        doc: DocId,
        by: IndividualId,
        drafts: Vec<Draft>,
        frontier: Option<FrontierRow>,
        heads: Vec<ChangeHash>,
    ) -> Option<Self> {
        let (plains, items) = plain_batch(drafts)?;
        Some(Self {
            doc,
            by,
            plains,
            items,
            frontier,
            heads,
        })
    }

    /// The write that stores these changes once the run `prepared` them. Nothing validates an
    /// epoch (`if_epoch` is none): the run holds the exclusive keyhive lock from the batch to the
    /// commit, so no epoch moves in between, and the frontier keeps the epoch the Document gave
    /// it (its epoch moves are the Hub's to deliver, [`FrontierRow`]).
    pub(crate) fn write(self, prepared: Prepared) -> Write {
        Write {
            doc: self.doc,
            changes: Some(extras(prepared, self.by, self.items)),
            frontier: self.frontier,
            if_epoch: None,
            applied: Some(self.heads),
        }
    }
}

/// Encrypt a checkpoint ([`crate::cipher::checkpoint_of`]) as a batch of one, for a commit of its
/// own: it is no change of the document, so it goes through no machine (see the
/// [document driver](crate::document::driver)). [`Outcome::Denied`] if keyhive refuses the write
/// (a reader cannot write one), [`Outcome::Failed`] if it covers more heads than a commit can
/// name parents.
pub(crate) async fn checkpoint<C: Cipher>(
    cipher: &C,
    doc: DocId,
    by: IndividualId,
    plain: Plain,
) -> Outcome<(EncryptedBatch, Box<Extras>)> {
    let (head, parents) = (plain.head, plain.parents.clone());
    if parents.len() > MAX_PARENTS {
        tracing::warn!(
            covered = parents.len(),
            "a checkpoint covers too many heads"
        );
        return Outcome::Failed;
    }
    match cipher.prepare_encrypt(doc, by, vec![plain]).await {
        Err(Refused) => Outcome::Denied,
        Ok(prepared) => Outcome::Done((
            EncryptedBatch {
                token: prepared.token,
                ciphertexts: prepared.ciphertexts,
                fragments: prepared.fragments,
                epoch: prepared.epoch,
            },
            Box::new(Extras {
                by,
                items: vec![ItemExtras {
                    head,
                    parents,
                    pcs_update_hash: prepared.pcs_update_hashes[0],
                    fragment: None,
                }],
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
        // the coordinator's own commit answers a rows refusal before it gets here
        Ok(Verdict::RowsAborted) => unreachable!("only a plan's commit carries rows"),
        Err(CommitFailed) => Outcome::Failed,
    }
}

/// What [`materialize`] made of a read.
pub(crate) struct Found {
    pub materialized: Materialized,
    /// The items the machine has now been given, or never will be (see `skipped`): the driver does
    /// not read them again.
    pub delivered: Vec<SealedId>,
    /// The items that opened but are not what their kind says (not a change, not a loadable
    /// bundle). They are external input from a member with a key, so they are skipped, not
    /// crashed on; the driver counts and reports them.
    pub skipped: Vec<SealedId>,
}

/// The Document machine's [`Materialized`] from what a read found (`ids` are the items', in
/// order) and the boundary's answers to it.
///
/// A commit's plaintext is one change. A fragment's is a bundle, which the machine loads with
/// `load_incremental` (a bundle names changes outside itself, so it cannot be turned into
/// changes here); it is checked to be loadable on a scratch document first, so a malformed one is
/// skipped instead of crashing the machine.
pub(crate) fn materialize(
    rev: Rev,
    frontier_rev: Rev,
    frontier_epoch: Epoch,
    ids: &[SealedId],
    opened: Vec<Opened>,
) -> Found {
    assert_eq!(
        ids.len(),
        opened.len(),
        "the boundary answers one result per item"
    );
    let mut changes = Vec::new();
    let mut bundles = Vec::new();
    let mut blocked = Vec::new();
    let mut delivered = Vec::new();
    let mut skipped = Vec::new();
    for (id, opened) in ids.iter().zip(opened) {
        let Opened::Plain(bytes) = opened else {
            blocked.push(ContentRef(*id.head.as_bytes()));
            continue;
        };
        delivered.push(*id);
        match id.kind {
            // a checkpoint is delivered (the driver does not read it again) and is no change:
            // Automerge never sees it
            Kind::Commit if bytes == crate::cipher::CHECKPOINT => {}
            Kind::Commit => match Change::from_bytes(bytes) {
                Ok(change) => changes.push(change),
                Err(_) => skipped.push(*id),
            },
            Kind::Fragment => {
                if Automerge::new().load_incremental(&bytes).is_ok() {
                    bundles.push(bytes);
                } else {
                    skipped.push(*id);
                }
            }
        }
    }
    Found {
        materialized: Materialized {
            changes,
            bundles,
            rev,
            frontier_rev,
            frontier_epoch,
            blocked,
            // the backend left items out before they were opened: the driver says so
            withheld: false,
        },
        delivered,
        skipped,
    }
}
