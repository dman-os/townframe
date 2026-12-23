//! Subduction's [`Storage`] over the tables. Each method is a thin wrapper: a mutation opens a
//! transaction of its own around [`SedimentreeStore::apply_in`], a read opens a snapshot.

use std::collections::BTreeSet;

use big_automata_rpc_core::Rev;
use future_form::FutureForm;
use future_form::Local;
use future_form::Sendable;
use future_form::future_form;
use sedimentree_core::blob::Blob;
use sedimentree_core::collections::Set;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::SqliteDb;
use subduction_core::storage::traits::Storage;
use subduction_crypto::signed::Signed;
use subduction_crypto::verified_meta::VerifiedMeta;

use super::Error;
use super::Mutation;
use super::SedimentreeStore;
use super::write::commit_id_of;
use super::write::rev_from_sql;
use crate::sqlite::queries;

/// One stored item's place in a tree's causal graph, with who signed it: what a reader needs to
/// judge a change against a revocation's watermark without opening any blob.
#[derive(Debug, Clone)]
pub struct Authored {
    pub head: CommitId,
    /// The key that signed the item (the node that committed it).
    pub author: [u8; 32],
    /// The CGKA update named by the signed item's ciphertext, including on synced rows
    /// where the local PCS index is null. No evidence for a non-Keyhive blob.
    pub origin: Option<[u8; 32]>,
    /// A loose commit's parents, or a fragment's boundary.
    pub parents: BTreeSet<CommitId>,
    /// The commits a fragment absorbed (empty for a loose commit), each as the prefix a
    /// fragment keeps of its id.
    pub checkpoints: BTreeSet<sedimentree_core::fragment::checkpoint::Checkpoint>,
}

impl Authored {
    /// Read the same public fields as Keyhive's `EncryptedContent<_, [u8; 32]>` decoder
    /// without materializing its chunks. `tree_items` projects just this prefix and the
    /// length, enough to check the last chunk's framing. Decryption authenticates the body.
    pub(crate) fn origin_from_header(header: &[u8], blob_len: usize) -> Option<[u8; 32]> {
        use keyhive_content::encrypted::CHUNK_LEN;
        use keyhive_content::encrypted::CHUNK_OVERHEAD;
        use keyhive_content::encrypted::CONTENT_TAG;
        use keyhive_content::encrypted::CONTENT_VERSION;

        // KHE v1: tag, version, content ref, predecessor digest, secret digest, origin.
        let fields = header
            .strip_prefix(&CONTENT_TAG)?
            .strip_prefix(&[CONTENT_VERSION])?;
        let chunks = blob_len.checked_sub(4 + 4 * 32)?;
        let full = CHUNK_LEN + CHUNK_OVERHEAD;
        let last = chunks.checked_sub(1)? % full + 1;
        if last < CHUNK_OVERHEAD || (chunks > full && last == CHUNK_OVERHEAD) {
            return None;
        }
        fields.get(3 * 32..4 * 32)?.try_into().ok()
    }
}

/// What [`SedimentreeStore::authored`] read: every loose commit and fragment of one tree.
#[derive(Debug, Default)]
pub struct Skeleton {
    pub commits: Vec<Authored>,
    pub fragments: Vec<Authored>,
}

/// What [`SedimentreeStore::unseen`] read.
#[derive(Debug)]
pub struct Unseen {
    pub rev: Rev,
    pub commits: Vec<VerifiedMeta<LooseCommit>>,
    pub fragments: Vec<VerifiedMeta<Fragment>>,
}

impl<D: SqliteDb, M: DepthMetric> SedimentreeStore<D, M> {
    /// The blobs of the commits and fragments of tree `id` encrypted under the PCS update
    /// `pcs_update_hash`, served by the partial indexes on that column.
    pub async fn blobs_under(
        &self,
        id: SedimentreeId,
        pcs_update_hash: [u8; 32],
    ) -> Result<Vec<Vec<u8>>, Error> {
        let tx = self.db.begin_read().await?;
        let read = async {
            let tree_id = id.as_bytes().to_vec();
            let hash = pcs_update_hash.to_vec();
            let mut blobs =
                queries::commit_blobs_by_pcs_update(&tx, tree_id.clone(), hash.clone()).await?;
            blobs.extend(queries::fragment_blobs_by_pcs_update(&tx, tree_id, hash).await?);
            Ok::<_, Error>(blobs)
        }
        .await;
        D::end_read(tx).await?;
        read
    }

    /// The heads of tree `id`: the loose commits and fragment heads that no stored commit names
    /// as a parent and no fragment as a boundary, each with its stored ciphertext (whose header
    /// names the CGKA operation it was made under: a commit that arrived by sync has no PCS
    /// update column, so the header is the one place that always says). Only the heads' blobs are
    /// read, not the tree's. Checkpoints are left out: they are not content.
    pub async fn heads_with_blobs(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<(CommitId, Vec<u8>)>, Error> {
        self.snapshot(async |tx| {
            let tree_id = id.as_bytes().to_vec();
            let mut candidates: Vec<(CommitId, bool)> = Vec::new();
            let mut named: BTreeSet<CommitId> = BTreeSet::new();
            for signed in queries::commit_metas(tx, tree_id.clone()).await? {
                let commit = commit_of(&signed, Vec::new())?;
                named.extend(commit.payload().parents().iter().copied());
                candidates.push((commit.payload().head(), false));
            }
            for signed in queries::fragment_metas(tx, tree_id.clone()).await? {
                let fragment = fragment_of(&signed, Vec::new())?;
                named.extend(fragment.payload().boundary().iter().copied());
                candidates.push((fragment.payload().head(), true));
            }
            let mut heads = Vec::new();
            for (head, fragment) in candidates {
                if named.contains(&head) || head.as_bytes().starts_with(b"ckpt") {
                    continue;
                }
                let key = head.as_bytes().to_vec();
                let blob = if fragment {
                    queries::fragment_row(tx, tree_id.clone(), key)
                        .await?
                        .map(|row| row.blob)
                } else {
                    queries::commit_row(tx, tree_id.clone(), key)
                        .await?
                        .map(|row| row.blob)
                };
                heads.push((head, blob.expect("a head listed in the snapshot is in it")));
            }
            Ok(heads)
        })
        .await
    }

    /// What one snapshot of tree `id` holds that the caller has not seen: the tree's `rev` (0 if
    /// it was never written), the loose commits and the fragments whose heads are not in
    /// `seen_commits` and `seen_fragments`. One id scan per kind and one row read per unseen
    /// item, so a reader that follows a tree pays for what is new, not for its history.
    pub async fn unseen(
        &self,
        id: SedimentreeId,
        seen_commits: &BTreeSet<CommitId>,
        seen_fragments: &BTreeSet<CommitId>,
    ) -> Result<Unseen, Error> {
        self.snapshot(async |tx| {
            let tree_id = id.as_bytes().to_vec();
            let rev = queries::tree_state(tx, tree_id.clone())
                .await?
                .map_or(0, |state| rev_from_sql(state.rev));
            let mut commits = Vec::new();
            for row in queries::commit_ids(tx, tree_id.clone()).await? {
                if seen_commits.contains(&commit_id_of(&row)) {
                    continue;
                }
                let row = queries::commit_row(tx, tree_id.clone(), row)
                    .await?
                    .expect("a commit listed in the snapshot is in it");
                commits.push(commit_of(&row.signed, row.blob)?);
            }
            let mut fragments = Vec::new();
            for head in queries::fragment_heads(tx, tree_id.clone()).await? {
                if seen_fragments.contains(&commit_id_of(&head)) {
                    continue;
                }
                let row = queries::fragment_row(tx, tree_id.clone(), head)
                    .await?
                    .expect("a fragment listed in the snapshot is in it");
                fragments.push(fragment_of(&row.signed, row.blob)?);
            }
            Ok(Unseen {
                rev,
                commits,
                fragments,
            })
        })
        .await
    }

    /// The causal skeleton of tree `id` with the author of each item, in one snapshot: one scan of
    /// the item rows, reading signed metadata and only the fixed-size header of each blob. It is
    /// O(the tree), so a caller asks only when it must judge a revoked author's items.
    pub async fn authored(&self, id: SedimentreeId) -> Result<Skeleton, Error> {
        self.snapshot(async |tx| {
            let mut skeleton = Skeleton::default();
            for row in queries::tree_items(tx, 1, id.as_bytes().to_vec()).await? {
                let head = commit_id_of(&row.head);
                let origin = Authored::origin_from_header(
                    &row.header,
                    usize::try_from(row.blob_len).expect("a stored blob length fits usize"),
                );
                if row.kind == 0 {
                    let signed = Signed::<LooseCommit>::try_decode(&row.signed)?;
                    let payload = signed.try_decode_trusted_payload()?;
                    skeleton.commits.push(Authored {
                        head,
                        author: signed.issuer().to_bytes(),
                        origin,
                        parents: payload.parents().clone(),
                        checkpoints: BTreeSet::new(),
                    });
                } else {
                    let signed = Signed::<Fragment>::try_decode(&row.signed)?;
                    let payload = signed.try_decode_trusted_payload()?;
                    skeleton.fragments.push(Authored {
                        head,
                        author: signed.issuer().to_bytes(),
                        origin,
                        parents: payload.boundary().clone(),
                        checkpoints: payload.checkpoints().clone(),
                    });
                }
            }
            Ok(skeleton)
        })
        .await
    }

    /// Run `read` against a snapshot.
    async fn snapshot<T>(
        &self,
        read: impl AsyncFnOnce(&D::Read) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let tx = self.db.begin_read().await?;
        let out = read(&tx).await;
        D::end_read(tx).await?;
        out
    }
}

fn commit_of(signed: &[u8], blob: Vec<u8>) -> Result<VerifiedMeta<LooseCommit>, Error> {
    Ok(VerifiedMeta::try_from_trusted(
        Signed::try_decode(signed)?,
        Blob::new(blob),
    )?)
}

fn fragment_of(signed: &[u8], blob: Vec<u8>) -> Result<VerifiedMeta<Fragment>, Error> {
    Ok(VerifiedMeta::try_from_trusted(
        Signed::try_decode(signed)?,
        Blob::new(blob),
    )?)
}

#[future_form(Sendable, Local)]
impl<Async: FutureForm, D: SqliteDb, M: DepthMetric + Send + Sync + 'static> Storage<Async>
    for SedimentreeStore<D, M>
{
    type Error = Error;

    fn save_sedimentree_id(&self, id: SedimentreeId) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::Register).await?;
            Ok(())
        })
    }

    fn delete_sedimentree_id(&self, id: SedimentreeId) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::Retire).await?;
            Ok(())
        })
    }

    fn load_all_sedimentree_ids(&self) -> Async::Future<'_, Result<Set<SedimentreeId>, Error>> {
        Async::from_future(async move {
            self.snapshot(async |tx| {
                Ok(queries::live_tree_ids(tx)
                    .await?
                    .into_iter()
                    .map(|id| {
                        SedimentreeId::new(id.try_into().expect("a tree id is 32 bytes (CHECK)"))
                    })
                    .collect())
            })
            .await
        })
    }

    fn contains_sedimentree_id(&self, id: SedimentreeId) -> Async::Future<'_, Result<bool, Error>> {
        Async::from_future(async move {
            self.snapshot(async |tx| {
                Ok(queries::tree_state(tx, id.as_bytes().to_vec())
                    .await?
                    .is_some_and(|state| state.live))
            })
            .await
        })
    }

    fn save_loose_commit(
        &self,
        id: SedimentreeId,
        verified: VerifiedMeta<LooseCommit>,
    ) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(
                id,
                Mutation::Save {
                    commits: vec![verified.into()],
                    fragments: Vec::new(),
                },
            )
            .await?;
            Ok(())
        })
    }

    fn list_commit_ids(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Set<CommitId>, Error>> {
        Async::from_future(async move {
            self.snapshot(async |tx| {
                Ok(queries::commit_ids(tx, id.as_bytes().to_vec())
                    .await?
                    .into_iter()
                    .map(|row| commit_id_of(&row))
                    .collect())
            })
            .await
        })
    }

    fn load_loose_commits(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Vec<VerifiedMeta<LooseCommit>>, Error>> {
        Async::from_future(async move {
            let rows = self
                .snapshot(async |tx| Ok(queries::commit_rows(tx, id.as_bytes().to_vec()).await?))
                .await?;
            rows.into_iter()
                .map(|row| commit_of(&row.signed, row.blob))
                .collect()
        })
    }

    fn load_loose_commit_metas(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Vec<LooseCommit>, Error>> {
        Async::from_future(async move {
            let rows = self
                .snapshot(async |tx| Ok(queries::commit_metas(tx, id.as_bytes().to_vec()).await?))
                .await?;
            rows.iter()
                .map(|signed| {
                    Ok(Signed::<LooseCommit>::try_decode(signed)?.try_decode_trusted_payload()?)
                })
                .collect()
        })
    }

    fn load_loose_commit(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
    ) -> Async::Future<'_, Result<Option<VerifiedMeta<LooseCommit>>, Error>> {
        Async::from_future(async move {
            let row = self
                .snapshot(async |tx| {
                    Ok(queries::commit_row(
                        tx,
                        id.as_bytes().to_vec(),
                        commit_id.as_bytes().to_vec(),
                    )
                    .await?)
                })
                .await?;
            row.map(|row| commit_of(&row.signed, row.blob)).transpose()
        })
    }

    fn delete_loose_commit(
        &self,
        id: SedimentreeId,
        commit_id: CommitId,
    ) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::DeleteCommit(commit_id)).await?;
            Ok(())
        })
    }

    fn delete_loose_commits(&self, id: SedimentreeId) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::DeleteCommits).await?;
            Ok(())
        })
    }

    fn save_fragment(
        &self,
        id: SedimentreeId,
        verified: VerifiedMeta<Fragment>,
    ) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(
                id,
                Mutation::Save {
                    commits: Vec::new(),
                    fragments: vec![verified.into()],
                },
            )
            .await?;
            Ok(())
        })
    }

    fn load_fragment(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
    ) -> Async::Future<'_, Result<Option<VerifiedMeta<Fragment>>, Error>> {
        Async::from_future(async move {
            let row = self
                .snapshot(async |tx| {
                    Ok(queries::fragment_row(
                        tx,
                        id.as_bytes().to_vec(),
                        fragment_head.as_bytes().to_vec(),
                    )
                    .await?)
                })
                .await?;
            row.map(|row| fragment_of(&row.signed, row.blob))
                .transpose()
        })
    }

    fn list_fragment_ids(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Set<CommitId>, Error>> {
        Async::from_future(async move {
            self.snapshot(async |tx| {
                Ok(queries::fragment_heads(tx, id.as_bytes().to_vec())
                    .await?
                    .into_iter()
                    .map(|row| commit_id_of(&row))
                    .collect())
            })
            .await
        })
    }

    fn load_fragments(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Vec<VerifiedMeta<Fragment>>, Error>> {
        Async::from_future(async move {
            let rows = self
                .snapshot(async |tx| Ok(queries::fragment_rows(tx, id.as_bytes().to_vec()).await?))
                .await?;
            rows.into_iter()
                .map(|row| fragment_of(&row.signed, row.blob))
                .collect()
        })
    }

    fn load_fragment_metas(
        &self,
        id: SedimentreeId,
    ) -> Async::Future<'_, Result<Vec<Fragment>, Error>> {
        Async::from_future(async move {
            let rows = self
                .snapshot(async |tx| Ok(queries::fragment_metas(tx, id.as_bytes().to_vec()).await?))
                .await?;
            rows.iter()
                .map(|signed| {
                    Ok(Signed::<Fragment>::try_decode(signed)?.try_decode_trusted_payload()?)
                })
                .collect()
        })
    }

    fn delete_fragment(
        &self,
        id: SedimentreeId,
        fragment_head: CommitId,
    ) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::DeleteFragment(fragment_head))
                .await?;
            Ok(())
        })
    }

    fn delete_fragments(&self, id: SedimentreeId) -> Async::Future<'_, Result<(), Error>> {
        Async::from_future(async move {
            self.apply(id, Mutation::DeleteFragments).await?;
            Ok(())
        })
    }

    fn save_batch(
        &self,
        id: SedimentreeId,
        commits: Vec<VerifiedMeta<LooseCommit>>,
        fragments: Vec<VerifiedMeta<Fragment>>,
    ) -> Async::Future<'_, Result<usize, Error>> {
        Async::from_future(async move {
            self.apply(
                id,
                Mutation::Save {
                    commits: commits.into_iter().map(Into::into).collect(),
                    fragments: fragments.into_iter().map(Into::into).collect(),
                },
            )
            .await
        })
    }
}
