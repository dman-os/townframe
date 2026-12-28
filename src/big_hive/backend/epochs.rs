//! Positive evidence only: an encrypted item's origin can show that a certificate
//! was already cited. Neither a citation nor its absence establishes standing.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use beekem::operation::CgkaChange;
use beekem::operation::CgkaOperation;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::verified::Verified;
use keyhive_sqlite::SqliteKeyhiveStore;
use sqlite_rs::SqliteDb;

use crate::cipher::Ref;
use crate::sedimentree::Authored;

pub(super) fn origin(item: &crate::cipher::Sealed) -> Option<[u8; 32]> {
    // A fragment's signer and epoch do not vouch for its absorbed commits.
    if item.kind == crate::cipher::Kind::Fragment {
        return None;
    }
    Authored::origin_from_header(&item.blob, item.blob.len())
}

#[derive(Debug, Default)]
pub(super) struct Epochs {
    updates: BTreeMap<[u8; 32], Arc<BTreeSet<[u8; 32]>>>,
}

impl Epochs {
    pub(super) async fn load<D: SqliteDb>(db: &D, document: DocumentId) -> Self {
        let tx = db.begin_read().await.expect("a read begins");
        let ops = SqliteKeyhiveStore::<Ref, D>::cgka_ops_in(&tx, document)
            .await
            .expect("stored CGKA operations verify");
        D::end_read(tx).await.expect("a read ends");
        Self::index(document, &ops)
    }

    /// Only updates produce group secrets. A membership change can contribute
    /// citations to an update but cannot itself be a ciphertext's origin.
    #[cfg(test)]
    fn cited(&self, origin: [u8; 32]) -> Option<&BTreeSet<[u8; 32]>> {
        self.updates.get(&origin).map(Arc::as_ref)
    }

    /// Updates with complete ancestry, sharing the same citation set across rotations.
    pub(super) fn origins(&self) -> impl Iterator<Item = ([u8; 32], &BTreeSet<[u8; 32]>)> {
        self.updates
            .iter()
            .map(|(&origin, cited)| (origin, cited.as_ref()))
    }

    fn index(document: DocumentId, ops: &[Arc<Verified<CgkaOperation>>]) -> Self {
        // Count even missing predecessors. Only the unique founding add can start
        // the walk; an incomplete branch (and every merge with it) stays blocked.
        let mut root = None;
        let mut children = BTreeMap::<_, Vec<usize>>::new();
        let mut pending = vec![0; ops.len()];
        for (i, op) in ops.iter().enumerate() {
            let payload = op.payload();
            if payload.doc_id != document.into() {
                continue;
            }
            if payload.predecessors().is_empty() {
                if !matches!(payload.change, CgkaChange::Add { .. }) || root.is_some() {
                    return Self::default();
                }
                root = Some(i);
            }
            for parent in payload.predecessors().iter() {
                children.entry(*parent).or_default().push(i);
                pending[i] += 1;
            }
        }

        // Pass the same set down a chain of rotations. Only new evidence (a
        // membership citation or a join of different histories) needs a copy.
        let mut epochs = Self::default();
        let mut inherited = vec![None; ops.len()];
        let mut ready: Vec<_> = root.into_iter().collect();
        while let Some(i) = ready.pop() {
            let op = &ops[i];
            let mut cited: Arc<BTreeSet<[u8; 32]>> = inherited[i].take().unwrap_or_default();
            for citation in op.payload().citations() {
                if !cited.contains(&citation.0) {
                    Arc::make_mut(&mut cited).insert(citation.0);
                }
            }
            let digest = op.digest();
            if op.payload().is_update() {
                epochs
                    .updates
                    .insert(*digest.raw.as_bytes(), Arc::clone(&cited));
            }
            for child in children.remove(&digest).unwrap_or_default() {
                match &mut inherited[child] {
                    None => inherited[child] = Some(Arc::clone(&cited)),
                    Some(prior) if !Arc::ptr_eq(prior, &cited) => {
                        Arc::make_mut(prior).extend(cited.iter().copied());
                    }
                    Some(_) => {}
                }
                pending[child] -= 1;
                if pending[child] == 0 {
                    ready.push(child);
                }
            }
        }
        epochs
    }
}

#[cfg(test)]
#[path = "epochs_tests.rs"]
mod tests;
