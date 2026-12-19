//! Content keys shared for use among the hive's local individuals. Free functions over the hive,
//! so the hive's own surface stays what it was.
//!
//! A hive's local individuals are perfectly connected for content: they share one CGKA tree, and
//! a key one of them holds (it wrote the content, read it, or learned its key through a
//! descendant's envelope) is one any of them may use. Each individual's keys are stored sealed
//! under its own key-encryption keys and read only through its own instance, so without this a
//! sibling's key is invisible: an individual could not open content only a sibling had opened,
//! and keyhive refused its write on heads only a sibling had read (`NoKeyForPredecessor`).
//!
//! Authorized by the asking individual's own standing and nothing else: it must have `Read` or
//! more over the document in the committed Keyline, revocations counted (`effective_power`), so
//! a revoked or never-admitted individual gets nothing, and the answer is empty rather than an
//! error (the caller treats the content as it would without siblings). What is used is kept
//! under the asking individual's own scope. Nothing a remote can observe depends on this: the
//! individual still signs, acts and is the session of its own writes.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::contract::Keyline;
use keyline::power::Power;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::Inst;
use super::Ref;
use super::fault;
use super::open_with;
use crate::cipher::Plain;
use keyhive_content::encrypted::EncryptedContent;
use std::sync::Arc;

/// The keys of `doc`'s content among `refs` that a sibling of `who` holds, for `who` to use. With
/// `learned`, the siblings' learned keys (the ones that opened content on their own, see
/// [`Inst`]); otherwise their cached keys, which also hold the keys of content they wrote and
/// which a write needs to name as predecessors.
///
/// A sibling whose key material the embedder cannot give now (a locked keyring) is skipped: the
/// others may hold the key, and a locked sibling is a condition, not a fault.
async fn held_by_siblings<D, S, R>(
    hive: &Hive<D, S, R>,
    who: IndividualId,
    doc: DocumentId,
    refs: &[Ref],
    learned: bool,
) -> Result<BTreeMap<Ref, SymmetricKey>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let mut found = BTreeMap::new();
    let siblings: Vec<IndividualId> =
        SqliteKeyhiveStore::<Ref, D>::registered_individuals(&hive.db)
            .await
            .map_err(fault)?
            .into_iter()
            .filter(|sibling| *sibling != who)
            .collect();
    if siblings.is_empty() {
        return Ok(found);
    }
    let power = Keyline::<Sendable>::effective_power(&hive.keyline, doc.into(), who.into())
        .await
        .map_err(fault)?
        .value;
    if !power.is_some_and(|power| power >= Power::Read) {
        return Ok(found);
    }
    let reader = hive.db.begin_read().await.map_err(fault)?;
    for sibling in siblings {
        if found.len() == refs.len() {
            break;
        }
        let Ok(keks) = hive.individuals.keks(sibling).await else {
            continue;
        };
        let store = SqliteKeyhiveStore::<Ref, D>::new(hive.db.clone(), sibling, keks);
        let missing: Vec<&Ref> = refs
            .iter()
            .filter(|content_ref| !found.contains_key(*content_ref))
            .collect();
        for content_ref in missing {
            let session = store.session(&reader);
            let kept = if learned {
                session.get_learned_content_key(doc, content_ref).await
            } else {
                session.get_cached_content_key(doc, content_ref).await
            }
            .map_err(fault)?;
            if let Some(key) = kept {
                found.insert(*content_ref, key);
            }
        }
    }
    D::end_read(reader).await.map_err(fault)?;
    Ok(found)
}

/// Before `who` encrypts `items`: store, under `who`'s own scope, the keys of the predecessors
/// outside the batch that only a sibling holds, which is where keyhive looks for them
/// (`load_content_keys`) before it refuses the write. It reads only for a predecessor the
/// instance does not hold in memory and `who`'s store lacks.
pub(super) async fn adopt_predecessors<D, S, R>(
    hive: &Hive<D, S, R>,
    inst: &Inst<D, S, R>,
    who: IndividualId,
    doc: DocumentId,
    items: &[Plain],
) -> Result<(), Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let heads: BTreeSet<_> = items.iter().map(|item| item.head).collect();
    let mut wanted: Vec<Ref> = Vec::new();
    for parent in items.iter().flat_map(|item| &item.parents) {
        let parent_ref = *parent.as_bytes();
        if !heads.contains(parent)
            && !wanted.contains(&parent_ref)
            && !inst.keyhive.has_key_for(doc, &parent_ref).await
        {
            wanted.push(parent_ref);
        }
    }
    if wanted.is_empty() {
        return Ok(());
    }
    let own = hive.kept_keys(inst, doc, &wanted, false).await?;
    wanted.retain(|content_ref| !own.contains_key(content_ref));
    if wanted.is_empty() {
        return Ok(());
    }
    let adopted: Vec<(Ref, SymmetricKey)> = held_by_siblings(hive, who, doc, &wanted, false)
        .await?
        .into_iter()
        .collect();
    if adopted.is_empty() {
        return Ok(());
    }
    hive.store_keys(inst, doc, &adopted, &[]).await
}

/// Open what is still closed in `plains` with the learned keys of `who`'s siblings, adding what
/// the opened items list to `listed`. Answers the references opened with their keys, which the
/// caller keeps as learned keys of `who`.
async fn open_closed<D, S, R>(
    hive: &Hive<D, S, R>,
    who: IndividualId,
    doc: DocumentId,
    items: &[Arc<EncryptedContent<Vec<u8>, Ref>>],
    plains: &mut [Option<Vec<u8>>],
    listed: &mut BTreeMap<Ref, SymmetricKey>,
) -> Result<Vec<(Ref, SymmetricKey)>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let still: Vec<Ref> = items
        .iter()
        .zip(plains.iter())
        .filter(|(_, plain)| plain.is_none())
        .map(|(item, _)| item.content_ref)
        .collect();
    if still.is_empty() {
        return Ok(Vec::new());
    }
    let shared = held_by_siblings(hive, who, doc, &still, true).await?;
    Ok(open_with(doc, items, plains, listed, |content_ref| {
        shared.get(content_ref).cloned()
    }))
}

/// Open what is closed in `plains` with keys kept before: first `who`'s own learned keys (a key
/// found through a descendant opens its content on its own, see [`Inst`]), then its siblings'
/// ([`open_closed`]). Answers only the siblings' references, which are new to `who`.
pub(super) async fn open_kept<D, S, R>(
    hive: &Hive<D, S, R>,
    inst: &Inst<D, S, R>,
    who: IndividualId,
    doc: DocumentId,
    items: &[Arc<EncryptedContent<Vec<u8>, Ref>>],
    plains: &mut [Option<Vec<u8>>],
    listed: &mut BTreeMap<Ref, SymmetricKey>,
) -> Result<Vec<(Ref, SymmetricKey)>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let wanted: Vec<Ref> = items
        .iter()
        .zip(plains.iter())
        .filter(|(_, plain)| plain.is_none())
        .map(|(item, _)| item.content_ref)
        .collect();
    if !wanted.is_empty() {
        let kept = hive.kept_keys(inst, doc, &wanted, true).await?;
        open_with(doc, items, plains, listed, |content_ref| {
            kept.get(content_ref).cloned()
        });
    }
    open_closed(hive, who, doc, items, plains, listed).await
}
