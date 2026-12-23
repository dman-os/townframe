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
//! Authorized by the asking individual's own standing: it must have `Read` or more over the
//! document, revocations counted. A membership plan checks the standing left by its batch, and
//! keeps any adopted keys in the same transaction; other callers see committed standing. A revoked
//! or never-admitted individual gets no keys. Nothing a remote can observe depends on this: the
//! individual still signs, acts and is the session of its own writes.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_sqlite::KekSource;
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
    inst: &Inst<D, S, R>,
    doc: DocumentId,
    refs: &[Ref],
    learned: bool,
    keks: Option<&BTreeMap<IndividualId, Arc<dyn KekSource>>>,
) -> Result<BTreeMap<Ref, SymmetricKey>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let who = inst.store.individual();
    let mut found = BTreeMap::new();
    let power = Keyline::<Sendable>::effective_power(&hive.routed_keyline, doc.into(), who.into())
        .await
        .map_err(fault)?
        .value;
    if !power.is_some_and(|power| power >= Power::Read) {
        return Ok(found);
    }
    // A membership plan already holds the writer and supplies the KEKs it resolved before
    // opening it. Outside a plan the embedder may resolve a KEK through this same database, so
    // never keep a reader across that lookup: a browser has one connection, and on native two
    // concurrent misses can occupy both readers and keep the epoch that opens them from landing.
    let siblings = if let Some(keks) = keks {
        keks.keys().copied().collect()
    } else {
        keyhive_sqlite::SqliteKeyhiveStore::<Ref, D>::registered_individuals(&hive.db)
            .await
            .map_err(fault)?
    };
    for sibling in siblings.into_iter().filter(|sibling| *sibling != who) {
        if found.len() == refs.len() {
            break;
        }
        let kek = match keks {
            Some(keks) => Arc::clone(&keks[&sibling]),
            None => match hive.individuals.keks(sibling).await {
                Ok(kek) => kek,
                Err(_) => continue,
            },
        };
        // Read all missing refs together, then release before asking for another KEK.
        let reader = hive.shared.reader(&hive.db).await.map_err(fault)?;
        let store = inst.store.for_individual(sibling, kek);
        let session = store.session(&reader);
        for content_ref in refs {
            if found.contains_key(content_ref) {
                continue;
            }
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
        reader.end().await.map_err(fault)?;
    }
    Ok(found)
}

/// Before `who` encrypts `items`: store, under `who`'s own scope, the keys of the predecessors
/// outside the batch that only a sibling holds, which is where keyhive looks for them
/// (`load_content_keys`) before it refuses the write. It reads only for a predecessor the
/// instance does not hold in memory and `who`'s store lacks.
pub(super) async fn adopt_predecessors<D, S, R>(
    hive: &Hive<D, S, R>,
    inst: &Inst<D, S, R>,
    doc: DocumentId,
    items: &[Plain],
    keks: Option<&BTreeMap<IndividualId, Arc<dyn KekSource>>>,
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
    let adopted: Vec<(Ref, SymmetricKey)> = held_by_siblings(hive, inst, doc, &wanted, false, keks)
        .await?
        .into_iter()
        .collect();
    if adopted.is_empty() {
        return Ok(());
    }
    if let Some(tx) = hive.shared.current() {
        let session = inst.store.session(tx.as_ref());
        for (content_ref, key) in &adopted {
            session
                .cache_content_key(doc, content_ref, key)
                .await
                .map_err(fault)?;
        }
        Ok(())
    } else {
        hive.store_keys(inst, doc, &adopted, &[]).await
    }
}

/// Open what is still closed in `plains` with the learned keys of `who`'s siblings, adding what
/// the opened items list to `listed`. Answers the references opened with their keys, which the
/// caller keeps as learned keys of `who`.
async fn open_closed<D, S, R>(
    hive: &Hive<D, S, R>,
    inst: &Inst<D, S, R>,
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
    let shared = held_by_siblings(hive, inst, doc, &still, true, None).await?;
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
    open_closed(hive, inst, doc, items, plains, listed).await
}
