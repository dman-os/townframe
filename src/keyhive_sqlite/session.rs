//! [`Session`]: the store's operations over a transaction or snapshot the caller owns.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use beekem::operation::CgkaOperation;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_content::reference::ContentRef;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::principal::individual::op::SignedKeyOp;
use keyhive_core::store::CgkaOpIndexRow;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_crypto::verified::Signed;
use keyhive_crypto::verified::Verified;
use sqlite_rs::Executor;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;

use crate::KekSource;
use crate::error::Error;
use crate::error::SecretFault;
use crate::error::StoredFault;
use crate::secret::Kind;
use crate::secret::open;
use crate::secret::seal;
use crate::sqlite::queries;

/// Headroom under SQLite's default `SQLITE_MAX_VARIABLE_NUMBER` of 32766.
const MAX_PARAMS: usize = 30_000;

const KEY_PAIR: &str = "kh_key_pair";
const PREKEY_OP: &str = "kh_prekey_op";
const CGKA_OP: &str = "kh_cgka_op";
const CONTENT_HEADS: &str = "kh_content_heads";
const CONTENT_KEY: &str = "kh_content_key";
const LEARNED_KEY: &str = "kh_learned_key";
const PENDING_EVENT: &str = "kh_pending_event";
const INDIVIDUAL: &str = "kh_individual";

/// The store's operations through `tx`, a transaction or read snapshot the caller owns:
/// [`KeyhiveStore`](keyhive_core::store::KeyhiveStore)'s methods without its futures, and
/// without a transaction of their own.
///
/// Reads need a [`QueryExecutor`] (a snapshot, or a writer transaction, which reads its own
/// writes); writes need an [`Executor`]. A write is in `tx` and for whoever reads through it
/// until `tx` commits, and for nobody if it rolls back. That is how keyhive rows commit with the
/// sedimentree and Keyline rows of the same database: take one writer transaction, hand it to each
/// store's `_in` entry point, commit once. Keyline answers can be read in the same snapshot as
/// keyhive's by sharing a read transaction the same way.
///
/// A session is one individual's: what it reads and writes of the secret tables (`kh_key_pair`,
/// `kh_content_key`, `kh_pending_event` and the DEKs in `kh_dek`) is that individual's rows and no
/// other's, sealed under DEKs that the individual's own key-encryption keys wrap. The rest (the
/// prekey and CGKA operations, the epochs, the content heads) is one copy every individual shares.
pub struct Session<'a, T, E> {
    pub(crate) tx: &'a E,
    pub(crate) individual: [u8; 32],
    pub(crate) keks: &'a dyn KekSource,
    _content: PhantomData<fn() -> T>,
}

impl<'a, T, E> Session<'a, T, E> {
    pub(crate) fn new(tx: &'a E, individual: [u8; 32], keks: &'a dyn KekSource) -> Self {
        Self {
            tx,
            individual,
            keks,
            _content: PhantomData,
        }
    }

    /// The individual's id as a column value.
    pub(crate) fn who(&self) -> Vec<u8> {
        self.individual.to_vec()
    }
}

/// Every individual `tx`'s database holds secrets for, in id order (see
/// [`Session::registered_individuals`]).
pub(crate) async fn registered(tx: &impl QueryExecutor) -> Result<Vec<IndividualId>, Error> {
    queries::individuals_registered(tx)
        .await?
        .iter()
        .map(|id| {
            Identifier::decode_field(id, "individual_id")
                .map(IndividualId::from)
                .map_err(|e| stored(INDIVIDUAL, id, e))
        })
        .collect()
}

/// The key epoch of `doc` as `tx` sees it (see [`Session::doc_epoch`]); the table is the replica's,
/// so no individual is involved.
pub(crate) async fn shared_doc_epoch(
    tx: &impl QueryExecutor,
    doc: DocumentId,
) -> Result<u64, Error> {
    let epoch = queries::doc_epoch(tx, document_bytes(doc)).await?;
    Ok(epoch.map_or(0, count))
}

/// Replace the content heads of `doc` in `tx` (see [`Session::put_content_heads`]); the table is
/// the replica's, so no individual is involved.
pub(crate) async fn shared_put_content_heads<T: ContentRef>(
    tx: &impl Executor,
    doc: DocumentId,
    heads: &[T],
) -> Result<(), Error> {
    let mut blob = Vec::new();
    for head in heads {
        head.encode_into(&mut blob);
    }
    queries::content_heads_put(tx, document_bytes(doc), blob).await?;
    Ok(())
}

fn stored(table: &'static str, key: &[u8], source: impl Into<StoredFault>) -> Error {
    Error::Stored {
        table,
        key: key.to_vec(),
        source: source.into(),
    }
}

/// A `count(*)` column, which is never negative.
fn count(ops: i64) -> u64 {
    u64::try_from(ops).expect("a count is not negative")
}

fn digest_of<X>(bytes: &[u8]) -> Digest<X> {
    let bytes: [u8; 32] = bytes.try_into().expect("a digest column is 32 bytes");
    Digest::from(bytes)
}

fn document_bytes(doc: DocumentId) -> Vec<u8> {
    Identifier::from(doc).to_bytes().to_vec()
}

fn individual_bytes(who: IndividualId) -> Vec<u8> {
    Identifier::from(who).to_bytes().to_vec()
}

fn encoded<X: Encode>(value: &X) -> Vec<u8> {
    value.encode().as_bytes().to_vec()
}

fn digests_bytes<X>(digests: &[Digest<X>]) -> Vec<Vec<u8>> {
    digests
        .iter()
        .map(|digest| digest.as_slice().to_vec())
        .collect()
}

/// What binds a sealed secret to its row.
fn row_aad(table: &str, key: &[&[u8]]) -> Vec<u8> {
    let mut aad = table.as_bytes().to_vec();
    aad.push(0);
    for part in key {
        aad.extend_from_slice(part);
    }
    aad
}

/// A prekey operation read from `(who, digest)`, verified, and checked to be that row's.
fn prekey_op(who: &[u8], digest: &[u8], signed: &[u8]) -> Result<Arc<KeyOp>, Error> {
    let fault = |source: StoredFault| stored(PREKEY_OP, digest, source);
    let op = SignedKeyOp::decode(signed)
        .map_err(|e| fault(e.into()))?
        .verify()
        .map_err(|e| fault(e.into()))?;
    if op.digest().as_slice() != digest || Identifier::to_bytes(&op.issuer()).as_slice() != who {
        return Err(fault(StoredFault::Identity));
    }
    Ok(Arc::new(op))
}

pub(crate) async fn cgka_ops(
    tx: &impl sqlite_rs::QueryExecutor,
    doc: DocumentId,
) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error> {
    queries::cgka_ops_of(tx, document_bytes(doc))
        .await?
        .iter()
        .map(|row| cgka_op(&row.digest, &row.signed))
        .collect()
}

fn cgka_op(digest: &[u8], signed: &[u8]) -> Result<Arc<Verified<CgkaOperation>>, Error> {
    let fault = |source: StoredFault| stored(CGKA_OP, digest, source);
    let op = Signed::<CgkaOperation>::decode(signed)
        .map_err(|e| fault(e.into()))?
        .verify()
        .map_err(|e| fault(e.into()))?;
    if op.digest().as_slice() != digest {
        return Err(fault(StoredFault::Identity));
    }
    Ok(Arc::new(op))
}

// A digest identifies its value, so keeping one that is already held either changes nothing or
// carries different bytes, which is a bug that `004_append_only.sql` turns into an abort. The upsert
// rewrites only a row whose bytes differ, so the common re-keep of identical bytes writes nothing.
pub(crate) const UPSERT_PREKEY_OP: &str = "\nON CONFLICT (individual_id, digest) DO UPDATE\n   SET signed = excluded.signed\n WHERE signed IS NOT excluded.signed";
pub(crate) const UPSERT_CGKA_OP: &str = "\nON CONFLICT (doc_id, digest) DO UPDATE\n   SET signed = excluded.signed\n WHERE signed IS NOT excluded.signed";
pub(crate) const UPSERT_PENDING_EVENT: &str = "\nON CONFLICT (individual_id, digest) DO UPDATE\n   SET event = excluded.event\n WHERE event IS NOT excluded.event";

/// Run `INSERT ... VALUES` for `rows` in statements that stay under SQLite's variable limit.
/// `head` is a builder holding the statement up to and including `VALUES `.
async fn insert_rows<R: sqlite_rs::BindTuple>(
    tx: &impl Executor,
    head: Sql,
    width: usize,
    rows: Vec<R>,
    tail: &str,
) -> Result<(), Error> {
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let mut sql = head.clone();
        for (index, row) in rows.by_ref().take(MAX_PARAMS / width).enumerate() {
            if index != 0 {
                sql.push(", ");
            }
            row.bind_tuple(&mut sql);
        }
        sql.push(tail);
        sql.execute(tx).await?;
    }
    Ok(())
}

impl<T: ContentRef, E: QueryExecutor> Session<'_, T, E> {
    /// Rows of `table` where `column` is `key` and `digest` is among `digests`, as
    /// `(digest, signed)`, chunked under the variable limit.
    async fn by_digests(
        &self,
        select: Sql,
        key: Vec<u8>,
        digests: Vec<Vec<u8>>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
        let mut found = Vec::new();
        for chunk in digests.chunks(MAX_PARAMS - 1) {
            let mut sql = select.clone();
            sql.bind(key.clone()).push(" AND digest IN ");
            sql.bind_list(chunk.iter().cloned());
            found.extend(sql.query(self.tx).await?.all::<(Vec<u8>, Vec<u8>)>()?);
        }
        Ok(found)
    }

    pub async fn load_key_pairs(&self) -> Result<BTreeMap<ShareKey, ShareSecretKey>, Error> {
        let rows = queries::key_pairs_all(self.tx, self.who()).await?;
        let mut deks = HashMap::new();
        let mut pairs = BTreeMap::new();
        for row in rows {
            let key = (row.dek_id.clone(), row.dek_version);
            if !deks.contains_key(&key) {
                let dek = self.dek(KEY_PAIR, &row.dek_id, row.dek_version).await?;
                deks.insert(key.clone(), dek);
            }
            let aad = row_aad(KEY_PAIR, &[&self.individual, &row.public_key]);
            let secret = open(&deks[&key], &aad, &row.nonce, &row.sealed).map_err(|source| {
                Error::Secret {
                    table: KEY_PAIR,
                    source,
                }
            })?;
            let secret = ShareSecretKey::try_from_slice(&secret).ok_or(Error::Secret {
                table: KEY_PAIR,
                source: SecretFault::Shape,
            })?;
            let public = ShareKey::decode(&row.public_key)
                .map_err(|e| stored(KEY_PAIR, &row.public_key, e))?;
            if secret.share_key() != public {
                return Err(stored(KEY_PAIR, &row.public_key, StoredFault::Identity));
            }
            pairs.insert(public, secret);
        }
        Ok(pairs)
    }

    pub async fn load_prekey_ops(&self, who: IndividualId) -> Result<Vec<Arc<KeyOp>>, Error> {
        let who = individual_bytes(who);
        queries::prekey_ops_of(self.tx, who.clone())
            .await?
            .iter()
            .map(|row| prekey_op(&who, &row.digest, &row.signed))
            .collect()
    }

    /// [`load_prekey_ops`](Self::load_prekey_ops) of each of `who`, an individual with none left
    /// out: one statement per `MAX_PARAMS` individuals, however many are asked.
    pub async fn load_prekey_ops_of(
        &self,
        who: &[IndividualId],
    ) -> Result<BTreeMap<IndividualId, Vec<Arc<KeyOp>>>, Error> {
        let mut found: BTreeMap<IndividualId, Vec<Arc<KeyOp>>> = BTreeMap::new();
        for chunk in who.chunks(MAX_PARAMS) {
            let mut sql = Sql::new(
                "SELECT individual_id\n     , digest\n     , signed\n  FROM kh_prekey_op\n WHERE individual_id IN ",
            );
            sql.bind_list(chunk.iter().map(|id| individual_bytes(*id)));
            for (individual, digest, signed) in
                sql.query(self.tx)
                    .await?
                    .all::<(Vec<u8>, Vec<u8>, Vec<u8>)>()?
            {
                let op = prekey_op(&individual, &digest, &signed)?;
                let id = Identifier::decode_field(&individual, "individual_id")
                    .map(IndividualId::from)
                    .map_err(|e| stored(PREKEY_OP, &individual, e))?;
                found.entry(id).or_default().push(op);
            }
        }
        Ok(found)
    }

    /// In the order of `digests`, a digest listed twice yielding its operation twice, as the
    /// in-memory store does.
    pub async fn load_prekey_ops_by_digest(
        &self,
        who: IndividualId,
        digests: &[Digest<KeyOp>],
    ) -> Result<Vec<Arc<KeyOp>>, Error> {
        let who = individual_bytes(who);
        let select =
            Sql::new("SELECT digest\n     , signed\n  FROM kh_prekey_op\n WHERE individual_id = ");
        let found = self
            .by_digests(select, who.clone(), digests_bytes(digests))
            .await?;
        let mut ops = HashMap::new();
        for (digest, signed) in found {
            let op = prekey_op(&who, &digest, &signed)?;
            ops.insert(digest, op);
        }
        Ok(digests
            .iter()
            .filter_map(|digest| ops.get(digest.as_slice()).cloned())
            .collect())
    }

    pub async fn list_prekey_op_digests(
        &self,
        who: IndividualId,
    ) -> Result<Vec<Digest<KeyOp>>, Error> {
        let rows = queries::prekey_op_digests_of(self.tx, individual_bytes(who)).await?;
        Ok(rows.iter().map(|digest| digest_of(digest)).collect())
    }

    /// The store-wide count of prekey and CGKA operations: one row, which the insert of each
    /// operation that was not held bumps (a trigger, so a duplicate that is ignored does not).
    pub async fn total_op_count(&self) -> Result<u64, Error> {
        let ops = queries::total_op_count(self.tx)
            .await?
            .expect("the migration inserts the counter's row");
        Ok(count(ops))
    }

    /// The document's key epoch: how many of its CGKA operations the store holds, which only
    /// grows. 0 for a document with none. A point read of `kh_doc_epoch`, which the insert of
    /// each operation bumps (a trigger, so an ignored duplicate does not).
    pub async fn doc_epoch(&self, doc: DocumentId) -> Result<u64, Error> {
        shared_doc_epoch(self.tx, doc).await
    }

    pub async fn list_individuals(&self) -> Result<Vec<IndividualId>, Error> {
        queries::individuals(self.tx)
            .await?
            .iter()
            .map(|id| {
                Identifier::decode_field(id, "individual_id")
                    .map(IndividualId::from)
                    .map_err(|e| stored(PREKEY_OP, id, e))
            })
            .collect()
    }

    /// Which of `who` hold prekey operations here: the individuals this database has heard from.
    pub async fn holds_prekeys(
        &self,
        who: &BTreeSet<IndividualId>,
    ) -> Result<BTreeSet<IndividualId>, Error> {
        let mut found = BTreeSet::new();
        let ids: Vec<Vec<u8>> = who.iter().copied().map(individual_bytes).collect();
        for chunk in ids.chunks(MAX_PARAMS) {
            let mut sql = Sql::new(
                "SELECT DISTINCT individual_id\n  FROM kh_prekey_op\n WHERE individual_id IN ",
            );
            sql.bind_list(chunk.iter().cloned());
            for (id,) in sql.query(self.tx).await?.all::<(Vec<u8>,)>()? {
                found.insert(
                    Identifier::decode_field(&id, "individual_id")
                        .map(IndividualId::from)
                        .map_err(|e| stored(PREKEY_OP, &id, e))?,
                );
            }
        }
        Ok(found)
    }

    /// Every individual this database holds secrets for
    /// ([`register_individual`](Self::register_individual)), in id order, whichever individual the
    /// session is. (Not [`list_individuals`](Self::list_individuals), which lists every individual
    /// with prekey operations, ours and others'.)
    pub async fn registered_individuals(&self) -> Result<Vec<IndividualId>, Error> {
        registered(self.tx).await
    }

    pub async fn load_cgka_ops(
        &self,
        doc: DocumentId,
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error> {
        cgka_ops(self.tx, doc).await
    }

    /// [`load_cgka_ops`](Self::load_cgka_ops) of each of `docs`, concatenated: one statement per
    /// `MAX_PARAMS` documents, however many are asked.
    pub async fn load_cgka_ops_of(
        &self,
        docs: &[DocumentId],
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error> {
        let mut ops = Vec::new();
        for chunk in docs.chunks(MAX_PARAMS) {
            let mut sql =
                Sql::new("SELECT digest\n     , signed\n  FROM kh_cgka_op\n WHERE doc_id IN ");
            sql.bind_list(chunk.iter().map(|doc| document_bytes(*doc)));
            for (digest, signed) in sql.query(self.tx).await?.all::<(Vec<u8>, Vec<u8>)>()? {
                ops.push(cgka_op(&digest, &signed)?);
            }
        }
        Ok(ops)
    }

    /// In the order of `digests`, as [`load_prekey_ops_by_digest`](Self::load_prekey_ops_by_digest).
    pub async fn load_cgka_ops_by_digest(
        &self,
        doc: DocumentId,
        digests: &[Digest<CgkaOperation>],
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error> {
        let select = Sql::new("SELECT digest\n     , signed\n  FROM kh_cgka_op\n WHERE doc_id = ");
        let found = self
            .by_digests(select, document_bytes(doc), digests_bytes(digests))
            .await?;
        let mut ops = HashMap::new();
        for (digest, signed) in found {
            let op = cgka_op(&digest, &signed)?;
            ops.insert(digest, op);
        }
        Ok(digests
            .iter()
            .filter_map(|digest| ops.get(digest.as_slice()).cloned())
            .collect())
    }

    /// The operations' digests with their predecessors' (no operation is read, or verified: the
    /// predecessors are the columns the append copied out of each).
    pub async fn list_cgka_op_index(&self, doc: DocumentId) -> Result<Vec<CgkaOpIndexRow>, Error> {
        let mut index: Vec<CgkaOpIndexRow> = Vec::new();
        let mut last: Option<Vec<u8>> = None;
        for row in queries::cgka_op_index_of(self.tx, document_bytes(doc)).await? {
            // The join yields one operation's rows together.
            if last.as_deref() != Some(&row.digest) {
                index.push(CgkaOpIndexRow {
                    digest: digest_of(&row.digest),
                    predecessors: Vec::new(),
                });
                last = Some(row.digest);
            }
            if let Some(predecessor) = row.predecessor {
                index
                    .last_mut()
                    .expect("a row was pushed above")
                    .predecessors
                    .push(digest_of(&predecessor));
            }
        }
        Ok(index)
    }

    pub async fn list_documents(&self) -> Result<Vec<DocumentId>, Error> {
        queries::documents(self.tx)
            .await?
            .iter()
            .map(|id| {
                Identifier::decode_field(id, "doc_id")
                    .map(DocumentId::from)
                    .map_err(|e| stored(CGKA_OP, id, e))
            })
            .collect()
    }

    pub async fn load_content_heads(&self, doc: DocumentId) -> Result<Option<Vec<T>>, Error> {
        let doc = document_bytes(doc);
        let Some(blob) = queries::content_heads_get(self.tx, doc.clone()).await? else {
            return Ok(None);
        };
        let mut rest = blob.as_slice();
        let mut heads = Vec::new();
        while !rest.is_empty() {
            let (head, after) = T::decode_next(rest).map_err(|e| stored(CONTENT_HEADS, &doc, e))?;
            heads.push(head);
            rest = after;
        }
        Ok(Some(heads))
    }

    pub async fn get_cached_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
    ) -> Result<Option<SymmetricKey>, Error> {
        let doc = document_bytes(doc);
        let content_ref = encoded(content_ref);
        let Some(row) =
            queries::content_key_get(self.tx, self.who(), doc.clone(), content_ref.clone()).await?
        else {
            return Ok(None);
        };
        let dek = self.dek(CONTENT_KEY, &row.dek_id, row.dek_version).await?;
        let aad = row_aad(CONTENT_KEY, &[&self.individual, &doc, &content_ref]);
        let key = open(&dek, &aad, &row.nonce, &row.sealed).map_err(|source| Error::Secret {
            table: CONTENT_KEY,
            source,
        })?;
        SymmetricKey::try_from_slice(&key)
            .map(Some)
            .ok_or(Error::Secret {
                table: CONTENT_KEY,
                source: SecretFault::Shape,
            })
    }

    /// The key this individual learned of `content_ref` through a later write's envelope and
    /// checked by opening the content with it (see [`Self::cache_learned_content_key`]).
    pub async fn get_learned_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
    ) -> Result<Option<SymmetricKey>, Error> {
        let doc = document_bytes(doc);
        let content_ref = encoded(content_ref);
        let Some(row) =
            queries::learned_key_get(self.tx, self.who(), doc.clone(), content_ref.clone()).await?
        else {
            return Ok(None);
        };
        let dek = self.dek(LEARNED_KEY, &row.dek_id, row.dek_version).await?;
        let aad = row_aad(LEARNED_KEY, &[&self.individual, &doc, &content_ref]);
        let key = open(&dek, &aad, &row.nonce, &row.sealed).map_err(|source| Error::Secret {
            table: LEARNED_KEY,
            source,
        })?;
        SymmetricKey::try_from_slice(&key)
            .map(Some)
            .ok_or(Error::Secret {
                table: LEARNED_KEY,
                source: SecretFault::Shape,
            })
    }

    pub async fn load_pending_events(&self) -> Result<Vec<StaticEvent<T>>, Error> {
        queries::pending_events_all(self.tx, self.who())
            .await?
            .iter()
            .map(|row| {
                let event = StaticEvent::<T>::decode(&row.event)
                    .map_err(|e| stored(PENDING_EVENT, &row.digest, e))?;
                if event.digest().as_slice() != row.digest {
                    return Err(stored(PENDING_EVENT, &row.digest, StoredFault::Identity));
                }
                Ok(event)
            })
            .collect()
    }
}

impl<T: ContentRef, E: Executor> Session<'_, T, E> {
    /// Record that this database holds secrets for the session's individual. Recording it again
    /// changes nothing. The secret tables do not require it (an individual's rows are its own
    /// whether or not it is listed); it is what
    /// [`registered_individuals`](Self::registered_individuals) lists.
    pub async fn register_individual(&self) -> Result<(), Error> {
        queries::individual_insert(self.tx, self.who()).await?;
        Ok(())
    }

    pub async fn put_key_pairs(&self, pairs: &[(ShareKey, ShareSecretKey)]) -> Result<(), Error> {
        if pairs.is_empty() {
            return Ok(());
        }
        // A public key is a function of its secret, so a pair that is kept again carries the secret
        // that is held, however its sealed bytes differ (a fresh nonce each time). That is what
        // makes ignoring the conflict safe, and a pair that breaks it is a bug in the caller.
        assert!(
            pairs
                .iter()
                .all(|(public, secret)| secret.share_key() == *public),
            "kh_key_pair: a public key was given with a secret that does not derive it",
        );
        let dek = self.dek_for_write(KEY_PAIR, Kind::KeyPair).await?;
        let rows = pairs
            .iter()
            .map(|(public, secret)| {
                let aad = row_aad(KEY_PAIR, &[&self.individual, public.as_bytes()]);
                let (sealed, nonce) = seal(&dek, &aad, secret.as_slice());
                (
                    self.who(),
                    public.as_bytes().to_vec(),
                    sealed,
                    nonce,
                    dek.id.clone(),
                    dek.version,
                )
            })
            .collect();
        let head = Sql::new(
            "INSERT INTO kh_key_pair\n     ( individual_id\n     , public_key\n     , sealed\n     , nonce\n     , dek_id\n     , dek_version\n     )\nVALUES ",
        );
        insert_rows(self.tx, head, 6, rows, " ON CONFLICT DO NOTHING").await
    }

    pub async fn append_prekey_ops(
        &self,
        who: IndividualId,
        ops: &[Arc<KeyOp>],
    ) -> Result<(), Error> {
        let who = individual_bytes(who);
        let rows = ops
            .iter()
            .map(|op| {
                (
                    who.clone(),
                    op.digest().as_slice().to_vec(),
                    encoded(&op.signed()),
                )
            })
            .collect();
        let head = Sql::new(
            "INSERT INTO kh_prekey_op\n     ( individual_id\n     , digest\n     , signed\n     )\nVALUES ",
        );
        insert_rows(self.tx, head, 3, rows, UPSERT_PREKEY_OP).await
    }

    pub async fn append_cgka_ops(
        &self,
        doc: DocumentId,
        ops: &[Arc<Verified<CgkaOperation>>],
    ) -> Result<(), Error> {
        let doc = document_bytes(doc);
        let rows = ops
            .iter()
            .map(|op| {
                (
                    doc.clone(),
                    op.digest().as_slice().to_vec(),
                    encoded(&**op.signed()),
                )
            })
            .collect();
        let head = Sql::new(
            "INSERT INTO kh_cgka_op\n     ( doc_id\n     , digest\n     , signed\n     )\nVALUES ",
        );
        insert_rows(self.tx, head, 3, rows, UPSERT_CGKA_OP).await?;
        let edges = ops
            .iter()
            .flat_map(|op| {
                let digest = op.digest().as_slice().to_vec();
                let doc = doc.clone();
                op.payload().predecessors().iter().map(move |predecessor| {
                    (doc.clone(), digest.clone(), predecessor.as_slice().to_vec())
                })
            })
            .collect();
        let head = Sql::new(
            "INSERT INTO kh_cgka_op_pred\n     ( doc_id\n     , digest\n     , predecessor\n     )\nVALUES ",
        );
        insert_rows(self.tx, head, 3, edges, " ON CONFLICT DO NOTHING").await
    }

    pub async fn put_content_heads(&self, doc: DocumentId, heads: &[T]) -> Result<(), Error> {
        shared_put_content_heads(self.tx, doc, heads).await
    }

    pub async fn cache_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
        key: &SymmetricKey,
    ) -> Result<(), Error> {
        let dek = self.dek_for_write(CONTENT_KEY, Kind::ContentKey).await?;
        let doc_bytes = document_bytes(doc);
        let ref_bytes = encoded(content_ref);
        let aad = row_aad(CONTENT_KEY, &[&self.individual, &doc_bytes, &ref_bytes]);
        let (sealed, nonce) = seal(&dek, &aad, key.as_slice());
        queries::content_key_put(
            self.tx,
            self.who(),
            doc_bytes,
            ref_bytes,
            sealed,
            nonce,
            dek.id,
            dek.version,
        )
        .await?;
        // A key already held for this content stays (the first wins). keyhive documents a key as a
        // function of its content, yet plan commits in `big_hive`'s `ephemeral_keys` and conformance
        // tests reach here with a different key for a held ref, so it is not treated as an error.
        // `MemoryKeyhiveStore` replaces instead; which is right is open (see the 159 report).
        Ok(())
    }

    /// Keep `key` as the key of `content_ref` that was learned through a descendant and opened
    /// it. Content this individual wrote is never kept here: its key is in `kh_content_key`,
    /// which does not open anything (a write is unopenable until its rotation is applied).
    pub async fn cache_learned_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
        key: &SymmetricKey,
    ) -> Result<(), Error> {
        let dek = self.dek_for_write(LEARNED_KEY, Kind::ContentKey).await?;
        let doc_bytes = document_bytes(doc);
        let ref_bytes = encoded(content_ref);
        let aad = row_aad(LEARNED_KEY, &[&self.individual, &doc_bytes, &ref_bytes]);
        let (sealed, nonce) = seal(&dek, &aad, key.as_slice());
        queries::learned_key_put(
            self.tx,
            self.who(),
            doc_bytes,
            ref_bytes,
            sealed,
            nonce,
            dek.id,
            dek.version,
        )
        .await?;
        // A key already learned for this content stays, as for `cache_content_key`.
        Ok(())
    }

    pub async fn put_pending_events(&self, events: &[StaticEvent<T>]) -> Result<(), Error> {
        let rows = events
            .iter()
            .map(|event| {
                (
                    self.who(),
                    event.digest().as_slice().to_vec(),
                    encoded(event),
                )
            })
            .collect();
        let head = Sql::new(
            "INSERT INTO kh_pending_event\n     ( individual_id\n     , digest\n     , event\n     )\nVALUES ",
        );
        insert_rows(self.tx, head, 3, rows, UPSERT_PENDING_EVENT).await
    }

    pub async fn drop_pending_events(
        &self,
        digests: &[Digest<StaticEvent<T>>],
    ) -> Result<(), Error> {
        for chunk in digests_bytes(digests).chunks(MAX_PARAMS - 1) {
            let mut sql = Sql::new("DELETE FROM kh_pending_event\n WHERE individual_id =");
            sql.bind(self.who()).push("\n   AND digest IN ");
            sql.bind_list(chunk.iter().cloned());
            sql.execute(self.tx).await?;
        }
        Ok(())
    }
}
