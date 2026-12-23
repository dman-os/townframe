//! [`SqliteKeyhiveStore`] and its [`KeyhiveStore`] implementation.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;

use beekem::operation::CgkaOperation;
use future_form::FutureForm;
use future_form::Local;
use future_form::Sendable;
use future_form::future_form;
use keyhive_content::reference::ContentRef;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_core::store::CgkaOpIndexRow;
use keyhive_core::store::KeyhiveStore;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_crypto::verified::Verified;
use sqlite_rs::Reader;
use sqlite_rs::SharedTx;
use sqlite_rs::SqliteDb;

use crate::KekSource;
use crate::error::Error;
use crate::session::Session;

/// The keyhive state of one replica in a SQLite database, as one individual sees it.
///
/// A database holds the secrets of several individuals over one shared copy of everything public
/// (prekey and CGKA operations, epochs, content heads). A store is one individual's handle: the
/// secret tables it reads and writes (key pairs, cached content keys, waiting events, the DEKs
/// that seal them) are that individual's rows, sealed under key-encryption keys that individual's
/// `keks` provides, and the rest is the shared copy. Another individual's secrets are not
/// reachable through it: a read does not return them, and its own keys do not open them.
/// [`for_individual`](Self::for_individual) makes the handle of another individual over the same
/// database.
///
/// Clones share the database handle and the key source. Used as a [`KeyhiveStore`], each call is
/// its own transaction (a read snapshot, or a writer transaction that commits when the call
/// succeeds). To commit keyhive rows together with others, open the transaction yourself and use
/// [`session`](Self::session).
pub struct SqliteKeyhiveStore<T, D: SqliteDb> {
    db: D,
    individual: IndividualId,
    keks: Arc<dyn KekSource>,
    /// Set on a handle made by [`routed`](Self::routed).
    route: Option<SharedTx<D::Write>>,
    _content: PhantomData<fn() -> T>,
}

impl<T, D: SqliteDb> Clone for SqliteKeyhiveStore<T, D> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            individual: self.individual,
            keks: Arc::clone(&self.keks),
            route: self.route.clone(),
            _content: PhantomData,
        }
    }
}

impl<T: ContentRef, D: SqliteDb> SqliteKeyhiveStore<T, D> {
    /// Attach to `db` as `individual`, which must have been registered with
    /// [`MIGRATIONS`](crate::MIGRATIONS) under [`MIGRATION_TABLE`](crate::MIGRATION_TABLE).
    /// `individual`'s secrets are sealed under DEKs that `keks` wraps.
    pub fn new(db: D, individual: IndividualId, keks: impl KekSource) -> Self {
        Self {
            db,
            individual,
            keks: Arc::new(keks),
            route: None,
            _content: PhantomData,
        }
    }

    /// The handle of `individual` over the same database, and the same routed transaction if this
    /// one is routed. It reads and writes the shared copy as this one does, and secrets of its
    /// own, under the key-encryption keys of `keks`.
    pub fn for_individual(&self, individual: IndividualId, keks: impl KekSource) -> Self {
        Self {
            db: self.db.clone(),
            individual,
            keks: Arc::new(keks),
            route: self.route.clone(),
            _content: PhantomData,
        }
    }

    /// Every individual `db` holds secrets for ([`Session::register_individual`]), in id order,
    /// read in a snapshot of its own: it needs no handle, so a host can list its individuals
    /// before it has opened any.
    pub async fn registered_individuals(db: &D) -> Result<Vec<IndividualId>, Error> {
        let tx = Reader::snapshot(db).await?;
        let registered = crate::session::registered(&tx).await?;
        tx.end().await?;
        Ok(registered)
    }

    /// Forget `individual`'s registration row: the database no longer lists it as an individual
    /// it holds secrets for, so [`registered_individuals`](Self::registered_individuals) and a
    /// host loading them at open stop counting it. Its rows stay; this ends only the listing that
    /// lets a hive act as it.
    pub async fn forget_individual(db: &D, individual: IndividualId) -> Result<(), Error> {
        let tx = db.begin_write().await?;
        crate::sqlite::queries::individual_delete(
            &tx,
            Identifier::from(individual).to_bytes().to_vec(),
        )
        .await?;
        D::commit(tx).await?;
        Ok(())
    }

    /// Whether `db` holds a CGKA operation of `doc`: it is a document whose group state this
    /// replica has begun to learn. A group, or a document this replica was only granted over, has
    /// none. A point read of `kh_doc_epoch` in a snapshot of its own.
    pub async fn has_cgka_ops(db: &D, doc: DocumentId) -> Result<bool, Error> {
        let tx = Reader::snapshot(db).await?;
        let epoch = crate::sqlite::queries::doc_epoch(&tx, doc.to_bytes().to_vec()).await?;
        tx.end().await?;
        Ok(epoch.is_some())
    }

    /// The verified CGKA operations of `doc` in `tx`. These public rows are shared;
    /// an audit need not unlock any individual's secrets to read them.
    pub async fn cgka_ops_in(
        tx: &impl sqlite_rs::QueryExecutor,
        doc: DocumentId,
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error> {
        crate::session::cgka_ops(tx, doc).await
    }

    /// The key epoch of each of `docs` ([`Session::doc_epoch`]), in the order asked, read in one
    /// snapshot of its own. The epoch table is the replica's, not an individual's, so it needs no
    /// handle and no opened individual: a host can read it before it has opened any.
    pub async fn doc_epochs(db: &D, docs: &[DocumentId]) -> Result<Vec<u64>, Error> {
        let tx = Reader::snapshot(db).await?;
        let mut epochs = Vec::with_capacity(docs.len());
        for doc in docs {
            let epoch = crate::sqlite::queries::doc_epoch(&tx, doc.to_bytes().to_vec()).await?;
            epochs.push(epoch.map_or(0, |epoch| {
                u64::try_from(epoch).expect("a stored epoch is not negative")
            }));
        }
        tx.end().await?;
        Ok(epochs)
    }

    /// The key epoch of `doc` as the transaction `tx` sees it ([`Session::doc_epoch`]). The epoch
    /// table is the replica's, not an individual's, so it needs no handle: a commit that checks an
    /// epoch inside its own transaction does not pick an individual to read it as.
    pub async fn doc_epoch_in(
        tx: &impl sqlite_rs::QueryExecutor,
        doc: DocumentId,
    ) -> Result<u64, Error> {
        crate::session::shared_doc_epoch(tx, doc).await
    }

    /// Replace the content heads of `doc` in the transaction `tx`
    /// ([`Session::put_content_heads`]). The heads are the replica's, one copy every individual
    /// shares, so a frontier's publication needs no individual to write them as.
    pub async fn put_content_heads_in(
        tx: &impl sqlite_rs::Executor,
        doc: DocumentId,
        heads: &[T],
    ) -> Result<(), Error> {
        crate::session::shared_put_content_heads(tx, doc, heads).await
    }

    /// The individual whose secrets this handle reads and writes.
    pub fn individual(&self) -> IndividualId {
        self.individual
    }

    /// A handle to the same state whose trait calls run inside the transaction opened on `tx`,
    /// while one is open: reads see its rows, and writes land in it for the caller to commit.
    /// While none is open it behaves as `self`, and `self` and its other clones are unaffected.
    /// See [`SharedTx`].
    ///
    /// A keyhive reads its store while it runs an operation (hydrating a document a membership
    /// change affects), and a backend without concurrent readers cannot open a snapshot under the
    /// writer it is running beneath, so a keyhive that is given a routed handle reads through the
    /// transaction its operation runs in.
    pub fn routed(&self, tx: SharedTx<D::Write>) -> Self {
        Self {
            db: self.db.clone(),
            individual: self.individual,
            keks: Arc::clone(&self.keks),
            route: Some(tx),
            _content: PhantomData,
        }
    }

    /// The operations of this store through `tx`, a transaction or snapshot of this database that
    /// the caller owns. See [`Session`].
    pub fn session<'a, E>(&'a self, tx: &'a E) -> Session<'a, T, E> {
        Session::new(
            tx,
            Identifier::from(self.individual).to_bytes(),
            &*self.keks,
        )
    }
}
/// Run `$body` over a session of a fresh read snapshot, then end the snapshot. A routed handle
/// with a transaction open reads through that one instead, and leaves it open. An error before the
/// end drops the snapshot, which releases it.
macro_rules! read {
    ($store:ident, $session:ident => $body:expr) => {{
        let tx = match &$store.route {
            Some(route) => route.reader(&$store.db).await?,
            None => Reader::snapshot(&$store.db).await?,
        };
        let out = {
            let $session = $store.session(&tx);
            $body.await?
        };
        tx.end().await?;
        Ok(out)
    }};
}

/// Run `$body` over a session of a fresh writer transaction, and commit it. An error before the
/// commit drops the transaction, which rolls it back. A routed handle with a transaction open
/// writes into that one instead, and its owner commits.
macro_rules! write {
    ($store:ident, $session:ident => $body:expr) => {{
        if let Some(shared) = $store.route.as_ref().and_then(SharedTx::current) {
            let $session = $store.session(&*shared);
            $body.await?;
            return Ok(());
        }
        let tx = $store.db.begin_write().await?;
        {
            let $session = $store.session(&tx);
            $body.await?;
        }
        D::commit(tx).await?;
        Ok(())
    }};
}

#[future_form(Sendable where T: Send + Sync, Local)]
impl<F: FutureForm, T: ContentRef, D: SqliteDb> KeyhiveStore<F, T> for SqliteKeyhiveStore<T, D> {
    type Error = Error;

    fn load_key_pairs(
        &self,
    ) -> F::Future<'_, Result<BTreeMap<ShareKey, ShareSecretKey>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_key_pairs()) })
    }

    fn put_key_pairs<'a>(
        &'a self,
        pairs: &'a [(ShareKey, ShareSecretKey)],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.put_key_pairs(pairs)) })
    }

    fn load_prekey_ops(
        &self,
        who: IndividualId,
    ) -> F::Future<'_, Result<Vec<Arc<KeyOp>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_prekey_ops(who)) })
    }

    fn load_prekey_ops_of<'a>(
        &'a self,
        who: &'a [IndividualId],
    ) -> F::Future<'a, Result<BTreeMap<IndividualId, Vec<Arc<KeyOp>>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_prekey_ops_of(who)) })
    }

    fn append_prekey_ops<'a>(
        &'a self,
        who: IndividualId,
        ops: &'a [Arc<KeyOp>],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.append_prekey_ops(who, ops)) })
    }

    fn load_prekey_ops_by_digest<'a>(
        &'a self,
        who: IndividualId,
        digests: &'a [Digest<KeyOp>],
    ) -> F::Future<'a, Result<Vec<Arc<KeyOp>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_prekey_ops_by_digest(who, digests)) })
    }

    fn list_prekey_op_digests(
        &self,
        who: IndividualId,
    ) -> F::Future<'_, Result<Vec<Digest<KeyOp>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.list_prekey_op_digests(who)) })
    }

    fn total_op_count(&self) -> F::Future<'_, Result<u64, Self::Error>> {
        F::from_future(async move { read!(self, s => s.total_op_count()) })
    }

    fn list_individuals(&self) -> F::Future<'_, Result<Vec<IndividualId>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.list_individuals()) })
    }

    fn load_cgka_ops(
        &self,
        doc: DocumentId,
    ) -> F::Future<'_, Result<Vec<Arc<Verified<CgkaOperation>>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_cgka_ops(doc)) })
    }

    fn load_cgka_ops_of<'a>(
        &'a self,
        docs: &'a [DocumentId],
    ) -> F::Future<'a, Result<Vec<Arc<Verified<CgkaOperation>>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_cgka_ops_of(docs)) })
    }

    fn load_cgka_ops_by_digest<'a>(
        &'a self,
        doc: DocumentId,
        digests: &'a [Digest<CgkaOperation>],
    ) -> F::Future<'a, Result<Vec<Arc<Verified<CgkaOperation>>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_cgka_ops_by_digest(doc, digests)) })
    }

    fn list_cgka_op_index(
        &self,
        doc: DocumentId,
    ) -> F::Future<'_, Result<Vec<CgkaOpIndexRow>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.list_cgka_op_index(doc)) })
    }

    fn append_cgka_ops<'a>(
        &'a self,
        doc: DocumentId,
        ops: &'a [Arc<Verified<CgkaOperation>>],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.append_cgka_ops(doc, ops)) })
    }

    fn list_documents(&self) -> F::Future<'_, Result<Vec<DocumentId>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.list_documents()) })
    }

    fn load_content_heads(
        &self,
        doc: DocumentId,
    ) -> F::Future<'_, Result<Option<Vec<T>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_content_heads(doc)) })
    }

    fn put_content_heads<'a>(
        &'a self,
        doc: DocumentId,
        heads: &'a [T],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.put_content_heads(doc, heads)) })
    }

    fn get_cached_content_key<'a>(
        &'a self,
        doc: DocumentId,
        content_ref: &'a T,
    ) -> F::Future<'a, Result<Option<SymmetricKey>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.get_cached_content_key(doc, content_ref)) })
    }

    fn cache_content_key<'a>(
        &'a self,
        doc: DocumentId,
        content_ref: &'a T,
        key: &'a SymmetricKey,
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.cache_content_key(doc, content_ref, key)) })
    }

    fn load_pending_events(&self) -> F::Future<'_, Result<Vec<StaticEvent<T>>, Self::Error>> {
        F::from_future(async move { read!(self, s => s.load_pending_events()) })
    }

    fn put_pending_events<'a>(
        &'a self,
        events: &'a [StaticEvent<T>],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.put_pending_events(events)) })
    }

    fn drop_pending_events<'a>(
        &'a self,
        digests: &'a [Digest<StaticEvent<T>>],
    ) -> F::Future<'a, Result<(), Self::Error>> {
        F::from_future(async move { write!(self, s => s.drop_pending_events(digests)) })
    }
}
