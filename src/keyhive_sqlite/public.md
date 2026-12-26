# Public API of `keyhive_sqlite`

Written by `cargo x guardrails api --package keyhive_sqlite --bless`.

External crates in signatures: `beekem`, `keyhive_codec`, `keyhive_content`, `keyhive_core`, `keyhive_crypto`.

## keyhive_sqlite

```rust
pub use sqlite::queries::MIGRATIONS;
pub use sqlite::queries::MIGRATION_TABLE;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    Sql(SqlError),
    Stored { table: &'static str, key: Vec<u8>, source: StoredFault },
    Secret { table: &'static str, source: SecretFault },
}

#[derive(Clone)]
pub struct Kek {
    pub version: u64,
    /* private fields */
}
impl Kek {
    pub fn new(version: u64, key: [u8; 32]) -> Self;
}
impl KekSource for Kek;
impl fmt::Debug for Kek;

pub trait KekSource: Send + Sync + 'static {
    fn current(&self) -> Kek;
    fn get(&self, version: u64) -> Option<Kek>;
}

#[derive(Debug, thiserror::Error)]
pub enum SecretFault {
    NoKek(u64),
    NoDek { id: String, version: i64 },
    Algorithm(String),
    Open,
    Shape,
}

pub struct Session<'a, T, E> { /* private fields */ }
impl<T, E: Executor> Session<'_, T, E> {
    pub async fn rewrap_deks(&self) -> Result<usize, Error>;
}
impl<T: ContentRef, E: Executor> Session<'_, T, E> {
    pub async fn register_individual(&self) -> Result<(), Error>;
    pub async fn put_key_pairs(
        &self,
        pairs: &[(ShareKey, ShareSecretKey)],
    ) -> Result<(), Error>;
    pub async fn append_prekey_ops(
        &self,
        who: IndividualId,
        ops: &[Arc<KeyOp>],
    ) -> Result<(), Error>;
    pub async fn append_cgka_ops(
        &self,
        doc: DocumentId,
        ops: &[Arc<Verified<CgkaOperation>>],
    ) -> Result<(), Error>;
    pub async fn put_content_heads(
        &self,
        doc: DocumentId,
        heads: &[T],
    ) -> Result<(), Error>;
    pub async fn cache_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
        key: &SymmetricKey,
    ) -> Result<(), Error>;
    pub async fn cache_learned_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
        key: &SymmetricKey,
    ) -> Result<(), Error>;
    pub async fn put_pending_events(
        &self,
        events: &[StaticEvent<T>],
    ) -> Result<(), Error>;
    pub async fn drop_pending_events(
        &self,
        digests: &[Digest<StaticEvent<T>>],
    ) -> Result<(), Error>;
}
impl<T: ContentRef, E: QueryExecutor> Session<'_, T, E> {
    pub async fn load_key_pairs(
        &self,
    ) -> Result<BTreeMap<ShareKey, ShareSecretKey>, Error>;
    pub async fn load_prekey_ops(
        &self,
        who: IndividualId,
    ) -> Result<Vec<Arc<KeyOp>>, Error>;
    pub async fn load_prekey_ops_of(
        &self,
        who: &[IndividualId],
    ) -> Result<BTreeMap<IndividualId, Vec<Arc<KeyOp>>>, Error>;
    pub async fn load_prekey_ops_by_digest(
        &self,
        who: IndividualId,
        digests: &[Digest<KeyOp>],
    ) -> Result<Vec<Arc<KeyOp>>, Error>;
    pub async fn list_prekey_op_digests(
        &self,
        who: IndividualId,
    ) -> Result<Vec<Digest<KeyOp>>, Error>;
    pub async fn total_op_count(&self) -> Result<u64, Error>;
    pub async fn doc_epoch(&self, doc: DocumentId) -> Result<u64, Error>;
    pub async fn list_individuals(&self) -> Result<Vec<IndividualId>, Error>;
    pub async fn holds_prekeys(
        &self,
        who: &BTreeSet<IndividualId>,
    ) -> Result<BTreeSet<IndividualId>, Error>;
    pub async fn registered_individuals(&self) -> Result<Vec<IndividualId>, Error>;
    pub async fn load_cgka_ops(
        &self,
        doc: DocumentId,
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error>;
    pub async fn load_cgka_ops_of(
        &self,
        docs: &[DocumentId],
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error>;
    pub async fn load_cgka_ops_by_digest(
        &self,
        doc: DocumentId,
        digests: &[Digest<CgkaOperation>],
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error>;
    pub async fn list_cgka_op_index(
        &self,
        doc: DocumentId,
    ) -> Result<Vec<CgkaOpIndexRow>, Error>;
    pub async fn list_documents(&self) -> Result<Vec<DocumentId>, Error>;
    pub async fn load_content_heads(
        &self,
        doc: DocumentId,
    ) -> Result<Option<Vec<T>>, Error>;
    pub async fn get_cached_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
    ) -> Result<Option<SymmetricKey>, Error>;
    pub async fn get_learned_content_key(
        &self,
        doc: DocumentId,
        content_ref: &T,
    ) -> Result<Option<SymmetricKey>, Error>;
    pub async fn load_pending_events(&self) -> Result<Vec<StaticEvent<T>>, Error>;
}

pub struct SqliteKeyhiveStore<T, D: SqliteDb> { /* private fields */ }
impl<T: ContentRef, D: SqliteDb> SqliteKeyhiveStore<T, D> {
    pub fn new(db: D, individual: IndividualId, keks: impl KekSource) -> Self;
    pub fn for_individual(
        &self,
        individual: IndividualId,
        keks: impl KekSource,
    ) -> Self;
    pub async fn registered_individuals(db: &D) -> Result<Vec<IndividualId>, Error>;
    pub async fn forget_individual(
        db: &D,
        individual: IndividualId,
    ) -> Result<(), Error>;
    pub async fn has_cgka_ops(db: &D, doc: DocumentId) -> Result<bool, Error>;
    pub async fn cgka_ops_in(
        tx: &impl sqlite_rs::QueryExecutor,
        doc: DocumentId,
    ) -> Result<Vec<Arc<Verified<CgkaOperation>>>, Error>;
    pub async fn doc_epochs(db: &D, docs: &[DocumentId]) -> Result<Vec<u64>, Error>;
    pub async fn doc_epoch_in(
        tx: &impl sqlite_rs::QueryExecutor,
        doc: DocumentId,
    ) -> Result<u64, Error>;
    pub async fn put_content_heads_in(
        tx: &impl sqlite_rs::Executor,
        doc: DocumentId,
        heads: &[T],
    ) -> Result<(), Error>;
    pub fn individual(&self) -> IndividualId;
    pub fn routed(&self, tx: SharedTx<D::Write>) -> Self;
    pub fn session<'a, E>(&'a self, tx: &'a E) -> Session<'a, T, E>;
}
impl<F: FutureForm, T: ContentRef, D: SqliteDb> KeyhiveStore<F, T>
for SqliteKeyhiveStore<T, D>;
impl<T, D: SqliteDb> Clone for SqliteKeyhiveStore<T, D>;

#[derive(Debug, thiserror::Error)]
pub enum StoredFault {
    Frame(DecodeError),
    Verify(VerifyError),
    Identity,
}
```
