# Public API of `big_automata_sqlite`

Written by `cargo x guardrails api --package big_automata_sqlite --bless`.

External crates in signatures: none.

## big_automata_sqlite

```rust
pub use sqlite::queries::MIGRATIONS;
pub use sqlite::queries::MIGRATION_TABLE;

pub struct NamespacedStore<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> NamespacedStore<D> {
    pub fn namespace(&self) -> &Namespace;
    pub fn namespace_id(&self) -> i64;
    pub fn policy<T: 'static>(&self) -> Option<&T>;
    pub fn store(&self) -> &SqlitePartStore<D>;
    pub async fn begin(&self) -> Res<SqlitePartTx<D>>;
    pub async fn adopt(&self, tx: D::Write) -> Res<SqlitePartTx<D>>;
    pub fn peer_cursors(&self) -> SqlitePeerCursors<D>;
    pub async fn obj_states_in(
        &self,
        tx: &SqlitePartTx<D>,
        objs: &[ObjKey],
    ) -> Res<Vec<Option<ObjState>>>;
    pub async fn member_count_in(
        &self,
        tx: &SqlitePartTx<D>,
        part: &PartKey,
    ) -> Res<u64>;
}
impl<D: SqliteDb> Clone for NamespacedStore<D>;
impl<D: SqliteDb> PartStoreRead for NamespacedStore<D>;
impl<D: SqliteDb> PartStoreServe for NamespacedStore<D>;
impl<D: SqliteDb> PartStoreWrite for NamespacedStore<D>;
impl<D: SqliteDb> RevSource for NamespacedStore<D>;

#[derive(Debug, Clone)]
pub struct SqliteAccessRows { /* private fields */ }
impl SqliteAccessRows {
    pub fn new(namespace: Namespace) -> Self;
    pub async fn grant<D: SqliteDb>(
        &self,
        tx: &mut SqlitePartTx<D>,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()>;
    pub async fn revoke<D: SqliteDb>(
        &self,
        tx: &mut SqlitePartTx<D>,
        revokes: &[(PartKey, PeerKey)],
    ) -> Res<()>;
}
impl<X: QueryExecutor> AccessPolicy<X> for SqliteAccessRows;

pub struct SqliteOkv<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> SqliteOkv<D> {
    pub async fn open(store: &SqlitePartStore<D>, name: &str) -> Res<Self>;
}
impl<D: SqliteDb> Clone for SqliteOkv<D>;
impl<D: SqliteDb> OkvStore for SqliteOkv<D>;
impl<D: SqliteDb> RevSource for SqliteOkv<D>;

pub struct SqlitePartStore<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> SqlitePartStore<D> {
    pub async fn open(
        db: D,
        clock: Clock,
        rng: Rng,
        namespaces: impl IntoIterator<Item = (Namespace, Holding<Policy<D>>)>,
    ) -> Res<Self>;
    pub async fn add_namespace(
        &self,
        namespace: Namespace,
        holding: Holding<Policy<D>>,
    ) -> Res<NamespacedStore<D>>;
    pub fn ns(&self, namespace: &Namespace) -> NamespacedStore<D>;
    pub fn with_policy_for(
        &self,
        namespace: &Namespace,
        policy: impl AccessPolicy<D::Read> + 'static,
    ) -> Self;
    pub async fn begin(&self) -> Res<SqlitePartTx<D>>;
    pub async fn adopt(&self, tx: D::Write) -> Res<SqlitePartTx<D>>;
}
impl<D: SqliteDb> Clone for SqlitePartStore<D>;
impl<D: SqliteDb> PartStoreHost for SqlitePartStore<D>;

pub struct SqlitePartTx<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> SqlitePartTx<D> {
    pub async fn commit(self) -> Res<Option<Rev>>;
    pub fn policy_changed(&mut self, namespace: &Namespace, change: PolicyChange);
    pub fn executor(&self) -> &D::Write;
    pub async fn rollback(self) -> Res<()>;
}

#[derive(Clone)]
pub struct SqlitePeerCursors<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> PeerCursors for SqlitePeerCursors<D>;
```

## big_automata_sqlite::keys

```rust
pub trait BlobKey: Sized {
    fn blob(&self) -> Vec<u8>;
    fn from_blob(blob: &[u8]) -> Self;
}
```
