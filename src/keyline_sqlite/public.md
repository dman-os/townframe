# Public API of `keyline_sqlite`

Written by `cargo x guardrails api --package keyline_sqlite --bless`.

External crates in signatures: `keyhive_codec`, `keyhive_crypto`, `keyline`.

## keyline_sqlite

```rust
pub use sqlite::queries::MIGRATIONS;
pub use sqlite::queries::MIGRATION_TABLE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delegated {
    pub id: Digest<Delegation>,
    pub issuer: Identifier,
    pub subject: Identifier,
    pub audience: Identifier,
    pub power: Power,
    pub conveys: Option<Power>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub seq: u64,
    pub id: CertificateId,
    pub touched: Touched,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    Sql(SqlError),
    Stored { id: CertificateId, source: StoredFault },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extension {
    pub rounds: usize,
    pub facts: u64,
    pub refresh: Refresh,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub head: u64,
}
impl Page {
    pub fn through(&self, limit: usize) -> u64;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Refresh {
    pub subjects: usize,
    pub rounds: usize,
    pub contexts: usize,
    pub facts: u64,
}

pub struct SqliteKeyline<W, D: SqliteDb> { /* private fields */ }
impl<W: Encode + Decode, D: SqliteDb> SqliteKeyline<W, D> {
    pub async fn certificates_after(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<Page, Error>;
    pub async fn certificates_after_in(
        tx: &impl QueryExecutor,
        after: u64,
        limit: usize,
    ) -> Result<Page, Error>;
    pub async fn head_in(tx: &impl QueryExecutor) -> Result<u64, Error>;
    pub async fn last_revocation_in(tx: &impl QueryExecutor) -> Result<u64, Error>;
    pub fn new(db: D) -> Self;
    pub fn routed(&self, tx: SharedTx<D::Write>) -> Self;
    pub fn committed_routed(&self);
    pub fn rolled_back_routed(&self);
    pub async fn insert_in(
        &self,
        tx: &impl Executor,
        batch: Vec<VerifiedCertificate<W>>,
    ) -> Result<Staged<W>, Error>;
    pub fn committed(&self, staged: Staged<W>);
    pub async fn members_in(
        &self,
        tx: &impl Executor,
        subject: Identifier,
    ) -> Result<BTreeMap<Identifier, Power>, Error>;
    pub async fn effective_power_in(
        &self,
        tx: &impl Executor,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<Option<Power>, Error>;
    pub async fn positive_power_in(
        &self,
        tx: &impl QueryExecutor,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<Option<Power>, Error>;
    pub async fn verified_closure_in(
        &self,
        tx: &impl QueryExecutor,
        subject: Identifier,
    ) -> Result<Vec<VerifiedCertificate<W>>, Error>;
    pub async fn effective_powers(
        &self,
        asks: &[(Identifier, Identifier)],
    ) -> Result<Vec<Option<Power>>, Error>;
    pub async fn members_of(
        &self,
        subjects: &[Identifier],
    ) -> Result<Vec<BTreeMap<Identifier, Power>>, Error>;
    pub async fn is_subject(&self, subject: Identifier) -> Result<bool, Error>;
    pub async fn delegations_about(
        &self,
        subjects: &[Identifier],
    ) -> Result<Vec<Vec<Delegated>>, Error>;
    pub async fn delegations_into(
        &self,
        audience: Identifier,
    ) -> Result<Vec<Delegated>, Error>;
    pub async fn revocation_signers(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<BTreeMap<Digest<Delegation>, BTreeSet<Identifier>>, Error>;
    pub async fn positive_members_of(
        &self,
        subject: Identifier,
    ) -> Result<BTreeSet<Identifier>, Error>;
}
impl<F: FutureForm, W: Encode + Decode, D: SqliteDb> Keyline<F> for SqliteKeyline<W, D>;
impl<W, D: SqliteDb> Clone for SqliteKeyline<W, D>;

pub struct Staged<W> { /* private fields */ }
impl<W> Staged<W> {
    pub fn extension(&self) -> Extension;
    pub fn version(&self) -> Version;
    pub fn changed(&self) -> bool;
}

#[derive(Debug, thiserror::Error)]
pub enum StoredFault {
    Frame(keyhive_codec::error::DecodeError),
    Verify(VerifyError),
    Identity { found: CertificateId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Touched {
    Delegation { subject: Identifier, audience: Identifier },
    Revocation { revoked: CertificateId, subject: Option<Identifier> },
}

pub async fn effective_power(
    q: &impl QueryExecutor,
    subject: Identifier,
    audience: Identifier,
) -> Result<Option<Power>, Error>;
pub async fn positive_reach_in(
    tx: &impl QueryExecutor,
    audience: Identifier,
) -> Result<std::collections::BTreeSet<Identifier>, Error>;
pub async fn standing_of<D: SqliteDb>(
    db: &D,
    subject: Identifier,
    audiences: &[Identifier],
) -> Result<Vec<(Option<Power>, usize)>, Error>;
```

## keyline_sqlite::workloads

`#[cfg(all(any(test, feature = "bench-support"), not(target_family = "wasm")))]`

```rust
pub struct Fixture {
    pub doc: Identifier,
    pub admin: Identifier,
    pub certs: Vec<VerifiedCertificate<()>>,
}

pub type Store = SqliteKeyline<(), Database>;

pub fn cold_members(state: (Database, Identifier)) -> usize;
pub fn empty_store() -> Store;
pub fn insert(state: (Store, Vec<VerifiedCertificate<()>>)) -> u64;
pub fn inserted(members: usize) -> (Store, Fixture);
pub fn members_after_insert(state: (Store, Fixture)) -> usize;
pub fn point_read(state: (Store, Fixture)) -> usize;
pub fn star(members: usize, signed: bool) -> Fixture;
pub fn stored(members: usize) -> (Database, Identifier);
pub fn to_insert(members: usize) -> (Store, Vec<VerifiedCertificate<()>>);
```
