//! Portable SQLite implementations of [`wflow_core::store`]'s three independent domain stores:
//!
//! - [`SqliteLogStore`]: append-only ground truth with monotonic epoch fencing and bounded trims.
//! - [`SqliteSnapStore`]: decoupled snapshot blobs and monotonic CAS pointer.
//! - [`SqliteMaterializedStore`]: rebuildable indexed read model (active jobs, deadlines, expired
//!   receipts, live pins, and revisioned observation stream).
//!
//! All three are generic over [`sqlite_rs::SqliteDb`], so native [`sqlite_rs::Database`], browser
//! [`sqlite_rs::WebDb`] (in-memory or OPFS), component-guest `WitDb`, and [`sqlite_rs::FaultyDb`]
//! run the exact same SQL and contracts without shims.
//!
//! Embedders apply [`MIGRATIONS`] under [`MIGRATION_TABLE`] (or call [`migrate`]). When all three
//! stores share one database, [`SqliteWflowStore`] bundles them and exposes
//! [`SqliteWflowStore::commit_transition_atomic`] to commit a log append and materialized apply in
//! a single `BEGIN IMMEDIATE` transaction.

use sqlite_rs as sqlite_rs_alias;

mod sqlite {
    pub mod queries {
        include!("sqlite/gen.rs");
    }
}

mod conv;
mod log;
mod materialized;
mod snap;

#[cfg(all(test, not(target_family = "wasm")))]
mod tests;

use sqlite_rs::SqlResult;
use sqlite_rs::SqliteDb;
use wflow_core::partition::Lsn;
use wflow_core::partition::Transition;
use wflow_core::store::LogError;
use wflow_core::store::MaterializedError;

pub use log::SqliteLogStore;
pub use materialized::SqliteMaterializedStore;
pub use snap::SqliteSnapStore;
pub use sqlite::queries::MIGRATION_TABLE;
pub use sqlite::queries::MIGRATIONS;

/// Apply `wflow_sqlite`'s schema migrations to `db`.
pub async fn migrate<D: SqliteDb>(db: &D) -> SqlResult<()> {
    db.apply_migrations(MIGRATION_TABLE, MIGRATIONS).await
}

/// Errors returned by [`SqliteWflowStore::commit_transition_atomic`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AtomicCommitError {
    Log(LogError),
    Materialized(MaterializedError),
    Encode { message: String },
}

/// Convenience bundle of all three stores over one shared [`SqliteDb`] handle.
///
/// The underlying tables remain strictly independent; embedders can equally construct
/// [`SqliteLogStore`], [`SqliteSnapStore`], and [`SqliteMaterializedStore`] over separate
/// databases or mix them with non-SQLite backends.
#[derive(Debug, Clone)]
pub struct SqliteWflowStore<D> {
    db: D,
}

impl<D: SqliteDb + Clone> SqliteWflowStore<D> {
    /// Wrap an already-migrated database handle.
    pub fn new(db: D) -> Self {
        Self { db }
    }

    /// Apply migrations and wrap `db`.
    pub async fn open(db: D) -> SqlResult<Self> {
        migrate(&db).await?;
        Ok(Self { db })
    }

    pub fn db(&self) -> &D {
        &self.db
    }

    pub fn log(&self) -> SqliteLogStore<D> {
        SqliteLogStore::new(self.db.clone())
    }

    pub fn snap(&self) -> SqliteSnapStore<D> {
        SqliteSnapStore::new(self.db.clone())
    }

    pub fn materialized(&self) -> SqliteMaterializedStore<D> {
        SqliteMaterializedStore::new(self.db.clone())
    }

    /// Append `transition` to the log and apply it to the materialized tables in one
    /// `BEGIN IMMEDIATE` transaction (single fsync, zero boot replay on clean stop).
    pub async fn commit_transition_atomic(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        expected_lsn: Lsn,
        transition: &Transition,
    ) -> Result<(Lsn, u64), AtomicCommitError> {
        let bytes = serde_json::to_vec(transition).map_err(|err| AtomicCommitError::Encode {
            message: err.to_string(),
        })?;
        let tx = self.db.begin_write().await.map_err(|err| {
            AtomicCommitError::Log(LogError::NotCommitted {
                message: err.to_string(),
            })
        })?;
        let lsn = match log::append_in(
            &tx,
            partition_incarnation,
            authority_epoch,
            expected_lsn,
            bytes,
        )
        .await
        {
            Ok(lsn) => lsn,
            Err(err) => {
                drop(D::rollback(tx).await);
                return Err(AtomicCommitError::Log(err));
            }
        };
        let rev = match materialized::apply_in(&tx, partition_incarnation, lsn, transition).await {
            Ok(rev) => rev,
            Err(err) => {
                drop(D::rollback(tx).await);
                return Err(AtomicCommitError::Materialized(err));
            }
        };
        D::commit(tx).await.map_err(|err| {
            AtomicCommitError::Log(LogError::Ambiguous {
                message: err.to_string(),
            })
        })?;
        Ok((lsn, rev))
    }
}
