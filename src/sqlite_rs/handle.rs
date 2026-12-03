//! The handle that opens read snapshots and the writer transaction.

use std::future::Future;
use std::pin::Pin;

use crate::Executor;
use crate::Migration;
use crate::MigrationState;
use crate::QueryExecutor;
use crate::SqlError;
use crate::SqlResult;
use crate::portable::MIGRATION_TABLE_EXISTS_SQL;
use crate::portable::checksum;
use crate::portable::history_table;
use crate::portable::judge_history;
use crate::portable::validate_migrations;
use crate::query::valid_identifier;

/// The future a scoped transaction body returns. It may borrow the transaction it was given,
/// which is why it is boxed: a closure cannot otherwise name a result that borrows its argument.
pub type ScopedFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A database handle: it opens a write transaction and read snapshots, and finishes them.
///
/// Stores (`big_automata_sqlite`, `keyline_sqlite`) are generic over this trait, not over
/// [`Database`](crate::Database), so a platform whose SQLite is a component connection can
/// implement it. The `Write` type is the whole contract between stores that share a database:
/// each store runs its queries through the one `Executor` the caller holds, so rows written by
/// different stores commit or roll back together.
///
/// - `begin_write` takes the database's one writer, exclusively, until the transaction is
///   committed, rolled back or dropped (a drop rolls back).
/// - `begin_read` is a snapshot: every query through it sees the database as of the moment it
///   began, whatever commits meanwhile.
/// - Queries through one transaction run in submission order.
/// - `supports_concurrent_readers` says whether a snapshot may be open while the writer is
///   held. Where it is false a snapshot and the writer share one connection, and a task that
///   holds a snapshot and then waits for the writer waits for itself.
///
/// # Holding the writer
///
/// A write transaction holds the one writer of the database for as long as it is open, so
/// every other writer waits. Open it, decide in memory, write, commit: do not await a network
/// reply, a timer or a channel in between. [`write`](Self::write) makes the open-and-finish
/// part structural. The transaction exists only inside the closure and is committed when the
/// closure returns `Ok` and rolled back when it returns `Err` or panics, so it cannot be kept
/// across later awaits or forgotten. It cannot stop the closure from awaiting something
/// foreign: statements are async, so the type system cannot tell them from other futures.
pub trait SqliteDb: Clone + Send + Sync + 'static {
    type Write: Executor + Send + 'static;
    type Read: QueryExecutor + Send + 'static;

    fn begin_write(&self) -> impl Future<Output = SqlResult<Self::Write>> + Send;
    fn begin_read(&self) -> impl Future<Output = SqlResult<Self::Read>> + Send;
    fn commit(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send;
    fn rollback(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send;
    fn end_read(tx: Self::Read) -> impl Future<Output = SqlResult<()>> + Send;

    /// Whether a read snapshot can be open while a write transaction is. True for the native
    /// WAL database, whose writer and readers are separate connections; false for a backend
    /// with one connection, which is what a component guest must assume of its host.
    fn supports_concurrent_readers(&self) -> bool;

    /// Bring the database to `migrations`, recorded in the table `table`: each pending one runs
    /// with its history row in one transaction, and a history that disagrees with the list
    /// (a gap, a changed checksum, an unknown version) is an error. The rules are the same on
    /// every backend (`validate_migrations`, `judge_history`); this default runs them over the
    /// handle's own transactions, and the native database overrides it to run on the writer
    /// connection with its statement authorizer lifted.
    fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> impl Future<Output = SqlResult<()>> + Send {
        async move {
            assert!(valid_identifier(table), "invalid migration table name");
            validate_migrations(migrations)?;
            for migration in migrations {
                let tx = self.begin_write().await?;
                let status = history(&tx, table, migrations).await?;
                let index = usize::try_from(migration.version - 1).expect("validated version");
                if status[index].1 == MigrationState::Applied {
                    Self::rollback(tx).await?;
                    continue;
                }
                tx.execute_batch(history_table::create(table).as_parts().0)
                    .await?;
                tx.execute_batch(migration.sql).await?;
                tx.execute(
                    history_table::insert(table).as_parts().0,
                    (migration.version, migration.name, checksum(migration.sql)),
                )
                .await?;
                Self::commit(tx).await?;
            }
            Ok(())
        }
    }

    /// Where each of `migrations` stands in the history table `table`, without applying any.
    fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> impl Future<Output = SqlResult<Vec<(Migration<'sql>, MigrationState)>>> + Send {
        async move {
            assert!(valid_identifier(table), "invalid migration table name");
            validate_migrations(migrations)?;
            let tx = self.begin_read().await?;
            let status = history(&tx, table, migrations).await;
            Self::end_read(tx).await?;
            status
        }
    }

    /// Run `body` in a write transaction: commit when it returns `Ok`, roll back when it
    /// returns `Err` (which is then the result) or panics.
    ///
    /// ```ignore
    /// let id = db
    ///     .write(|tx| Box::pin(async move {
    ///         let id = insert_row(tx, "a").await?;
    ///         link_row(tx, id).await?;
    ///         Ok::<_, SqlError>(id)
    ///     }))
    ///     .await?;
    /// ```
    fn write<T, E, F>(&self, body: F) -> impl Future<Output = Result<T, E>> + Send
    where
        T: Send,
        E: From<SqlError> + Send,
        F: for<'t> FnOnce(&'t mut Self::Write) -> ScopedFuture<'t, Result<T, E>> + Send,
    {
        async move {
            let mut tx = self.begin_write().await?;
            match body(&mut tx).await {
                Ok(value) => {
                    Self::commit(tx).await?;
                    Ok(value)
                }
                Err(error) => {
                    // The body's error is the cause worth reporting. Dropping the transaction
                    // rolls it back, and a rollback that fails there crashes, as it does for
                    // every dropped transaction.
                    drop(tx);
                    Err(error)
                }
            }
        }
    }

    /// Run `body` against a read snapshot and release the snapshot when it finishes.
    fn read<T, E, F>(&self, body: F) -> impl Future<Output = Result<T, E>> + Send
    where
        T: Send,
        E: From<SqlError> + Send,
        F: for<'t> FnOnce(&'t Self::Read) -> ScopedFuture<'t, Result<T, E>> + Send,
    {
        async move {
            let snapshot = self.begin_read().await?;
            let result = body(&snapshot).await;
            match result {
                Ok(value) => {
                    Self::end_read(snapshot).await?;
                    Ok(value)
                }
                Err(error) => {
                    drop(snapshot);
                    Err(error)
                }
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl SqliteDb for crate::Database {
    type Write = crate::Tx;
    type Read = crate::ReadTx;

    fn begin_write(&self) -> impl Future<Output = SqlResult<Self::Write>> + Send {
        crate::Database::begin_write(self)
    }

    fn begin_read(&self) -> impl Future<Output = SqlResult<Self::Read>> + Send {
        crate::Database::begin_read(self)
    }

    fn commit(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send {
        tx.commit()
    }

    fn rollback(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send {
        tx.rollback()
    }

    fn end_read(tx: Self::Read) -> impl Future<Output = SqlResult<()>> + Send {
        tx.rollback()
    }

    fn supports_concurrent_readers(&self) -> bool {
        crate::Database::supports_concurrent_readers(self)
    }

    fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> impl Future<Output = SqlResult<()>> + Send {
        crate::Database::apply_migrations(self, table, migrations)
    }

    fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> impl Future<Output = SqlResult<Vec<(Migration<'sql>, MigrationState)>>> + Send {
        crate::Database::migration_status(self, table, migrations)
    }
}

/// Read the history table `table` (if there is one) and judge it against `migrations`.
async fn history<'sql, Q: QueryExecutor>(
    queries: &Q,
    table: &str,
    migrations: &[Migration<'sql>],
) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>> {
    let exists: bool = queries
        .query(MIGRATION_TABLE_EXISTS_SQL, (table,))
        .await?
        .rows
        .first()
        .expect("EXISTS returns a row")
        .get_at(0)?;
    let mut applied = Vec::new();
    if exists {
        let rows = history_table::select(table).query(queries).await?.rows;
        for row in rows {
            applied.push((row.get_at::<i64>(0)?, row.get_at::<String>(1)?));
        }
    }
    judge_history(&applied, migrations)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::Database;
    use crate::FaultyDb;

    fn two<'a>(first: &'a str, second: &'a str) -> [Migration<'a>; 2] {
        [
            Migration {
                version: 1,
                name: "first",
                sql: first,
            },
            Migration {
                version: 2,
                name: "second",
                sql: second,
            },
        ]
    }

    fn states(status: Vec<(Migration<'_>, MigrationState)>) -> Vec<MigrationState> {
        status.into_iter().map(|(_, state)| state).collect()
    }

    /// The contract every backend keeps, over any handle: pending, applied, idempotent, a failed
    /// migration leaves the earlier ones and none of its own, and a changed text is refused. The
    /// texts are built at run time, so they do not live for `'static`: the trait takes
    /// `Migration<'_>` on every backend.
    async fn the_migration_contract<D: SqliteDb>(db: &D) {
        let first = String::from("CREATE TABLE first (id INTEGER);");
        let second = String::from("CREATE TABLE second (id INTEGER);");
        let broken = format!("{second} INSERT INTO missing VALUES (1);");
        let good = two(&first, &second);
        assert_eq!(
            states(db.migration_status("history", &good).await.unwrap()),
            [MigrationState::Pending, MigrationState::Pending],
            "a new database has applied nothing"
        );

        let bad = two(&first, &broken);
        db.apply_migrations("history", &bad).await.unwrap_err();
        assert_eq!(
            states(db.migration_status("history", &bad).await.unwrap()),
            [MigrationState::Applied, MigrationState::Pending],
            "the first migration stays and the failed one leaves nothing"
        );

        let other_first = String::from("CREATE TABLE first (other INTEGER);");
        db.migration_status("history", &two(&other_first, &second))
            .await
            .unwrap_err();

        db.apply_migrations("history", &good).await.unwrap();
        db.apply_migrations("history", &good).await.unwrap();
        let status = db.migration_status("history", &good).await.unwrap();
        assert_eq!(
            status
                .iter()
                .map(|(migration, _)| *migration)
                .collect::<Vec<_>>(),
            good
        );
        assert_eq!(
            states(status),
            [MigrationState::Applied, MigrationState::Applied]
        );
    }

    /// The native override, on the writer connection with its authorizer lifted.
    #[tokio::test]
    async fn native_database_keeps_the_migration_contract_through_the_trait() {
        let runtime = crate::SqliteRuntime::new(crate::RuntimeConfig::default());
        let db: Database = runtime.ephemeral(&[]).unwrap();
        the_migration_contract(&db).await;
    }

    /// The provided default, over the handle's own transactions: what `WebDb` and `WitDb` run.
    #[tokio::test]
    async fn the_provided_migrations_keep_the_same_contract() {
        let runtime = crate::SqliteRuntime::new(crate::RuntimeConfig::default());
        let db = FaultyDb::new(runtime.ephemeral(&[]).unwrap());
        the_migration_contract(&db).await;
    }
}
