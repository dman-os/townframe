use sqlite_rs::Executor;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use sqlite_rs::WitDb;

use super::*;

// The guest's side of the interface, as wit-bindgen generates it for a component: three
// resources with async methods. Here each is wired straight to the host's tokens, so a
// call goes through the same conversions and the same transaction handling as a call from
// a component, minus only the component boundary. `WitDb` over these is what a wasip3
// guest holds.
struct Connection(SqliteConnectionToken);
struct Transaction(SqliteTransactionToken);
struct ReadTransaction(SqliteReadTransactionToken);

type Rows = Result<sql_types::ResultSet, sql_types::QueryError>;
type Executed = Result<sql_types::ExecuteResult, sql_types::QueryError>;
type Unit = Result<(), sql_types::QueryError>;

impl Connection {
    async fn query(&self, query: String, params: Vec<sql_types::SqlValue>) -> Rows {
        let params = host_params(params);
        let result = self.0.db.query(&query, &params).await;
        result.map(to_wit_set).map_err(to_wit_error)
    }

    async fn execute(&self, query: String, params: Vec<sql_types::SqlValue>) -> Executed {
        let params = host_params(params);
        let result = self.0.db.execute(&query, &params).await;
        result.map(to_wit_exec).map_err(to_wit_error)
    }

    async fn execute_batch(&self, query: String) -> Executed {
        let result = self.0.db.execute_batch(&query).await;
        result.map(to_wit_exec).map_err(to_wit_error)
    }

    async fn begin_transaction(&self) -> Result<Transaction, sql_types::QueryError> {
        self.0.begin_transaction().await.map(Transaction)
    }

    async fn begin_read_transaction(&self) -> Result<ReadTransaction, sql_types::QueryError> {
        self.0.begin_read_transaction().await.map(ReadTransaction)
    }
}

impl Transaction {
    async fn query(&self, query: String, params: Vec<sql_types::SqlValue>) -> Rows {
        self.0.0.query(&query, params).await
    }

    async fn execute(&self, query: String, params: Vec<sql_types::SqlValue>) -> Executed {
        self.0.0.execute(&query, params).await
    }

    async fn execute_batch(&self, query: String) -> Executed {
        self.0.0.execute_batch(&query).await
    }

    async fn commit(&self) -> Unit {
        let tx = self.0.0.take().expect("finished once");
        tx.commit().await.map_err(to_wit_error)
    }

    async fn rollback(&self) -> Unit {
        let tx = self.0.0.take().expect("finished once");
        tx.rollback().await.map_err(to_wit_error)
    }
}

impl ReadTransaction {
    async fn query(&self, query: String, params: Vec<sql_types::SqlValue>) -> Rows {
        self.0.0.query(&query, params).await
    }

    async fn end(&self) -> Unit {
        let snapshot = self.0.0.take().expect("ended once");
        snapshot.rollback().await.map_err(to_wit_error)
    }
}

sqlite_rs::impl_wit_sqlite_backend!(Connection, Transaction, ReadTransaction, sql_types,);

/// A database the guest side reaches through `WitDb`, and the same database natively.
fn guest_db() -> (sqlite_rs::test_support::TestDb, WitDb<Connection>) {
    let native = sqlite_rs::test_support::db(&[]).expect("test db");
    let token = SqliteConnectionToken {
        sqlite_file_path: String::new(),
        db: (*native).clone(),
    };
    (native, WitDb::new(Connection(token)))
}

#[tokio::test]
async fn a_guest_gets_a_sqlite_db_over_the_interface() -> Result<(), SqlError> {
    let (native, db) = guest_db();
    assert!(!db.supports_concurrent_readers());
    native
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload BLOB)",
        )
        .await?;

    // `write` commits on `Ok`, and everything the body wrote is there afterwards.
    let id = db
        .write(|tx| {
            Box::pin(async move {
                let inserted = tx
                    .execute(
                        "INSERT INTO items (name, payload) VALUES (?1, ?2) RETURNING id",
                        (String::from("kept"), vec![1_u8, 2, 3]),
                    )
                    .await?;
                inserted.result_set.one::<i64>()
            })
        })
        .await?;
    assert_eq!(id, 1);

    // It rolls back on `Err`, and that error is what comes out.
    let failed: Result<(), SqlError> = db
        .write(|tx| {
            Box::pin(async move {
                tx.execute("INSERT INTO items (name) VALUES ('discarded')", ())
                    .await?;
                Err(SqlError::InvalidQuery("the body failed".into()))
            })
        })
        .await;
    assert!(
        matches!(failed, Err(SqlError::InvalidQuery(ref message)) if message == "the body failed")
    );

    // A snapshot is pinned when it begins: what commits after is not in it, and it
    // cannot write.
    let snapshot = db.begin_read().await?;
    native
        .execute("INSERT INTO items (name) VALUES ('later')", ())
        .await?;
    let seen = snapshot
        .query("SELECT name FROM items ORDER BY id", ())
        .await?
        .all::<String>()?;
    assert_eq!(seen, vec!["kept"]);
    assert!(
        snapshot
            .query("INSERT INTO items (name) VALUES ('nope') RETURNING id", ())
            .await
            .is_err()
    );
    <WitDb<Connection> as SqliteDb>::end_read(snapshot).await?;

    // Blobs make the round trip intact, and a rolled back transaction leaves nothing.
    let payload = db
        .read(|snapshot| {
            Box::pin(async move {
                snapshot
                    .query("SELECT payload FROM items WHERE id = 1", ())
                    .await?
                    .one::<Vec<u8>>()
            })
        })
        .await?;
    assert_eq!(payload, vec![1, 2, 3]);
    let tx = db.begin_write().await?;
    tx.execute("DELETE FROM items", ()).await?;
    <WitDb<Connection> as SqliteDb>::rollback(tx).await?;
    assert_eq!(
        native
            .query("SELECT COUNT(*) FROM items", ())
            .await?
            .one::<i64>()?,
        2
    );
    Ok(())
}

#[test]
fn busy_crosses_the_interface_as_busy() {
    let wire = to_wit_error(SqlError::Busy("database is locked".into()));
    assert!(matches!(wire, sql_types::QueryError::Busy(_)));
}

#[tokio::test]
async fn a_finished_transaction_reports_it_and_cannot_be_finished_twice() {
    let (native, _db) = guest_db();
    let token = SqliteConnectionToken {
        sqlite_file_path: String::new(),
        db: (*native).clone(),
    };
    let tx = token.begin_transaction().await.expect("begins");
    let handle = tx.handle();
    handle
        .take()
        .expect("finishes once")
        .rollback()
        .await
        .expect("rolls back");
    let error = handle
        .query("SELECT 1", Vec::new())
        .await
        .expect_err("a finished transaction answers with an error");
    assert!(
        matches!(error, sql_types::QueryError::Unexpected(ref message) if message.contains("already finalized")),
        "{error:?}"
    );
    assert!(handle.take().is_err(), "finishing twice traps the guest");
}
