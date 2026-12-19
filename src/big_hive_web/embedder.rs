//! The browser's [`Embedder`] for [`BigHive`]: what a node brings to the hive that the hive does
//! not own (database, key-encryption keys, clock), over `sqlite_rs`'s OPFS databases.
//!
//! # Two databases
//!
//! The hive's replicated state lives in the OPFS database [`HIVE_DATABASE`], which this brings to
//! the schema of [`BigHive::migrations`] (the embedder's job, see [`Embedder::Db`]). The node's
//! secret material, which the hive keeps out of its own database, is in a second one,
//! [`SECRETS_DATABASE`]: the Ed25519 seed the node's identity is derived from, and the
//! key-encryption key of the keyhive store's secret columns. Both are generated on first start and
//! loaded on every start after, so a reloaded page is the same node.
//!
//! The secrets database is a **placeholder** until a non-extractable WebCrypto key or signer exists:
//! OPFS is private to the origin but not encrypted, so anything that can read the origin's files
//! reads the identity seed and the key-encryption key. Moving them (a WebCrypto-held key wrapping
//! the secrets, or a signer that never exposes the seed) changes only this module.

use big_automata::kit::Clock;
use big_hive::BigHive;
use big_hive::Embedder;
use keyhive_sqlite::Kek;
use sqlite_rs::Executor;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use sqlite_rs::WebDb;

/// The databases the node keeps in the pool: its hive, and its secrets.
pub(crate) const HIVE_DATABASE: &str = "hive";
pub(crate) const SECRETS_DATABASE: &str = "secrets";

/// The id of the one key-encryption key; a rotation would add another version beside it.
const KEK_VERSION: u64 = 1;

pub(crate) struct BrowserEmbedder {
    db: WebDb,
    kek: Kek,
}

impl BrowserEmbedder {
    /// Open the node's databases in the installed OPFS pool, migrate the hive's to the current
    /// schemas, and load the node's secrets (generating them if this is the first start). Returns
    /// the embedder and the identity seed for [`big_hive::Config`].
    pub(crate) async fn open() -> (Self, [u8; 32]) {
        let db = WebDb::open_opfs(HIVE_DATABASE).expect("the hive database opens");
        for (table, migrations) in BigHive::<WebDb>::migrations() {
            db.apply_migrations(table, migrations)
                .await
                .expect("the hive's schema applies");
        }
        let (seed, kek) =
            secrets(&WebDb::open_opfs(SECRETS_DATABASE).expect("the secrets open")).await;
        (
            Self {
                db,
                kek: Kek::new(KEK_VERSION, kek),
            },
            seed,
        )
    }
}

/// The identity seed and the key-encryption key, made on the first call over this database and
/// read back by every later one.
async fn secrets(db: &WebDb) -> ([u8; 32], [u8; 32]) {
    db.write(|tx| {
        Box::pin(async move {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS secret (name TEXT PRIMARY KEY, bytes BLOB NOT NULL)",
            )?;
            for name in ["identity_seed", "kek"] {
                let mut fresh = [0u8; 32];
                getrandom::fill(&mut fresh).expect("the browser has entropy");
                tx.execute(
                    "INSERT OR IGNORE INTO secret (name, bytes) VALUES (?1, ?2)",
                    (name, fresh.to_vec()),
                )
                .await?;
            }
            Ok::<_, SqlError>(())
        })
    })
    .await
    .expect("the secrets are made");
    let reader = db.begin_read().await.expect("a snapshot opens");
    let read = async |name: &str| -> [u8; 32] {
        reader
            .query(
                "SELECT bytes FROM secret WHERE name = ?1",
                (name.to_owned(),),
            )
            .await
            .expect("the secret reads")
            .rows
            .first()
            .expect("the secret was made above")
            .get::<Vec<u8>>("bytes")
            .expect("a blob")
            .try_into()
            .expect("a secret is 32 bytes")
    };
    let seed = read("identity_seed").await;
    let kek = read("kek").await;
    WebDb::end_read(reader).await.expect("the snapshot ends");
    (seed, kek)
}

impl Embedder for BrowserEmbedder {
    type Db = WebDb;
    type Keks = Kek;

    fn db(&self) -> WebDb {
        self.db.clone()
    }

    fn keks(&self) -> Kek {
        self.kek.clone()
    }

    fn clock(&self) -> Clock {
        std::sync::Arc::new(web_time::Instant::now)
    }
}
