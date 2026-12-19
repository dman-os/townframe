//! A hive for tests of the drawer layers: its own SQLite and several registered individuals that
//! know each other's cards, so one test can be a founder, managers and plain members.

use std::collections::BTreeMap;
use std::sync::Arc;

use big_hive::BigHive;
use big_hive::Config;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;

use crate::hive::Hive;

static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

/// The seeds of a hive's individuals, which a real embedder keeps in a keyring.
struct Storage {
    db: Database,
    seeds: BTreeMap<IndividualId, [u8; 32]>,
}

impl Embedder for Storage {
    type Db = Database;
    type Keks = Kek;
    type Rng = rand08::rngs::OsRng;

    fn db(&self) -> Database {
        self.db.clone()
    }

    fn clock(&self) -> big_automata::kit::Clock {
        Arc::new(web_time::Instant::now)
    }

    fn wall(&self) -> big_hive::WallClock {
        big_hive::WallClock::system()
    }

    fn rng(&self) -> Self::Rng {
        rand08::rngs::OsRng
    }

    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
        let found = self.seeds.get(&who).map(|seed| Seed::new(*seed));
        futures::future::ready(found.ok_or(KeyUnavailable)).boxed()
    }

    fn keks(&self, _: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        futures::future::ready(Ok(Kek::new(1, [7; 32]))).boxed()
    }
}

/// [`hive_with_db`] for a test that needs no handle on the database.
pub(super) async fn hive(seeds: &[u8]) -> (Arc<Hive>, Vec<IndividualId>) {
    let (hive, _, who) = hive_with_db(seeds).await;
    (hive, who)
}

/// A hive with one individual per entry of `seeds`, each having received every other's card, and
/// the database it runs on (the node's one database, which cabinet's own tables share).
pub(super) async fn hive_with_db(seeds: &[u8]) -> (Arc<Hive>, Database, Vec<IndividualId>) {
    let db = SQLITE.ephemeral(&[]).expect("an ephemeral database");
    for (table, migrations) in BigHive::<Database>::migrations() {
        db.apply_migrations(table, migrations).await.unwrap();
    }
    let who: Vec<IndividualId> = seeds
        .iter()
        .map(|seed| {
            IndividualId::try_from(
                ed25519_dalek::SigningKey::from_bytes(&[*seed; 32]).verifying_key(),
            )
            .expect("a signing key is a valid key")
        })
        .collect();
    let storage = Storage {
        db: db.clone(),
        seeds: who.iter().copied().zip(seeds.iter().map(|seed| [*seed; 32])).collect(),
    };
    let hive = BigHive::open(Arc::new(storage), Config::default()).await;
    for individual in &who {
        hive.register_individual(*individual)
            .await
            .expect("the embedder holds the seed");
    }
    for by in &who {
        for of in who.iter().filter(|of| *of != by) {
            hive.receive_keyhive_contact_card(*by, &hive.local_keyhive_contact_card(*of).await)
                .await
                .expect("an individual takes another's card");
        }
    }
    (hive, db, who)
}

/// The datum-set index of the node a test runs, which the listing records its moves in.
pub(super) async fn index(db: &Database) -> Arc<crate::index::datum_set::DatumSetStore> {
    Arc::new(
        crate::index::datum_set::DatumSetStore::new(
            db.clone(),
            Arc::new(crate::schema::SchemaRepo::open([]).expect("no groups is a valid repo")),
        )
        .await
        .expect("the index opens on the node's database"),
    )
}
