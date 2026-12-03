//! A hive for the tests of this crate: the production wiring on an in-memory database, one
//! individual whose seed the test holds in place of a keyring, and a blob part store of its own
//! on a second database.

use crate::parts::Parts;
use big_automata::kit::Rng;
use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use big_hive::BigHive;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use sqlite_rs::Database;
use sqlite_rs::SqliteRuntime;
use std::sync::Arc;

struct Storage {
    db: Database,
    seeds: Vec<(IndividualId, [u8; 32])>,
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
        let found = self
            .seeds
            .iter()
            .find(|(individual, _)| *individual == who)
            .map(|(_, seed)| Seed::new(*seed));
        futures::future::ready(found.ok_or(KeyUnavailable)).boxed()
    }

    fn keks(&self, _: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        futures::future::ready(Ok(Kek::new(1, [7; 32]))).boxed()
    }
}

/// One hive serving one individual.
pub(crate) struct TestHive {
    pub(crate) hive: Arc<Hive>,
    pub(crate) acting: Acting,
    pub(crate) who: IndividualId,
    /// Every individual the hive serves, `who` first.
    pub(crate) individuals: Vec<IndividualId>,
}

impl TestHive {
    pub(crate) async fn open(runtime: &SqliteRuntime, seed: u8) -> Self {
        Self::open_as(runtime, &[seed]).await
    }

    /// A hive serving several individuals, one per seed: the first acts (`who`, `acting`), the
    /// others are [`individuals`](Self::individuals), standing in for peers without a transport.
    pub(crate) async fn open_as(runtime: &SqliteRuntime, seeds: &[u8]) -> Self {
        Self::open_in(
            runtime.ephemeral(&[]).expect("an in-memory database"),
            seeds,
        )
        .await
    }

    /// [`open_as`](Self::open_as) on `db`, which a test that reopens its node keeps.
    pub(crate) async fn open_in(db: Database, seeds: &[u8]) -> Self {
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations)
                .await
                .expect("the hive's schema applies");
        }
        let individuals: Vec<(IndividualId, [u8; 32])> = seeds
            .iter()
            .map(|seed| {
                let seed = [*seed; 32];
                let who = IndividualId::try_from(
                    ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key(),
                )
                .expect("a signing key is a valid key");
                (who, seed)
            })
            .collect();
        let who = individuals[0].0;
        let hive = BigHive::open(
            Arc::new(Storage {
                db,
                seeds: individuals.clone(),
            }),
            big_hive::Config {
                actor_base: Some(big_cabinet::doc::actor_base()),
                ..big_hive::Config::default()
            },
        )
        .await;
        for (individual, _) in &individuals {
            hive.register_individual(*individual)
                .await
                .expect("the embedder holds the seed");
        }
        Self {
            hive,
            acting: Acting::node(who),
            who,
            individuals: individuals.into_iter().map(|(who, _)| who).collect(),
        }
    }

    /// The blob part store of this node, on a database of its own; `sql` is the node database
    /// that records the inventories.
    pub(crate) async fn parts(&self, runtime: &SqliteRuntime, sql: Database) -> Parts {
        self.parts_in(runtime.ephemeral(&[]).expect("an in-memory database"), sql)
            .await
    }

    /// [`parts`](Self::parts) on `db`, which a test that reopens its node keeps.
    pub(crate) async fn parts_in(&self, db: Database, sql: Database) -> Parts {
        Parts::open(
            db,
            sql,
            Arc::clone(&self.hive),
            Arc::new(web_time::Instant::now),
            Rng::os(),
        )
        .await
        .expect("the blob part store opens")
    }

    /// A document of this hive, founded by its individual with some content; its id is the
    /// cabinet name of the keyhive document.
    pub(crate) async fn create_doc(&self) -> big_cabinet_core::DocId {
        self.create_doc_as(self.who).await
    }

    /// [`create_doc`](Self::create_doc) founded by another individual of the hive.
    pub(crate) async fn create_doc_as(&self, by: IndividualId) -> big_cabinet_core::DocId {
        let mut document = automerge::Automerge::new();
        let mut transaction = document.transaction();
        automerge::transaction::Transactable::put(
            &mut transaction,
            automerge::ROOT,
            "fixture",
            true,
        )
        .expect("a fixture value is written");
        transaction.commit();
        big_cabinet::hive::doc_id(
            self.hive
                .create_doc(
                    by,
                    big_hive::NewDoc {
                        content: Some(document),
                        ..big_hive::NewDoc::default()
                    },
                )
                .await
                .expect("the individual founds a document"),
        )
    }

    /// Stops the hive for real, once the caller has dropped every other reference to it (the
    /// mirrors, the projection, the part store): a hive dropped while its loops run panics.
    pub(crate) async fn stop(self) {
        while Arc::strong_count(&self.hive) > 1 {
            tokio::task::yield_now().await;
        }
        self.hive.shutdown().await;
    }

    /// Leaves the hive running for the rest of the test. `BigHive::shutdown` needs every other
    /// reference gone, and a test keeps the mirrors, the projection and the part store (which each
    /// hold the hive) as long as it likes; dropping the last reference of a running hive panics,
    /// so the reference this fixture holds is leaked and the hive's loops end with the test's runtime.
    pub(crate) async fn shutdown(self) {
        std::mem::forget(self.hive);
    }
}
