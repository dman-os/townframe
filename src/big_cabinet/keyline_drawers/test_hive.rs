//! A hive for tests of the drawer layers: its own SQLite and several registered individuals that
//! know each other's cards, so one test can be a founder, managers and plain members.

use std::collections::BTreeMap;
use std::sync::Arc;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::BigHive;
use big_hive::Config;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;

use super::found::Reserved;
use super::found::found_proxy;
use super::found::key;
use super::host::HostError;
use super::invites::doc_ops::edit_hydrated;
use super::invites::doc_ops::read_hydrated;
use super::realm::Realm;
use super::realm::Realms;
use crate::hive::Hive;

/// The node id the tests' realms are kept under in their keyring.
pub(super) const NODE: &str = "test-node";

pub(super) static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

/// The seeds of a hive's individuals, which a real embedder keeps in a keyring: the fixed ones of
/// the test's people, and the realms a [`KeylineDrawers`](super::host::KeylineDrawers) under test
/// mints, which the keyring serves as a node's embedder does.
struct Storage {
    db: Database,
    seeds: BTreeMap<IndividualId, [u8; 32]>,
    realms: Realms,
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
        async move {
            match self.seeds.get(&who) {
                Some(seed) => Ok(Seed::new(*seed)),
                None => self.realms.seed(who).await,
            }
        }
        .boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        async move {
            match self.seeds.contains_key(&who) {
                true => Ok(Kek::new(1, [7; 32])),
                false => self.realms.kek(who).await,
            }
        }
        .boxed()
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
    let (hive, db, _, who) = open(seeds).await;
    (hive, db, who)
}

/// A node of a test: a hive of two individuals per person (a steward and a device), the database
/// it runs on and the keyring its [`KeylineDrawers`](super::host::KeylineDrawers) keeps its own realms in.
pub(super) struct TestNode {
    pub hive: Arc<Hive>,
    pub db: Database,
    pub secrets: Arc<SecretStore>,
    pub people: Vec<Person>,
}

/// A hive with `people` persons ([`Person`]) and a keyring.
pub(super) async fn node(people: u8) -> TestNode {
    let seeds: Vec<u8> = (1..=people * 2).collect();
    let (hive, db, secrets, who) = open(&seeds).await;
    TestNode {
        hive,
        db,
        secrets,
        people: who
            .chunks(2)
            .map(|pair| Person {
                steward: pair[0],
                device: pair[1],
            })
            .collect(),
    }
}

/// A hive of `people` persons with no use for the node's database.
pub(super) async fn people(people: u8) -> (Arc<Hive>, Vec<Person>) {
    let node = node(people).await;
    (node.hive, node.people)
}

/// A person of a test: the two registered individuals that are its steward and its device in every
/// drawer it is in (a node makes fresh ones per drawer; a test reuses these, which the hive does not
/// mind). Its realm in a drawer is made by [`Person::founder`] or [`Person::invitee`].
#[derive(Debug, Clone, Copy)]
pub(super) struct Person {
    pub steward: IndividualId,
    pub device: IndividualId,
}

impl Person {
    /// The realm of the founder of the drawer `reserved` founds: its group is the one reserved.
    pub fn founder(&self, reserved: &Reserved) -> Realm {
        Realm {
            drawer: reserved.drawer(),
            group: reserved.proxy(),
            steward: self.steward,
            device: self.device,
        }
    }

    /// The realm of a person admitted to `drawer`: its group founded alone. Its admission names the
    /// group, which is `realm.group`.
    pub async fn invitee(&self, hive: &Arc<Hive>, drawer: DrawerId) -> Realm {
        let reservation = hive.reserve_group();
        let realm = Realm {
            drawer,
            group: key(reservation.id()),
            steward: self.steward,
            device: self.device,
        };
        found_proxy(hive, reservation, &realm)
            .await
            .expect("the proxy group is founded");
        realm
    }
}

async fn open(seeds: &[u8]) -> (Arc<Hive>, Database, Arc<SecretStore>, Vec<IndividualId>) {
    let secrets = Arc::new(
        SecretStore::boot_with_store(keyring_core::mock::Store::new().expect("mock keyring"))
            .await
            .expect("secret store"),
    );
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
        realms: Realms::open(db.clone(), Arc::clone(&secrets), NODE)
            .await
            .expect("the realms open on the node's database"),
        seeds: who
            .iter()
            .copied()
            .zip(seeds.iter().map(|seed| [*seed; 32]))
            .collect(),
    };
    // As in production, the gate takes the attribution issuer from the change's actor.
    let hive = BigHive::open(
        Arc::new(storage),
        Config {
            actor_base: Some(crate::doc::actor_base()),
            ..Config::default()
        },
    )
    .await;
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
    (hive, db, secrets, who)
}

/// Write `text` into `doc` as `by`, where [`read_note`] finds it.
pub(super) async fn write_note(
    hive: &Arc<Hive>,
    doc: &DocId,
    by: IndividualId,
    text: &'static str,
) -> Result<(), HostError> {
    edit_hydrated(hive, doc, by, move |tx| {
        tx.put(ROOT, "note", text).map_err(|err| err.to_string())
    })
    .await
}

/// The text [`write_note`] left in `doc`. `None` if this hive cannot read the doc or it has none.
pub(super) async fn read_note(hive: &Arc<Hive>, doc: &DocId) -> Option<String> {
    read_hydrated(hive, doc, |doc| {
        let found = doc.get(ROOT, "note").map_err(|err| err.to_string())?;
        Ok(found.and_then(|(value, _)| value.as_str().map(str::to_owned)))
    })
    .await
    .expect("the hive answers the read")
    .flatten()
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

/// The datum-set worker over the node's hive, running until the returned token stops it. The
/// roster projection is written by this worker, so a `listEntries` test drives it while it reads.
pub(super) async fn start_datum_worker(
    index: &Arc<crate::index::datum_set::DatumSetStore>,
    hive: &Arc<Hive>,
) -> (service_utils_rs::StopToken, service_utils_rs::Spawner) {
    let (stop, tasks) = service_utils_rs::StopToken::new();
    let (ready, started) = tokio::sync::oneshot::channel();
    let owner = tasks.clone();
    let (index, hive) = (Arc::clone(index), Arc::clone(hive));
    tasks
        .spawn(async move {
            index
                .run_until(
                    hive,
                    std::num::NonZeroUsize::MIN,
                    owner.cancelled(),
                    &mut Some(ready),
                )
                .await
                .unwrap();
        })
        .unwrap();
    started.await.unwrap().unwrap();
    (stop, tasks)
}
