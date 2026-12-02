//! The realm proxies this node holds (ADR 073 section 7): one per drawer it holds a direct grant
//! on, founded or admitted, keyed by the drawer's id. No realm has an id of its own.
//!
//! A realm is three keys. The **group** G is the principal every grant, owner seat and curator
//! seat names; it is a keyhive Group founded in the drawer's plan, its key spent at founding, so
//! only its public id is kept here. The **steward** S is the group's key as the hive can use it:
//! an individual that is the root Admin member of G, kept in the keyring, signing admin acts only
//! (admitting people, rotating, de-listing, durable device additions, descriptor rewrites). The
//! **device** D is an individual that is an Edit member of G; it signs plain writes, attribution
//! and actor certificates. The hive signs only as a registered individual and a membership's
//! resource must be a Group or a Document, so the Steward of ADR 073 is this G plus S.
//!
//! The seeds live in the keyring ([`SecretStore`]), never in the database, under service
//! [`SERVICE`]: `steward.<node>.<drawer hex>` and `device.<node>.<drawer hex>`, and each
//! individual has a key-encryption key of its own, `kek.steward...` and `kek.device...` (ADR 067
//! section 2: a leaked realm does not open another). `node` is the node id, so nodes that share
//! one keyring stay apart. The database holds only the public ids: the realm index, which is how
//! the hive's [`Embedder`](big_hive::Embedder) finds the entry of an individual it is asked for.
//!
//! [`Realms::mint`] makes the keys and the index row before the founding plan runs (the plan is
//! signed by S, which the hive must hold); a mint whose plan never commits leaves a row and
//! entries nobody uses. [`Realms::register_all`] registers every realm's individuals with the hive
//! at open ([`BigHive::register_individual`](big_hive::BigHive::register_individual) is idempotent).

use std::sync::Arc;

use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use rand08::RngCore;
use secrets_rs::SecretStore;
use secrets_rs::SecretsError;
use sqlite_rs::Database;

use super::listing::sqlite;
use crate::hive::Hive;

/// The keyring service holding the seeds and key-encryption keys of this node's realms.
pub const SERVICE: &str = "big_cabinet.realm";

/// What a realm's key-encryption key is wrapped as: the version every KEK is created at.
const KEK_VERSION: u64 = 1;

/// The public ids of a realm proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Realm {
    /// The drawer this realm is the proxy in.
    pub drawer: DrawerId,
    /// The realm proxy group: the principal grants name.
    pub group: GroupKey,
    /// Signs admin acts; root Admin member of the group.
    pub steward: IndividualId,
    /// Signs plain writes; Edit member of the group.
    pub device: IndividualId,
}

#[derive(Debug, thiserror::Error)]
pub enum RealmError {
    #[error(transparent)]
    Storage(#[from] sqlite_rs::SqlError),
    #[error("the keyring refused: {0}")]
    Keyring(#[from] SecretsError),
    #[error("this node already holds a realm in that drawer")]
    Held,
    #[error("the hive could not open a realm's individual: the keyring holds no seed for it")]
    Unavailable,
}

/// The realms of a node: the index in its database and the seeds in its keyring.
pub struct Realms {
    db: Database,
    secrets: Arc<SecretStore>,
    node: String,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn individual_of(bytes: &[u8]) -> IndividualId {
    let bytes: [u8; 32] = bytes.try_into().expect("a stored key is 32 bytes");
    IndividualId::try_from(
        ed25519_dalek::VerifyingKey::from_bytes(&bytes).expect("a stored key is a valid key"),
    )
    .expect("an ed25519 key is a valid individual")
}

fn drawer_of(bytes: &[u8]) -> DrawerId {
    DrawerId::new(GroupKey(bytes.try_into().expect("a stored drawer is 32 bytes")))
}

fn realm_of(drawer: &[u8], group: &[u8], steward: &[u8], device: &[u8]) -> Realm {
    Realm {
        drawer: drawer_of(drawer),
        group: GroupKey(group.try_into().expect("a stored group is 32 bytes")),
        steward: individual_of(steward),
        device: individual_of(device),
    }
}

impl Realms {
    /// The realms of the node `node` over its database `db` (the hive's own, applying the
    /// listing's migrations, which carry the realm index) and keyring `secrets`.
    pub async fn open(
        db: Database,
        secrets: Arc<SecretStore>,
        node: &str,
    ) -> Result<Self, RealmError> {
        db.apply_migrations(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS)
            .await?;
        Ok(Self {
            db,
            secrets,
            node: node.to_owned(),
        })
    }

    fn entry(&self, kind: &str, role: &str, drawer: &[u8]) -> (&'static str, String) {
        let prefix = if kind == "seed" { role.to_owned() } else { format!("kek.{role}") };
        (SERVICE, format!("{prefix}.{}.{}", self.node, hex(drawer)))
    }

    /// Make the realm proxy of `drawer`: seeds and key-encryption keys for its steward and its
    /// device, written to the keyring, and the index row naming `group`, the reservation the
    /// founding plan will found the group under. Refuses a drawer this node already holds a realm
    /// in: one proxy per directly granted drawer, never reused.
    pub async fn mint(&self, drawer: DrawerId, group: GroupKey) -> Result<Realm, RealmError> {
        if self.get(drawer).await?.is_some() {
            return Err(RealmError::Held);
        }
        let mut ids = Vec::with_capacity(2);
        for role in ["steward", "device"] {
            let mut seed = [0u8; 32];
            rand08::rngs::OsRng.fill_bytes(&mut seed);
            let (service, name) = self.entry("seed", role, &drawer.node().0);
            self.secrets.set_secret(service, &name, &seed).await?;
            let (service, name) = self.entry("kek", role, &drawer.node().0);
            self.secrets.get_or_create_secret(service, &name, 32).await?;
            ids.push(
                IndividualId::try_from(ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key())
                    .expect("an ed25519 key is a valid individual"),
            );
        }
        let (steward, device) = (ids[0], ids[1]);
        sqlite::put_realm(
            &self.db,
            drawer.node().0.to_vec(),
            group.0.to_vec(),
            keyhive_crypto::identifier::Identifier::from(steward).to_bytes().to_vec(),
            keyhive_crypto::identifier::Identifier::from(device).to_bytes().to_vec(),
        )
        .await?;
        Ok(Realm {
            drawer,
            group,
            steward,
            device,
        })
    }

    /// The realm of `drawer`, if this node holds one.
    pub async fn get(&self, drawer: DrawerId) -> Result<Option<Realm>, RealmError> {
        Ok(sqlite::realm(&self.db, drawer.node().0.to_vec())
            .await?
            .map(|row| realm_of(&row.drawer, &row.group_id, &row.steward, &row.device)))
    }

    /// Every realm of this node, in drawer order.
    pub async fn all(&self) -> Result<Vec<Realm>, RealmError> {
        Ok(sqlite::realms(&self.db)
            .await?
            .into_iter()
            .map(|row| realm_of(&row.drawer, &row.group_id, &row.steward, &row.device))
            .collect())
    }

    /// Register the steward and the device of every realm with `hive`, at open: an individual
    /// the hive already holds is left as it is.
    pub async fn register_all(&self, hive: &Hive) -> Result<(), RealmError> {
        for realm in self.all().await? {
            for who in [realm.steward, realm.device] {
                hive.register_individual(who)
                    .await
                    .map_err(|KeyUnavailable| RealmError::Unavailable)?;
            }
        }
        Ok(())
    }

    /// The keyring entry of `who`'s seed (`kind` "seed") or key-encryption key (`kind` "kek"), by
    /// the realm index.
    async fn entry_of(&self, who: IndividualId, kind: &str) -> Result<(&'static str, String), KeyUnavailable> {
        let row = sqlite::realm_of(
            &self.db,
            keyhive_crypto::identifier::Identifier::from(who).to_bytes().to_vec(),
        )
        .await
        .expect("the realm index reads")
        .ok_or(KeyUnavailable)?;
        Ok(self.entry(kind, &row.role, &row.drawer))
    }

    async fn secret(&self, who: IndividualId, kind: &str) -> Result<Vec<u8>, KeyUnavailable> {
        let (service, name) = self.entry_of(who, kind).await?;
        match self.secrets.get_secret(service, &name).await {
            Ok(Some(secret)) => Ok(secret),
            // a locked or absent keyring is a condition of the world
            Ok(None) | Err(SecretsError::Keyring(_)) => Err(KeyUnavailable),
            Err(other) => panic!("a realm's secret is unreadable: {other}"),
        }
    }

    /// The seed of one of this node's realm individuals: [`Embedder::seed`](big_hive::Embedder::seed).
    pub async fn seed(&self, who: IndividualId) -> Result<Seed, KeyUnavailable> {
        let seed: [u8; 32] = self
            .secret(who, "seed")
            .await?
            .try_into()
            .expect("a realm seed is 32 bytes");
        Ok(Seed::new(seed))
    }

    /// The key-encryption key of one realm individual: [`Embedder::keks`](big_hive::Embedder::keks).
    pub async fn kek(&self, who: IndividualId) -> Result<Kek, KeyUnavailable> {
        let kek: [u8; 32] = self
            .secret(who, "kek")
            .await?
            .try_into()
            .expect("a realm key-encryption key is 32 bytes");
        Ok(Kek::new(KEK_VERSION, kek))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use big_hive::BigHive;
    use big_hive::Config;
    use big_hive::Embedder;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use sqlite_rs::test_support;

    /// An embedder that serves its seeds and key-encryption keys from [`Realms`], as a node's does.
    struct Served {
        db: Database,
        realms: Arc<Realms>,
    }

    impl Embedder for Served {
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
            async move { self.realms.seed(who).await }.boxed()
        }
        fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
            async move { self.realms.kek(who).await }.boxed()
        }
    }

    fn drawer(n: u8) -> DrawerId {
        DrawerId::new(GroupKey([n; 32]))
    }

    async fn keyring() -> Arc<SecretStore> {
        let store = keyring_core::mock::Store::new().expect("mock keyring");
        Arc::new(SecretStore::boot_with_store(store).await.expect("secret store"))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_realm_is_minted_per_drawer_served_to_the_hive_and_found_again_after_a_restart() {
        let db = test_support::db(&[]).expect("a database").clone();
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        let secrets = keyring().await;
        let realms = Arc::new(Realms::open(db.clone(), Arc::clone(&secrets), "node-a").await.unwrap());

        let (first, second) = (
            realms.mint(drawer(1), GroupKey([11; 32])).await.unwrap(),
            realms.mint(drawer(2), GroupKey([12; 32])).await.unwrap(),
        );
        // no proxy is reused across drawers, and a drawer is minted once
        let ids = [first.steward, first.device, second.steward, second.device];
        assert_eq!(ids.iter().collect::<std::collections::BTreeSet<_>>().len(), 4);
        assert!(matches!(realms.mint(drawer(1), GroupKey([13; 32])).await, Err(RealmError::Held)));
        assert_eq!(realms.get(drawer(2)).await.unwrap(), Some(second));
        assert_eq!(realms.get(drawer(3)).await.unwrap(), None);

        // the seed kept for an individual is the key it is, and each individual has its own KEK
        let raw = async |kind: &str, role: &str, drawer: DrawerId| {
            let (service, name) = realms.entry(kind, role, &drawer.node().0);
            secrets.get_secret(service, &name).await.unwrap().expect("the keyring holds the entry")
        };
        for (who, role, of) in [
            (first.steward, "steward", drawer(1)),
            (first.device, "device", drawer(1)),
            (second.steward, "steward", drawer(2)),
            (second.device, "device", drawer(2)),
        ] {
            realms.seed(who).await.expect("a minted individual has a seed");
            let seed: [u8; 32] = raw("seed", role, of).await.try_into().unwrap();
            let key = ed25519_dalek::SigningKey::from_bytes(&seed);
            assert_eq!(IndividualId::try_from(key.verifying_key()).unwrap(), who);
            realms.kek(who).await.expect("a minted individual has a key-encryption key");
        }
        let keks = [
            raw("kek", "steward", drawer(1)).await,
            raw("kek", "device", drawer(1)).await,
            raw("kek", "steward", drawer(2)).await,
        ];
        assert_ne!(keks[0], keks[1]);
        assert_ne!(keks[0], keks[2]);

        // an individual of no realm has no seed
        let stranger = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(&[9; 32]).verifying_key(),
        )
        .unwrap();
        assert!(realms.seed(stranger).await.is_err());

        // the hive registers every realm's individuals from the embedder it was opened with
        let hive = BigHive::open(
            Arc::new(Served { db: db.clone(), realms: Arc::clone(&realms) }),
            Config::default(),
        )
        .await;
        realms.register_all(&hive).await.unwrap();
        realms.register_all(&hive).await.unwrap();
        let registered: std::collections::BTreeSet<_> = hive.individuals().into_iter().collect();
        assert_eq!(registered, ids.into_iter().collect());
        hive.shutdown().await;

        // a restart over the same database and keyring finds the same realms and the same seeds
        let again = Realms::open(db, secrets, "node-a").await.unwrap();
        assert_eq!(again.all().await.unwrap(), vec![first, second]);
        again.seed(second.device).await.expect("the restarted node serves the same seed");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_whose_keyring_lost_a_realms_seed_cannot_open_its_individual() {
        let db = test_support::db(&[]).expect("a database").clone();
        let secrets = keyring().await;
        let realms = Realms::open(db, Arc::clone(&secrets), "node-b").await.unwrap();
        let realm = realms.mint(drawer(4), GroupKey([14; 32])).await.unwrap();
        let (service, name) = realms.entry("seed", "device", &drawer(4).node().0);
        assert!(secrets.delete_secret(service, &name).await.unwrap());
        assert!(realms.seed(realm.device).await.is_err(), "the device's seed is gone");
        assert!(realms.seed(realm.steward).await.is_ok(), "the steward's is not");
        // another node's entries are not this node's
        let other = Realms::open(test_support::db(&[]).unwrap().clone(), secrets, "node-c").await.unwrap();
        assert!(other.seed(realm.steward).await.is_err());
    }
}
