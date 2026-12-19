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
//! [`SERVICE`]: `steward.<name>` and `device.<name>`, where `<name>` is the hash of the node id and the drawer id (a keyring name is short), and each
//! individual has a key-encryption key of its own, `kek.steward...` and `kek.device...` (ADR 067
//! section 2: a leaked realm does not open another). The node id is in the name, so nodes that share
//! one keyring stay apart. The database holds only the public ids: the realm index, which is how
//! the hive's [`Embedder`](big_hive::Embedder) finds the entry of an individual it is asked for.
//!
//! [`Realms::mint`] makes the keys and the index row before the founding plan runs (the plan is
//! signed by S, which the hive must hold); a mint whose plan never commits leaves a row and
//! entries nobody uses. [`Realms::register_all`] registers every realm's individuals with the hive
//! at open ([`BigHive::register_individual`](big_hive::BigHive::register_individual) is idempotent).

use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use rand08::RngCore;
use secret_utils_rs::SecretStore;
use secret_utils_rs::SecretsError;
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

/// A realm with what this node knows of its drawer: the descriptor's doc, whether it is the
/// realm's default drawer, and whether the group still stands in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealmEntry {
    pub realm: Realm,
    pub descriptor: DocId,
    pub realm_default: bool,
    /// The certificate position the group's standing was seen lost at; `None` while held.
    pub lapsed_at: Option<u64>,
}

impl RealmEntry {
    /// The reference of the drawer this realm is in.
    pub fn reference(&self) -> DrawerRef {
        DrawerRef {
            drawer: self.realm.drawer,
            descriptor: self.descriptor.clone(),
        }
    }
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

/// The keyring entry of the seed (`kind` "seed") or key-encryption key (`kind` "kek") of the
/// realm individual `role` in `drawer`, on node `node`.
fn keyring_name(node: &str, kind: &str, role: &str, drawer: &[u8]) -> (&'static str, String) {
    let prefix = if kind == "seed" { role.to_owned() } else { format!("kek.{role}") };
    // a keyring name is at most 120 characters, and a node id and a drawer id are 64 hex
    // characters each, so the pair is named by its hash
    let mut named = blake3::Hasher::new();
    named.update(node.as_bytes()).update(&[0]).update(drawer);
    (SERVICE, format!("{prefix}.{}", hex(named.finalize().as_bytes())))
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

/// A [`RealmEntry`] from a row of any of the realm queries, which all select the same columns.
macro_rules! entry_of_row {
    ($row:expr) => {{
        let row = $row;
        RealmEntry {
            realm: realm_of(&row.drawer, &row.group_id, &row.steward, &row.device),
            descriptor: {
                let bytes: [u8; 32] = row.descriptor.as_slice().try_into().expect("a descriptor id is 32 bytes");
                DocId::new(bytes)
            },
            realm_default: row.realm_default,
            lapsed_at: match row.standing.as_str() {
                "held" => None,
                "lapsed" => Some(
                    u64::try_from(row.lapsed_at.expect("a lapsed drawer has its position"))
                        .expect("a stored position is not negative"),
                ),
                other => panic!("a realm's standing is held or lapsed, not {other}"),
            },
        }
    }};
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

    fn keyring_entry(&self, kind: &str, role: &str, drawer: &[u8]) -> (&'static str, String) {
        keyring_name(&self.node, kind, role, drawer)
    }

    /// Remove every realm of the node `node` held in `db`'s index and its keyring entries, for
    /// tearing the node down for good. Answers how many keyring entries existed and were removed.
    pub async fn delete_all(db: &Database, secrets: &SecretStore, node: &str) -> Result<usize, RealmError> {
        db.apply_migrations(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS).await?;
        let mut removed = 0;
        for row in sqlite::realms(db).await? {
            for role in ["steward", "device"] {
                for kind in ["seed", "kek"] {
                    let (service, name) = keyring_name(node, kind, role, &row.drawer);
                    removed += usize::from(secrets.delete_secret(service, &name).await?);
                }
            }
            sqlite::delete_realm(db, row.drawer).await?;
        }
        Ok(removed)
    }

    /// Make the realm proxy of `drawer`: seeds and key-encryption keys for its steward and its
    /// device, written to the keyring, and the index row naming `group`, the reservation the
    /// founding plan will found the group under, and the drawer's `descriptor` and whether it is
    /// the realm's default (`realm_default`). Refuses a drawer this node already holds a realm
    /// in: one proxy per directly granted drawer, never reused.
    pub async fn mint(
        &self,
        drawer: DrawerId,
        group: GroupKey,
        descriptor: &DocId,
        realm_default: bool,
    ) -> Result<Realm, RealmError> {
        if self.get(drawer).await?.is_some() {
            return Err(RealmError::Held);
        }
        let mut ids = Vec::with_capacity(2);
        for role in ["steward", "device"] {
            let mut seed = [0u8; 32];
            rand08::rngs::OsRng.fill_bytes(&mut seed);
            let (service, name) = self.keyring_entry("seed", role, &drawer.node().0);
            self.secrets.set_secret(service, &name, &seed).await?;
            let (service, name) = self.keyring_entry("kek", role, &drawer.node().0);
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
            descriptor.to_bytes32().expect("a descriptor id is 32 bytes").to_vec(),
            realm_default,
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
        Ok(self.realm_entry(drawer).await?.map(|entry| entry.realm))
    }

    /// The realm of `drawer` with what this node knows of the drawer, if it holds one.
    pub async fn realm_entry(&self, drawer: DrawerId) -> Result<Option<RealmEntry>, RealmError> {
        Ok(sqlite::realm(&self.db, drawer.node().0.to_vec())
            .await?
            .map(|row| entry_of_row!(row)))
    }

    /// Every realm of this node with what it knows of each drawer, in drawer order.
    pub async fn realm_entries(&self) -> Result<Vec<RealmEntry>, RealmError> {
        Ok(sqlite::realms(&self.db)
            .await?
            .into_iter()
            .map(|row| entry_of_row!(row))
            .collect())
    }

    /// The realms marked as their realm's default drawer that are still held, in drawer order.
    /// Whether the group owns the drawer is the listing's to say; these are the candidates.
    pub async fn default_entries(&self) -> Result<Vec<RealmEntry>, RealmError> {
        Ok(sqlite::default_realms(&self.db)
            .await?
            .into_iter()
            .map(|row| entry_of_row!(row))
            .collect())
    }

    /// Record that the group's standing in `drawer` was seen lost at certificate position `at`, or
    /// held again (`None`).
    pub async fn set_standing(&self, drawer: DrawerId, lapsed_at: Option<u64>) -> Result<(), RealmError> {
        sqlite::set_realm_standing(
            &self.db,
            if lapsed_at.is_some() { "lapsed" } else { "held" }.to_owned(),
            lapsed_at.map(|at| i64::try_from(at).expect("a position fits an integer")),
            drawer.node().0.to_vec(),
        )
        .await?;
        Ok(())
    }

    /// Every realm of this node, in drawer order.
    pub async fn all(&self) -> Result<Vec<Realm>, RealmError> {
        Ok(self.realm_entries().await?.into_iter().map(|entry| entry.realm).collect())
    }

    /// Give up the realm of `drawer`: the index row and the four keyring entries (both seeds and
    /// both key-encryption keys). A drawer with no realm here is left alone.
    pub async fn forget(&self, drawer: DrawerId) -> Result<(), RealmError> {
        sqlite::delete_realm(&self.db, drawer.node().0.to_vec()).await?;
        for role in ["steward", "device"] {
            for kind in ["seed", "kek"] {
                let (service, name) = self.keyring_entry(kind, role, &drawer.node().0);
                self.secrets.delete_secret(service, &name).await?;
            }
        }
        Ok(())
    }

    /// Register the steward and the device of every realm with `hive`, at open: an individual
    /// the hive already holds is left as it is.
    pub async fn register_all(&self, hive: &Hive) -> Result<(), RealmError> {
        for realm in self.all().await? {
            Self::register(hive, &realm).await?;
        }
        Ok(())
    }

    /// Register the steward and the device of `realm` with `hive`, which must be able to reach
    /// their seeds through its embedder: a realm just minted is registered before it signs.
    pub async fn register(hive: &Hive, realm: &Realm) -> Result<(), RealmError> {
        for who in [realm.steward, realm.device] {
            hive.register_individual(who)
                .await
                .map_err(|KeyUnavailable| RealmError::Unavailable)?;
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
        Ok(self.keyring_entry(kind, &row.role, &row.drawer))
    }

    async fn secret(&self, who: IndividualId, kind: &str) -> Result<Vec<u8>, KeyUnavailable> {
        let (service, name) = self.entry_of(who, kind).await?;
        match self.secrets.get_secret(service, &name).await {
            Ok(Some(secret)) => Ok(secret),
            // a locked or absent keyring is a condition of the world
            Ok(None) => Err(KeyUnavailable),
            #[cfg(not(target_arch = "wasm32"))]
            Err(SecretsError::Keyring(_)) => Err(KeyUnavailable),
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

    /// Sign `message` with the seed of one of this node's realm individuals (ed25519).
    pub async fn sign(&self, who: IndividualId, message: &[u8]) -> Result<[u8; 64], KeyUnavailable> {
        use ed25519_dalek::Signer as _;
        let seed: [u8; 32] = self
            .secret(who, "seed")
            .await?
            .try_into()
            .expect("a realm seed is 32 bytes");
        Ok(ed25519_dalek::SigningKey::from_bytes(&seed).sign(message).to_bytes())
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
            realms.mint(drawer(1), GroupKey([11; 32]), &DocId::new([21; 32]), false).await.unwrap(),
            realms.mint(drawer(2), GroupKey([12; 32]), &DocId::new([22; 32]), true).await.unwrap(),
        );
        // no proxy is reused across drawers, and a drawer is minted once
        let ids = [first.steward, first.device, second.steward, second.device];
        assert_eq!(ids.iter().collect::<std::collections::BTreeSet<_>>().len(), 4);
        assert!(matches!(realms.mint(drawer(1), GroupKey([13; 32]), &DocId::new([23; 32]), false).await, Err(RealmError::Held)));
        assert_eq!(realms.get(drawer(2)).await.unwrap(), Some(second));
        assert_eq!(realms.get(drawer(3)).await.unwrap(), None);

        // the seed kept for an individual is the key it is, and each individual has its own KEK
        let raw = async |kind: &str, role: &str, drawer: DrawerId| {
            let (service, name) = realms.keyring_entry(kind, role, &drawer.node().0);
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

        // the index row carries what the node knows of the drawer, and standing moves on it
        let entry = again.realm_entry(drawer(2)).await.unwrap().unwrap();
        assert_eq!((entry.descriptor.clone(), entry.realm_default, entry.lapsed_at), (DocId::new([22; 32]), true, None));
        assert_eq!(again.default_entries().await.unwrap(), vec![entry.clone()]);
        again.set_standing(drawer(2), Some(7)).await.unwrap();
        assert_eq!(again.realm_entry(drawer(2)).await.unwrap().unwrap().lapsed_at, Some(7));
        assert!(again.default_entries().await.unwrap().is_empty(), "a lapsed realm is no default candidate");

        // forgetting a realm deletes its row and all four keyring entries, and no other realm's
        again.forget(drawer(2)).await.unwrap();
        assert_eq!(again.realm_entry(drawer(2)).await.unwrap(), None);
        for (kind, role) in [("seed", "steward"), ("seed", "device"), ("kek", "steward"), ("kek", "device")] {
            let (service, name) = again.keyring_entry(kind, role, &drawer(2).node().0);
            assert_eq!(again.secrets.get_secret(service, &name).await.unwrap(), None);
        }
        again.seed(first.device).await.expect("the other realm is untouched");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_whose_keyring_lost_a_realms_seed_cannot_open_its_individual() {
        let db = test_support::db(&[]).expect("a database").clone();
        let secrets = keyring().await;
        let realms = Realms::open(db, Arc::clone(&secrets), "node-b").await.unwrap();
        let realm = realms.mint(drawer(4), GroupKey([14; 32]), &DocId::new([24; 32]), false).await.unwrap();
        let (service, name) = realms.keyring_entry("seed", "device", &drawer(4).node().0);
        assert!(secrets.delete_secret(service, &name).await.unwrap());
        assert!(realms.seed(realm.device).await.is_err(), "the device's seed is gone");
        assert!(realms.seed(realm.steward).await.is_ok(), "the steward's is not");
        // another node's entries are not this node's
        let other = Realms::open(test_support::db(&[]).unwrap().clone(), secrets, "node-c").await.unwrap();
        assert!(other.seed(realm.steward).await.is_err());
    }
}
