//! The browser's [`Embedder`] for [`BigHive`]: what a node brings to the hive that the hive does
//! not own (database, seed, key-encryption keys, entropy, clock), over `sqlite_rs`'s OPFS
//! databases.
//!
//! # Two databases
//!
//! The hive's replicated state lives in the OPFS database [`HIVE_DATABASE`], which this brings to
//! the schema of [`BigHive::migrations`] (the embedder's job, see [`Embedder::Db`]). The node's
//! secret material, which the hive keeps out of its own database, is in a second one,
//! [`SECRETS_DATABASE`]: the Ed25519 seed of the node's one individual, and the key-encryption
//! key of the keyhive store's secret columns. Both are generated on first start and loaded on
//! every start after, so a reloaded page is the same node.
//!
//! # Wrapped at rest
//!
//! The secrets database holds neither in the clear (ADR 072). Each row is an
//! [`Envelope`](secret_utils_rs::Envelope) sealed by a [`WebCryptoKek`]: a non-extractable
//! AES-256-GCM `CryptoKey` kept in IndexedDB, which scripts of the origin can ask the browser to
//! use but cannot read. Whoever copies the origin's OPFS files gets sealed bytes and no key. The
//! envelope is bound to its row's name, so the seed's row opened as the key-encryption key's is
//! refused.
//!
//! The embedder keeps the envelopes and the public identity, and no secret: [`Embedder::seed`]
//! and [`Embedder::keks`] unwrap on each call and hand the hive a zeroizing value it drops after
//! use, and [`BrowserEmbedder::endpoint`] unwraps the seed to key the iroh endpoint. A page that
//! can still run script as the origin can ask for an unwrap: that is the limit of this tier, and a
//! passkey to gate it is a later step. What changed is only this module, as the first version of
//! it promised.

use big_automata::kit::Clock;
use big_hive::BigHive;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use secret_utils_rs::Envelope;
use secret_utils_rs::KekProvider;
use secret_utils_rs::SecretBytes;
use secret_utils_rs::WebCryptoKek;
use send_wrapper::SendWrapper;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use sqlite_rs::WebDb;
use zeroize::Zeroizing;

use crate::secrets as secrets_unit;

/// The databases the node keeps in the pool: its hive, and its secrets.
pub(crate) const HIVE_DATABASE: &str = "hive";
pub(crate) const SECRETS_DATABASE: &str = "secrets";

/// The IndexedDB database that holds the WebCrypto key-encryption key.
pub(crate) const KEK_DATABASE: &str = "big-hive-web-kek";

/// The id of the one keyhive key-encryption key; a rotation would add another version beside it.
const KEK_VERSION: u64 = 1;

/// The names of the two secrets: a row's name in the secrets database, and (with
/// [`CONTEXT_PREFIX`]) what its envelope is bound to.
const SEED_ROW: &str = "identity_seed";
const KEK_ROW: &str = "kek";
const CONTEXT_PREFIX: &str = "big_hive_web/secret/";

pub(crate) struct BrowserEmbedder {
    db: WebDb,
    /// The key-encryption key of the envelopes below: the only thing that can open them.
    wrapper: WebCryptoKek,
    seed: Envelope,
    kek: Envelope,
    me: IndividualId,
}

fn context(row: &str) -> Vec<u8> {
    format!("{CONTEXT_PREFIX}{row}").into_bytes()
}

fn key32(secret: SecretBytes) -> Zeroizing<[u8; 32]> {
    Zeroizing::new(
        secret
            .expose()
            .try_into()
            .expect("a secret here is 32 bytes"),
    )
}

fn individual(seed: &[u8; 32]) -> IndividualId {
    IndividualId::try_from(ed25519_dalek::SigningKey::from_bytes(seed).verifying_key())
        .expect("a signing key is a valid key")
}

impl BrowserEmbedder {
    /// Open the node's databases in the installed OPFS pool, migrate the hive's to the current
    /// schemas, and load the node's secrets (generating them if this is the first start). The
    /// seed is unwrapped once, for the individual's public key, and dropped.
    pub(crate) async fn open() -> Self {
        let db = WebDb::open_opfs(HIVE_DATABASE).expect("the hive database opens");
        for (table, migrations) in BigHive::<WebDb>::migrations() {
            db.apply_migrations(table, migrations)
                .await
                .expect("the hive's schema applies");
        }
        let wrapper = WebCryptoKek::open(KEK_DATABASE)
            .await
            .expect("the browser's key store opens");
        let [seed, kek] = secrets(
            &WebDb::open_opfs(SECRETS_DATABASE).expect("the secrets open"),
            &wrapper,
        )
        .await;
        let me = individual(&key32(
            wrapper
                .unwrap(&context(SEED_ROW), &seed)
                .await
                .expect("the seed opens under this browser's key"),
        ));
        Self {
            db,
            wrapper,
            seed,
            kek,
            me,
        }
    }

    async fn open_seed(&self) -> Zeroizing<[u8; 32]> {
        key32(
            self.wrapper
                .unwrap(&context(SEED_ROW), &self.seed)
                .await
                .expect("the seed opens under this browser's key"),
        )
    }

    /// The node's iroh endpoint: keyed by the node's seed, so its id is the node's individual (one id
    /// names both to a fixture peer; `big_hive_iroh` does not require it), and relay-only, because a browser has no UDP:
    /// peers reach it, and it reaches them, through `relay` over a WebSocket. Returns once the
    /// home relay is connected, so a dialer that knows this id and the relay reaches it.
    pub(crate) async fn endpoint(&self, relay: iroh::RelayUrl) -> iroh::Endpoint {
        let seed = self.open_seed().await;
        let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::custom([relay]))
            .secret_key(iroh::SecretKey::from_bytes(&seed))
            .bind()
            .await
            .expect("binding the browser endpoint");
        endpoint.online().await;
        endpoint
    }

    /// The browser's one individual, which the page acts as.
    pub(crate) fn me(&self) -> IndividualId {
        self.me
    }

    /// The seed and the key-encryption key in the clear, for the spec that proves neither is in
    /// OPFS: it reads the secrets database's raw bytes and looks for these. Only the test host
    /// has a caller.
    pub(crate) async fn cleartext_for_audit(&self) -> [Zeroizing<[u8; 32]>; 2] {
        [
            self.open_seed().await,
            key32(
                self.wrapper
                    .unwrap(&context(KEK_ROW), &self.kek)
                    .await
                    .expect("the key-encryption key opens under this browser's key"),
            ),
        ]
    }
}

/// The seed's and the key-encryption key's envelopes, made on the first call over this database
/// and read back by every later one. A fresh secret is generated, sealed and stored only when the
/// row is absent (`INSERT OR IGNORE`), so the stored envelope is what is returned.
async fn secrets(db: &WebDb, wrapper: &WebCryptoKek) -> [Envelope; 2] {
    let mut fresh = Vec::new();
    for row in [SEED_ROW, KEK_ROW] {
        let mut bytes = Zeroizing::new([0u8; 32]);
        getrandom::fill(bytes.as_mut()).expect("the browser has entropy");
        let sealed = wrapper
            .wrap(&context(row), bytes.as_ref())
            .await
            .expect("a fresh secret seals");
        fresh.push((row, sealed.to_bytes()));
    }
    db.apply_migrations(secrets_unit::MIGRATION_TABLE, secrets_unit::MIGRATIONS)
        .await
        .expect("the secrets schema applies");
    db.write(|tx| {
        Box::pin(async move {
            for (row, sealed) in fresh {
                secrets_unit::insert_secret_if_absent(tx, row.to_owned(), sealed).await?;
            }
            Ok::<_, SqlError>(())
        })
    })
    .await
    .expect("the secrets are made");
    let reader = db.begin_read().await.expect("a snapshot opens");
    let read = async |row: &str| -> Envelope {
        Envelope::from_bytes(
            &secrets_unit::secret_bytes(&reader, row.to_owned())
                .await
                .expect("the secret was made above"),
        )
        .expect("the row holds an envelope")
    };
    let sealed = [read(SEED_ROW).await, read(KEK_ROW).await];
    WebDb::end_read(reader).await.expect("the snapshot ends");
    sealed
}

impl Embedder for BrowserEmbedder {
    type Db = WebDb;
    type Keks = Kek;
    type Rng = rand08::rngs::OsRng;

    fn db(&self) -> WebDb {
        self.db.clone()
    }

    fn clock(&self) -> Clock {
        std::sync::Arc::new(web_time::Instant::now)
    }

    fn wall(&self) -> big_hive::WallClock {
        big_hive::WallClock::system()
    }

    fn rng(&self) -> Self::Rng {
        rand08::rngs::OsRng
    }

    /// The browser holds the seed of its one individual and no other. It is unwrapped for this
    /// call and zeroed with the returned [`Seed`] when the hive drops it.
    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
        if who != self.me {
            return futures::future::ready(Err(KeyUnavailable)).boxed();
        }
        // the unwrap awaits a browser promise, which is bound to this thread: a wasm32 build
        // without atomics has only this one
        SendWrapper::new(async move { Ok(Seed::new(*self.open_seed().await)) }).boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        if who != self.me {
            return futures::future::ready(Err(KeyUnavailable)).boxed();
        }
        SendWrapper::new(async move {
            let kek = key32(
                self.wrapper
                    .unwrap(&context(KEK_ROW), &self.kek)
                    .await
                    .expect("the key-encryption key opens under this browser's key"),
            );
            Ok(Kek::new(KEK_VERSION, *kek))
        })
        .boxed()
    }
}
