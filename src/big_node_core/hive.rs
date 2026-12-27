//! The node's hive: one [`BigHive`] over the node's own SQLite database, serving the node's
//! identity individual and holding the individuals of its realm proxies.
//!
//! The hive keeps its tables in `Config::sql` beside the authority's, blobs' and cabinet's, so a
//! node has one database. Its key-encryption key (the key that wraps the data-encryption keys of
//! the individual's secret columns) lives in the node's secret store under the node's id, like
//! the authority's wrapping key, so [`crate::delete_secrets`] removes it with the node.
//!
//! # Identity
//!
//! The node identity seed is the node id, the keyhive individual the network serves (the
//! subduction handshake signer and the contact card a peer is introduced to) and the authority's
//! node key; the iroh endpoint has a key of its own (`peers`). A change's Automerge actor names its
//! author, and a verifier takes the expected issuer of a datum's attribution certificate from it,
//! so the authority's node key is this seed too. [`Acting`] still names that individual for the
//! services that are not drawers (docs, indexes, blobs): it is the seam that later picks the
//! individual per document.
//!
//! Drawers are different: the node acts in each drawer through the realm proxy it holds there
//! (ADR 073 section 7, [`Realms`]), a steward and a device per drawer whose seeds live in the
//! keyring, not derived from the identity seed. The embedder serves those seeds too, and boot
//! registers every realm's individuals so a restarted node signs as before.

use std::sync::Arc;

use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::realm::Realms;
use big_hive::BigHive;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;
use utils_rs::prelude::Res;

/// The keyring service holding the hive's key-encryption key.
pub(crate) const KEK_SERVICE: &str = "big_node.hive";

pub(crate) fn kek_name(node_id: &str) -> String {
    format!("kek.{node_id}")
}

/// What the hive asks its embedder for: the database, clocks, entropy, and the seed and
/// key-encryption key of the node's individual.
struct NodeEmbedder {
    db: Database,
    individual: IndividualId,
    seed: [u8; 32],
    kek: Kek,
    /// The realm individuals, whose seeds and key-encryption keys are the keyring's.
    realms: Realms,
}

impl Embedder for NodeEmbedder {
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
            if who == self.individual {
                Ok(Seed::new(self.seed))
            } else {
                self.realms.seed(who).await
            }
        }
        .boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        async move {
            if who == self.individual {
                Ok(self.kek.clone())
            } else {
                self.realms.kek(who).await
            }
        }
        .boxed()
    }
}

/// The running hive and the node's individual's serving node.
pub(crate) struct NodeHive {
    pub hive: Arc<Hive>,
    pub acting: Acting,
    /// Shared with the network attachment, which holds its clone until it stops; `stop` takes
    /// the last one.
    pub serving: Arc<ServingNode<Database>>,
    /// The node's realm devices, each served on the network from the moment its realm exists.
    pub realm_servings: Arc<crate::realm_serving::RealmServing>,
}

impl NodeHive {
    /// Opens the hive over `sql`, registers the individual of `identity_seed` and serves it.
    pub(crate) async fn boot(
        mut config: big_hive::Config,
        identity_seed: &[u8; 32],
        node_id: &str,
        secrets: &Arc<SecretStore>,
        sql: Database,
    ) -> Res<Self> {
        for (table, migrations) in BigHive::<Database>::migrations() {
            sql.apply_migrations(table, migrations).await?;
        }
        let individual = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(identity_seed).verifying_key(),
        )
        .expect("an ed25519 key is a valid individual");
        let kek: [u8; 32] = secrets
            .get_or_create_secret(KEK_SERVICE, &kek_name(node_id), 32)
            .await?
            .as_slice()
            .try_into()
            .map_err(|_| {
                utils_rs::prelude::eyre::eyre!("the hive's key-encryption key is not 32 bytes")
            })?;
        config.actor_base = Some(big_cabinet::doc::actor_base());
        let realms = Realms::open(sql.clone(), Arc::clone(secrets), node_id).await?;
        let hive = BigHive::open(
            Arc::new(NodeEmbedder {
                realms: Realms::open(sql.clone(), Arc::clone(secrets), node_id).await?,
                db: sql,
                individual,
                seed: *identity_seed,
                kek: Kek::new(1, kek),
            }),
            config,
        )
        .await;
        let served = async {
            hive.register_individual(individual).await?;
            realms.register_all(&hive).await?;
            Res::Ok(hive.serve(individual).await?)
        }
        .await;
        let serving = match served {
            Ok(serving) => Arc::new(serving),
            Err(error) => {
                // The hive's loops run from `open` until `shutdown`, and hold the database.
                hive.shutdown().await;
                return Err(error);
            }
        };
        let realm_servings = crate::realm_serving::RealmServing::new(Arc::clone(&hive));
        Ok(Self {
            hive,
            acting: Acting::node(individual),
            serving,
            realm_servings,
        })
    }

    /// Stops the serving node and then the hive. Both panic naming the references left when
    /// something still holds them: the network attachment stops before this, and everything else
    /// that holds the hive (the node's own handles) must have been dropped.
    pub(crate) async fn stop(self) {
        let Self {
            hive,
            serving,
            acting,
            realm_servings,
        } = self;
        // the realms bound to the acting individual hold the hive
        acting.unbind();
        Arc::into_inner(serving)
            .expect("the network attachment stopped before the serving node")
            .shutdown()
            .await;
        realm_servings.shutdown().await;
        hive.shutdown().await;
    }
}
