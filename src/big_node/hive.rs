//! The node's hive: one [`BigHive`] over the node's own SQLite database, serving the node's one
//! individual.
//!
//! The hive keeps its tables in `Config::sql` beside the authority's, blobs' and cabinet's, so a
//! node has one database. Its key-encryption key (the key that wraps the data-encryption keys of
//! the individual's secret columns) lives in the node's secret store under the node's id, like
//! the authority's wrapping key, so [`crate::delete_secrets`] removes it with the node.
//!
//! # Identity
//!
//! Today a node has exactly one individual, and its seed is the authority's node key
//! ([`big_cabinet::authority::AuthorityService::node_seed`]): the keyhive individual, the subduction
//! handshake signer and the key that issues attribution certificates are the same 32 bytes. A
//! change's Automerge actor names its author (`big_cabinet::doc::actor_base`), and a verifier takes
//! the expected issuer of the attribution certificates a datum carries from that actor, so an
//! individual that is not the node key has every datum it writes rejected (`attribution issuer
//! does not match the expected issuer`). The node id ([`crate::node_id`]) only names the node
//! locally (secrets, logs); it is not the individual. [`Acting`] is the seam that later
//! picks the individual per document (the drawer is the realm; ADR 073).

use std::sync::Arc;

use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use big_hive::BigHive;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_sqlite::Kek;
use secrets_rs::SecretStore;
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
        assert_eq!(who, self.individual, "a node holds one individual's seed");
        futures::future::ready(Ok(Seed::new(self.seed))).boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        assert_eq!(who, self.individual, "a node holds one individual's keys");
        futures::future::ready(Ok(self.kek.clone())).boxed()
    }
}

/// The running hive and the node's individual's serving node.
pub(crate) struct NodeHive {
    pub hive: Arc<Hive>,
    pub acting: Acting,
    /// Shared with the network attachment, which holds its clone until it stops; `stop` takes
    /// the last one.
    pub serving: Arc<ServingNode<Database>>,
}

impl NodeHive {
    /// Opens the hive over `sql`, registers the individual whose seed is `node_seed` and serves it.
    pub(crate) async fn boot(
        mut config: big_hive::Config,
        node_seed: &[u8; 32],
        node_id: &str,
        secrets: &SecretStore,
        sql: Database,
    ) -> Res<Self> {
        for (table, migrations) in BigHive::<Database>::migrations() {
            sql.apply_migrations(table, migrations).await?;
        }
        let individual = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(node_seed).verifying_key(),
        )
        .expect("an ed25519 key is a valid individual");
        let kek: [u8; 32] = secrets
            .get_or_create_secret(KEK_SERVICE, &kek_name(node_id), 32)
            .await?
            .as_slice()
            .try_into()
            .map_err(|_| utils_rs::prelude::eyre::eyre!("the hive's key-encryption key is not 32 bytes"))?;
        config.actor_base = Some(big_cabinet::doc::actor_base());
        let hive = BigHive::open(
            Arc::new(NodeEmbedder {
                db: sql,
                individual,
                seed: *node_seed,
                kek: Kek::new(1, kek),
            }),
            config,
        )
        .await;
        hive.register_individual(individual).await?;
        let serving = Arc::new(hive.serve(individual).await?);
        Ok(Self {
            hive,
            acting: Acting::node(individual),
            serving,
        })
    }

    /// Stops the serving node and then the hive. Both panic naming the references left when
    /// something still holds them: the network attachment stops before this, and everything else
    /// that holds the hive (the node's own handles) must have been dropped.
    pub(crate) async fn stop(self) {
        let Self { hive, serving, .. } = self;
        Arc::into_inner(serving)
            .expect("the network attachment stopped before the serving node")
            .shutdown()
            .await;
        hive.shutdown().await;
    }
}
