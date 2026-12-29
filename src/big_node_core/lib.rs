#![recursion_limit = "256"]

use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use big_blobs::BlobService;
use big_cabinet::Authority;
use big_cabinet::DocAccess;
use big_cabinet::DocsConfig;
use big_cabinet::DocsRepo;
use big_cabinet::SchemaRepo;
use big_cabinet::hive::Acting;
use big_cabinet::index::Indexes;
use big_cabinet::keyline_drawers::host_service::Drawers;
use big_cabinet::keyline_drawers::placement::Placement;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::OpenedActor;
use big_cabinet_core::authority::RetractCapability;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cartridges::Cartridges;
use big_cartridges::CartridgesConfig;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::protocol::CartridgesScope;
use big_cartridges_core::protocol::MintCartridgesCapability;
use big_dispatch::Dispatch;
use big_dispatch::DispatchConfig;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::MintDispatchCapability;
pub use big_dispatch_core::node::AnchorshipEntry;
pub use big_dispatch_core::node::Anchorships;
pub use big_dispatch_core::node::DefaultMotherInfo;
pub use big_dispatch_core::node::GET_ANCHORSHIP;
pub use big_dispatch_core::node::GET_NODE_INFO;
pub use big_dispatch_core::node::GetAnchorship;
pub use big_dispatch_core::node::GetAnchorshipOutput;
pub use big_dispatch_core::node::GetNodeInfo;
pub use big_dispatch_core::node::LIST_ANCHORSHIPS;
pub use big_dispatch_core::node::ListAnchorships;
pub use big_dispatch_core::node::NodeInfo;
pub use big_dispatch_core::node::NodeInfoError;
pub use big_dispatch_core::node::PeerConnectionInfo;
pub use big_dispatch_core::node::PeersInfo;
pub use big_dispatch_core::node::REQUEST_ANCHORING;
pub use big_dispatch_core::node::RealmInfo;
pub use big_dispatch_core::node::RequestAnchoringCall;
use big_dispatch_router::ServiceProvider;
use big_hive::ServingNode;
use big_nodule::Nodules;
use big_nodule::NodulesConfig;
use big_nodule_exec::executor::NoduleExecutor;
use futures::FutureExt;
use secret_utils_rs::SecretStore;
use service_utils_rs::RequestContext;
use sqlite_rs::Database;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

pub mod anchoring;
mod blob_boot;
pub mod core_cartridge;
#[cfg(any(test, feature = "test-support"))]
mod fixture;
mod hive;
mod info;
mod invite_net;
pub mod peers;
mod realm_serving;

/// What a nodule executor's factory returns: the executor and the token that stops it.
pub type HostedExecutor = (Arc<dyn NoduleExecutor>, service_utils_rs::StopToken);

/// What a node hands the factory of its nodule executor: the services the executor reaches.
pub struct ExecutorDeps {
    /// Where an executor that runs handler bytes reads them.
    pub blobs: Arc<BlobService>,
    /// How a handler's outgoing calls enter dispatch (see `big_nodule_exec::egress`).
    pub dispatch: service_client_core_rs::transport::Client<DispatchProtocol>,
    /// The node's own core cartridge, whose nodule (the micros runtime) every node hosts. An
    /// executor standing in for the wasm one for authors' nodules must still serve this one.
    pub core_cartridge: CartridgeId,
    /// The client this node performs a handler's `#net` requests with (see
    /// `big_nodule_exec::egress::NetPlatform`).
    pub net_platform: big_nodule_exec::egress::NetPlatform,
}

impl ExecutorDeps {
    fn of(
        blobs: &Arc<BlobService>,
        dispatch: &service_client_core_rs::transport::Client<DispatchProtocol>,
        core_cartridge: CartridgeId,
        net_platform: big_nodule_exec::egress::NetPlatform,
    ) -> Self {
        Self {
            blobs: Arc::clone(blobs),
            dispatch: dispatch.clone(),
            core_cartridge,
            net_platform,
        }
    }
}

/// What a composition (the native node, the browser node) supplies where the core cannot decide.
/// Each method is called once, in boot order.
#[async_trait::async_trait]
pub trait NodeComposition: Send {
    /// The client this node performs a nodule's `#net` requests with: a native node dials
    /// addresses itself, a browser node has nothing but the page's `fetch`. It is a value and
    /// not a `cfg(target_arch)`, because what performs a request is the composition's choice and
    /// not the target the node happens to be compiled for.
    fn net_platform(&self) -> big_nodule_exec::egress::NetPlatform;

    /// The blob store, built before the blob service boots. The blob service keeps its state in
    /// the node's database, which is the hive's: its parts are a namespace of the hive's part
    /// store, and a peer's read of one is judged against the blob service's tables in the same
    /// snapshot. The state must not outlive the bytes: a composition whose store is lost on
    /// restart gives the node a database that is lost with it.
    async fn boot_blobs(&mut self) -> Res<BlobsBackend>;

    /// The executor that hosts the nodules' handlers, built once the services it calls exist.
    async fn executor(&mut self, deps: ExecutorDeps) -> Res<HostedExecutor>;
}

/// What [`NodeComposition::boot_blobs`] returns.
pub struct BlobsBackend {
    /// The blob store.
    pub storage: big_blobs::Storage,
    /// How long an upload nothing references keeps its bytes; `None` is
    /// [`big_blobs::service::DEFAULT_UPLOAD_HOLD_GRACE`].
    pub upload_hold_grace: Option<std::time::Duration>,
}

/// What a node is configured with. Every storage resource in it is a binding the composition
/// root already opened (ADR 033 section 8): no service opens a path, so the node's place on disk,
/// in memory or in a shared pool is decided by whoever builds this value.
///
/// Two nodes may be handed the same `SqliteRuntime` (it is a pool of workers). `sql` is not
/// scoped (the hive's tables are in it), so each node needs a database of its own.
pub struct Config {
    /// The node identity seed, the node's one identity: the node id, its keyhive individual, its
    /// subduction signer and the issuer of its attribution certificates (the authority's node key) are
    /// this one key. The Iroh endpoint has a key of its own.  A database that holds another node key
    /// refuses to boot.
    pub identity_seed: [u8; 32],
    /// The hive's tuning. The node sets `actor_base` itself.
    pub hive: big_hive::Config,
    /// The node's own database: authority, blobs, cabinet, indexes, cartridges and nodules. One per
    /// node.
    pub sql: Database,
    pub schemas: Arc<SchemaRepo>,
    /// The node's secret store. Every entry a node keeps in it is named by the node's id
    /// ([`node_id`]), so several nodes on one machine share the platform keyring without sharing
    /// a key, and [`delete_secrets`] removes exactly one node's entries.
    pub secrets: Arc<SecretStore>,
    pub index_concurrency: NonZeroUsize,
    /// The network attachment: the Iroh endpoint and the peers service. `None` is a
    /// complete node that talks to no other node. The endpoint has a key of its own, kept in the
    /// node's secrets (see [`peers`]).
    pub peers: Option<peers::PeersConfig>,
    /// The dev takeover hook (`dev.allow_slot_takeover` in `node.json`, ADR 045 §5): whether the
    /// nodule service lets a dev build run as an installed cartridge, with its data and grants.
    /// Fixed at boot, so no nodule or runtime call can turn it on.
    pub allow_slot_takeover: bool,
    /// The micros nodule's wasm component: the core cartridge's payload, which the composition
    /// supplies (the native node embeds the one its build script builds), so this crate has no
    /// build step. It is put into the blob store on every boot.
    pub core_component: Arc<[u8]>,
}

/// A node's id: the public half of its identity seed in lowercase hex, which is its keyhive
/// individual (the id of a peer it dials or is dialed by). It is derivable before
/// the node boots, which is what lets a host name per-node resources (keyring entries, the
/// Unix socket) without opening the node.
pub fn node_id(identity_seed: &[u8; 32]) -> String {
    data_encoding::HEXLOWER.encode(
        iroh::SecretKey::from_bytes(identity_seed)
            .public()
            .as_bytes(),
    )
}

/// The keyring service holding a node's identity seed. It is the node's own, apart from the
/// services of the parts it hosts (`big_cabinet.authority` keeps the wrapping key).
const IDENTITY_SERVICE: &str = "big_node.identity";

fn identity_key_name(node_id: &str) -> String {
    format!("seed.{node_id}")
}

/// A node's identity seed in the keyring, filed under the node id derived from it. The seed is
/// created once at init and never regenerated; [`delete_secrets`] removes it with the node's
/// other entries.
pub struct IdentityKeyring<'a>(pub &'a SecretStore);

impl IdentityKeyring<'_> {
    /// Stores `identity_seed`. Storing the seed already there changes nothing.
    pub async fn store(&self, identity_seed: &[u8; 32]) -> Res<()> {
        self.0
            .set_secret(
                IDENTITY_SERVICE,
                &identity_key_name(&node_id(identity_seed)),
                identity_seed,
            )
            .await?;
        Ok(())
    }

    /// Loads the seed of the node `node_id`; an error when the keyring has none or it is damaged.
    pub async fn load(&self, node_id: &str) -> Res<[u8; 32]> {
        let seed = self
            .0
            .get_secret(IDENTITY_SERVICE, &identity_key_name(node_id))
            .await?
            .ok_or_else(|| {
                eyre::eyre!("the identity key of node {node_id} is not in the keyring")
            })?;
        seed.try_into()
            .map_err(|_| eyre::eyre!("the identity key of node {node_id} is not 32 bytes"))
    }
}

/// Removes every keyring entry the node with `identity_seed` keeps in `secrets`, for tearing a
/// node down for good: its actor keys can no longer be opened afterwards. The list of entries
/// lives here, next to [`Config::secrets`], so a service that starts keeping one is added once.
/// `sql` is the node's database when it has one: the realm proxies' keys (a seed and a
/// key-encryption key per individual per drawer) are named by the realm index in it. A node that
/// never booted has none (`None`). Returns how many entries existed and were removed.
pub async fn delete_secrets(
    secrets: &SecretStore,
    identity_seed: &[u8; 32],
    sql: Option<&Database>,
) -> Res<usize> {
    let node_id = node_id(identity_seed);
    let realms = match sql {
        Some(sql) => {
            big_cabinet::keyline_drawers::realm::Realms::delete_all(sql, secrets, &node_id).await?
        }
        None => 0,
    };
    let removed = [
        secrets
            .delete_secret(IDENTITY_SERVICE, &identity_key_name(&node_id))
            .await?,
        big_cabinet::authority::delete_wrapping_key(secrets, &node_id).await?,
        secrets
            .delete_secret(
                peers::ENDPOINT_KEY_SERVICE,
                &peers::endpoint_key_name(&node_id),
            )
            .await?,
        secrets
            .delete_secret(hive::KEK_SERVICE, &hive::kek_name(&node_id))
            .await?,
    ];
    Ok(realms + removed.into_iter().filter(|removed| *removed).count())
}

/// The node's booted services: everything [`CoreNode::boot`] assembles. A composition wraps it with
/// its own attachments (the native node adds listeners).
pub struct CoreNode {
    /// [`node_id`] of the config's identity seed.
    pub node_id: String,
    pub hive: Arc<big_cabinet::hive::Hive>,
    /// Which individual of `hive` acts on a document.
    pub acting: big_cabinet::hive::Acting,
    pub authority: Authority,
    pub docs_actor: OpenedActor,
    pub docs_namespace: Namespace,
    pub drawers_actor: OpenedActor,
    pub drawers_namespace: Namespace,
    pub blobs_actor: OpenedActor,
    pub blobs_namespace: Namespace,
    pub blobs: big_blobs::Blobs,
    pub blob_workers: big_blobs::workers::BlobWorkers,
    pub nodules_actor: OpenedActor,
    pub cartridges_actor: OpenedActor,
    pub dispatch_actor: OpenedActor,
    pub indexes: Arc<Indexes>,
    pub docs: DocsRepo,
    /// The drawer service on Keyline, with the acting individual's default drawer.
    pub drawers: Drawers,
    /// The default drawer of the node's own realm, the one loose docs go to. The node's own docs are
    /// in its system drawer.
    pub default_drawer: DrawerRef,
    pub dispatch: Dispatch,
    /// Hosts the nodules' handlers: the wasm executor on a production node, or whatever
    /// the composition's [`NodeComposition::executor`] built.
    pub executor: Arc<dyn NoduleExecutor>,
    pub nodules: Nodules,
    /// The cartridge registry service.
    pub cartridges: Cartridges,
    /// The core cartridge's component, put into the blob store on every boot.
    pub core_component: Arc<[u8]>,
    /// The network attachment, when the config asked for one.
    pub peers: Option<peers::Peers>,
}

/// What the config attaches to a booted node, taken before the config is consumed.
struct Attachments {
    peers: Option<peers::PeersConfig>,
    /// The key the peers service's endpoint is built from: the node's own, when it has peers.
    endpoint_key: Option<[u8; 32]>,
    /// The node's serving node, which the peers service serves on its endpoint.
    serving: Arc<ServingNode<Database>>,
    /// The node's realm devices, served on the same endpoint.
    realm_servings: Arc<realm_serving::RealmServing>,
    /// Invite transport handle bound to `peers` once attached.
    invite_net: Arc<invite_net::PeersInviteNetwork>,
}

impl CoreNode {
    /// This node's keyhive contact card: what another node must receive before it can dial or
    /// grant this one. Out of band today.
    /// The contact card of this node's realm device in `drawer`, which names the realm to a peer: what a
    /// peer takes to run keyhive rounds with it and to dial it (it travels with the admission).
    pub async fn realm_card(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> Res<keyhive_core::contact_card::ContactCard> {
        Ok(self.drawers.drawers.realm_card(drawer).await?)
    }

    /// [`CoreNode::realm_card`] in lowercase base32, matching
    /// [`PreparedAdmission::card`](big_cabinet_core::drawer::service::PreparedAdmission::card).
    pub async fn realm_card_base32(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> Res<String> {
        Ok(peers::encode_contact_card(&self.realm_card(drawer).await?))
    }

    /// Introduces a peer's base32-encoded realm contact card to every individual of this node.
    pub async fn introduce_realm_base32(&self, card: &str) -> Res<()> {
        let peers = self
            .peers
            .as_ref()
            .ok_or_else(|| eyre::eyre!("the node has no peers attachment"))?;
        peers
            .introduce_realm(peers::decode_contact_card(card)?)
            .await
    }

    /// Welcomes the realm group `prepared` established on `peer_ticket` into `drawer`, introduces
    /// its realm device card, and dials that realm device from this node's realm device in
    /// `drawer`.
    pub async fn welcome_prepared_realm(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
        peer_ticket: &str,
        prepared: &big_cabinet_core::drawer::service::PreparedAdmission,
    ) -> Res<()> {
        use utils_rs::prelude::eyre::WrapErr as _;
        let peers = self
            .peers
            .as_ref()
            .ok_or_else(|| eyre::eyre!("the node has no peers attachment"))?;
        let ticket = peers::parse_ticket(peer_ticket)?;
        let member_card = peers::decode_contact_card(&prepared.card)?;
        let proof = prepared
            .proof
            .iter()
            .map(|event| {
                data_encoding::BASE32_NOPAD
                    .decode(event.to_uppercase().as_bytes())
                    .wrap_err("the group proof event is not base32")
            })
            .collect::<Res<Vec<_>>>()?;
        self.welcome_group(&prepared.group, &member_card, &proof)
            .await?;
        peers.introduce_realm(member_card.clone()).await?;
        let device = self.drawers.drawers.realm(drawer).await?.device;
        peers
            .connect_realm(ticket.addr, device, member_card)
            .await?;
        Ok(())
    }

    /// Take in the proof an invitee handed over with its prepared admission (the signed keyhive events
    /// that establish its group), for every individual of this node: the group is a stranger to their
    /// keyhives until then, and an admission of it would be refused. The proof is a remote node's, so
    /// only the establishment of `group` is taken, with the device whose realm card (`device`) this node
    /// received as a member of it, and a proof of anything else is refused whole.
    pub async fn welcome_group(
        &self,
        group: &big_cabinet_core::drawer::GroupKey,
        device: &keyhive_core::contact_card::ContactCard,
        proof: &[Vec<u8>],
    ) -> Res<()> {
        let group =
            keyhive_crypto::identifier::Identifier::from_bytes(group.0).expect("a group is a key");
        let device = keyhive_crypto::identifier::Identifier::from(device.id());
        for who in self.hive.individuals() {
            self.hive
                .welcome_keyhive_events(who, group, device, proof)
                .await?;
        }
        Ok(())
    }

    /// The node's identity individual's contact card (see [`big_cabinet::hive::Acting::identity`]).
    pub async fn contact_card(&self) -> keyhive_core::contact_card::ContactCard {
        self.hive
            .local_keyhive_contact_card(self.acting.identity())
            .await
    }

    /// Takes another node's contact card, which lets this node run a keyhive round with it.
    pub async fn receive_contact_card(
        &self,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Res<()> {
        // every local individual takes the card: the node's individuals are perfectly connected, and
        // any of them (a realm's steward or device, not only the identity individual) may be the one
        // that admits or syncs with the card's owner
        for who in self.hive.individuals() {
            self.hive.receive_keyhive_contact_card(who, card).await?;
        }
        Ok(())
    }

    /// Starts the attachments the config asks for and registers the late built-in providers
    /// ([`CoreNode::register_late_built_ins`]). They come last in boot, so they stop first: nothing is served or dialed from a node whose services
    /// are coming down. Each is pushed as soon as it runs, so a later one failing to start still
    /// stops the earlier ones.
    async fn attach(&mut self, attachments: Attachments, stop: &mut StopToken) -> Res<()> {
        // The peers service is attached before the late built-ins are registered because the
        // node info provider holds its handle. Stop order is the reverse of this: the listeners
        // go first (nothing is served from a node coming down), then the late built-ins are
        // unbound (so no call reaches the peers handle), then the peers service.
        if let Some(config) = attachments.peers {
            let peers = attach_peers(
                self,
                config,
                attachments
                    .endpoint_key
                    .expect("a node with peers config has an endpoint key"),
                &attachments.serving,
                &attachments.realm_servings,
                stop,
            )
            .await?;
            attachments.invite_net.attach(peers.clone());
            self.peers = Some(peers);
        }
        let default_drawer = self.drawers.node_default_drawer().await?;
        stop.stages
            .push(self.register_late_built_ins(default_drawer));
        Ok(())
    }

    /// Boots the node's services over what `composition` supplies: the blob backend, and the
    /// executor that hosts the nodules' handlers, which goes through the same install, enable
    /// and grant flow whatever it is (a test harness supplies its own). The executor is built once
    /// the services it calls exist, and the stop token it returns is stopped between the nodule
    /// service that calls it and the services it calls.
    pub async fn boot(
        config: Config,
        mut composition: impl NodeComposition,
    ) -> Res<(Self, StopToken)> {
        let mut stop = StopToken::default();
        // Boxed: booting every service inline makes this future large enough (in debug builds); a caller awaiting it, such as a test that reboots a node, overflows its stack.

        let boot: Res<Self> = Box::pin(async {
            let schemas = Arc::new(config.schemas.with_groups(schema_groups())?);
            let node_id = node_id(&config.identity_seed);
            let core_component = Arc::clone(&config.core_component);
            tracing::debug!("boot: authority");
            let authority = boot_authority(&config, &node_id, &mut stop).await?;
            tracing::debug!("boot: actors");
            let actors = open_node_actors(&authority).await?;
            tracing::debug!("boot: blobs backend");
            let backend = composition.boot_blobs().await?;
            let cabinet = boot_cabinet(
                &config,
                &node_id,
                &authority,
                &schemas,
                backend,
                (&actors.docs, &actors.blobs),
                (actors.docs_ns, actors.drawers_ns, actors.blobs_ns),
                &mut stop,
            )
            .await?;
            tracing::debug!("boot: dispatch");
            let (dispatch, dispatch_authorities) = boot_dispatch(
                &authority,
                actors.nodules.actor.actor_id,
                actors.dispatch_ns,
                &mut stop,
            )
            .await?;
            tracing::debug!("boot: consumers");
            let (cartridges, executor, nodules) = boot_consumers(
                &authority,
                &cabinet.docs,
                &cabinet.drawers,
                &cabinet.blobs,
                &dispatch,
                dispatch_authorities,
                &mut composition,
                (&actors.nodules, &actors.cartridges),
                (actors.nodules_ns, actors.cartridges_ns),
                schemas,
                config.allow_slot_takeover,
                config.sql,
                &mut stop,
            )
            .await?;
            let default_drawer = cabinet.drawers.node_default_drawer().await?;
            let attachments = cabinet.attachments;
            let mut node = Self {
                node_id,
                hive: cabinet.hive,
                acting: cabinet.acting,
                default_drawer,
                authority,
                docs_actor: actors.docs,
                docs_namespace: actors.docs_ns,
                drawers_actor: actors.drawers,
                drawers_namespace: actors.drawers_ns,
                blobs_actor: actors.blobs,
                blobs_namespace: actors.blobs_ns,
                blobs: cabinet.blobs,
                blob_workers: cabinet.blob_workers,
                nodules_actor: actors.nodules,
                cartridges_actor: actors.cartridges,
                dispatch_actor: actors.dispatch,
                indexes: cabinet.indexes,
                docs: cabinet.docs,
                drawers: cabinet.drawers,
                dispatch,
                executor,
                nodules,
                cartridges,
                core_component,
                peers: None,
            };
            tracing::debug!("boot: core cartridge");
            node.ensure_core_cartridge().await?;
            node.attach(attachments, &mut stop).await?;
            Ok(node)
        })
        .await;
        match boot {
            Ok(node) => Ok((node, stop)),
            Err(error) => match stop.stop().await {
                Ok(()) => Err(error),
                Err(shutdown) => Err(error.wrap_err(format!("boot cleanup failed: {shutdown:#}"))),
            },
        }
    }

    /// Registers the built-in providers that cannot exist before the node is assembled: the
    /// nodule service (whose client boots after dispatch and its consumers) and the node info
    /// provider (which holds the peers handle, attached after the node is built). Everything else
    /// is registered earlier by [`register_built_ins`], before the nodule service reconciles.
    ///
    /// These two stay late on purpose, and a nodule may request their methods: the nodule service
    /// follows the router's claims (`Router::follow_claims`) and reconciles when a provider a
    /// request names registers, so a request registered against here resolves as soon as this
    /// runs. Until then it is `noProvider`: a required request holds its nodule at
    /// `ProviderMissing` for that stretch of boot, which is why the core cartridge declares these
    /// optional.
    ///
    /// Like the early ones, they are unbound first on stop (the returned stage runs before any
    /// service stops) to break the router-to-client cycle and to stop routing to services about
    /// to go away. The stage retires the claims signal before it unbinds, so the nodule service,
    /// which is still running then, does not reconcile against claims being withdrawn.
    fn register_late_built_ins(&self, default_drawer: DrawerRef) -> Stage {
        let provider = ServiceProvider::default().serve(&self.nodules.client);
        provider.register(&self.dispatch.router, "builtin:nodules");
        // The node's own facts are not a hosted service: there is no client behind them, only
        // the node id and the peers handle, so the provider is registered directly.
        info::register(
            &self.dispatch.router,
            "builtin:node",
            self.node_id.clone(),
            default_drawer,
            Arc::clone(&self.drawers.drawers),
            self.peers.clone(),
        );
        Stage::BuiltIns {
            router: Arc::clone(&self.dispatch.router),
            provider_ids: vec!["builtin:nodules", "builtin:node"],
        }
    }
}

/// Registers the node's own services that exist before the nodule service boots in dispatch's
/// router as built-in providers, under the NSIDs their operations declare. They are reached
/// through the same clients the composition root wired them with, and keep checking the
/// `Authorization` in each request themselves: dispatch admits the caller to the NSID, it does
/// not vouch for the call.
///
/// A provider holds its service's client and the nodule service holds the router, so the
/// registrations are unbound on stop (the returned stage) after the nodule service stops and
/// before the services behind them stop, to break that cycle and to stop routing to services about
/// to go away.
fn register_built_ins(
    dispatch: &Dispatch,
    authority: &Authority,
    docs: &DocsRepo,
    drawers: &Drawers,
    blobs: &big_blobs::Blobs,
    cartridges: &Cartridges,
) -> Stage {
    let built_ins = [
        (
            "builtin:authority",
            ServiceProvider::default().serve(&authority.client),
        ),
        (
            "builtin:docs",
            ServiceProvider::default().serve(&docs.client),
        ),
        (
            "builtin:drawers",
            ServiceProvider::default().serve(&drawers.client),
        ),
        (
            "builtin:blobs",
            ServiceProvider::default().serve(&blobs.client),
        ),
        (
            "builtin:cartridges",
            ServiceProvider::default().serve(&cartridges.client),
        ),
        // Dispatch's own mint, so a nodule that holds a dispatch handle for the purpose (the
        // core nodule's, minted at the `micros` delegator's scope) mints a narrower one for a
        // micro's actor. Its `invoke` is how a call enters dispatch, not an operation behind it.
        (
            "builtin:dispatch",
            ServiceProvider::default()
                .serve(&dispatch.client)
                .except(<big_dispatch_core::Invoke as method_core::Method>::XRPC.nsid),
        ),
    ];
    let mut provider_ids = Vec::with_capacity(built_ins.len());
    for (provider_id, provider) in built_ins {
        provider.register(&dispatch.router, provider_id);
        provider_ids.push(provider_id);
    }
    Stage::BuiltIns {
        router: Arc::clone(&dispatch.router),
        provider_ids,
    }
}

/// Boots the authority, whose wrapping key lives in the keyring under the node's id, and stages
/// its stop.
async fn boot_authority(config: &Config, node_id: &str, stop: &mut StopToken) -> Res<Authority> {
    let (authority, authority_stop) = big_cabinet::authority::boot(
        &config.secrets,
        node_id,
        config.identity_seed,
        config.sql.clone(),
    )
    .await?;
    stop.stages.push(Stage::Service(authority_stop));
    Ok(authority)
}

struct NodeActors {
    docs: OpenedActor,
    docs_ns: Namespace,
    drawers: OpenedActor,
    drawers_ns: Namespace,
    nodules: OpenedActor,
    nodules_ns: Namespace,
    cartridges: OpenedActor,
    cartridges_ns: Namespace,
    dispatch: OpenedActor,
    dispatch_ns: Namespace,
    blobs: OpenedActor,
    blobs_ns: Namespace,
}

async fn open_node_actors(authority: &Authority) -> Res<NodeActors> {
    let (docs, docs_ns) = open_actor(authority, "documents").await?;
    let (drawers, drawers_ns) = open_actor(authority, "drawers").await?;
    let (nodules, nodules_ns) = open_actor(authority, "nodules").await?;
    let (cartridges, cartridges_ns) = open_actor(authority, "cartridges").await?;
    let (dispatch, dispatch_ns) = open_actor(authority, "dispatch").await?;
    let (blobs, blobs_ns) = open_actor(authority, "blobs").await?;
    Ok(NodeActors {
        docs,
        docs_ns,
        drawers,
        drawers_ns,
        nodules,
        nodules_ns,
        cartridges,
        cartridges_ns,
        dispatch,
        dispatch_ns,
        blobs,
        blobs_ns,
    })
}

struct CabinetBoot {
    hive: Arc<big_cabinet::hive::Hive>,
    acting: Acting,
    attachments: Attachments,
    blobs: big_blobs::Blobs,
    indexes: Arc<Indexes>,
    drawers: Drawers,
    docs: DocsRepo,
    blob_workers: big_blobs::workers::BlobWorkers,
}

#[expect(
    clippy::too_many_arguments,
    reason = "boot wiring of hive, cabinet, and blob subsystems"
)]
async fn boot_cabinet(
    config: &Config,
    node_id: &str,
    authority: &Authority,
    schemas: &Arc<SchemaRepo>,
    backend: BlobsBackend,
    (docs_actor, blobs_actor): (&OpenedActor, &OpenedActor),
    (docs_namespace, drawers_namespace, blobs_namespace): (Namespace, Namespace, Namespace),
    stop: &mut StopToken,
) -> Res<CabinetBoot> {
    // Read before the hive opens: a failure between that and its stage would leave it running.
    let endpoint_key = match config.peers {
        Some(_) => Some(peers::endpoint_key(&config.secrets, node_id).await?),
        None => None,
    };
    tracing::debug!("boot: hive");
    let node_hive = hive::NodeHive::boot(
        config.hive.clone(),
        &config.identity_seed,
        node_id,
        &config.secrets,
        config.sql.clone(),
    )
    .await?;
    let hive = Arc::clone(&node_hive.hive);
    let acting = node_hive.acting.clone();
    let invite_net = invite_net::PeersInviteNetwork::new();
    let attachments = Attachments {
        peers: config.peers.clone(),
        endpoint_key,
        serving: Arc::clone(&node_hive.serving),
        realm_servings: Arc::clone(&node_hive.realm_servings),
        invite_net: Arc::clone(&invite_net),
    };
    stop.stages.push(Stage::Hive(node_hive));
    tracing::debug!("boot: blobs");
    let (blobs, blobs_stop) = big_blobs::boot(big_blobs::Config {
        upload_hold_grace: backend.upload_hold_grace,
        storage: backend.storage,
        sql: config.sql.clone(),
        authority: authority.client.clone(),
        namespace: blobs_namespace,
    })
    .await?;
    stop.stages.push(Stage::Service(blobs_stop));
    tracing::debug!("boot: indexes");
    let (indexes, index_stop) = Indexes::boot(
        Arc::clone(&hive),
        Arc::clone(schemas),
        config.sql.clone(),
        config.index_concurrency,
    )
    .await?;
    stop.stages.push(Stage::Indexes(index_stop));
    tracing::debug!("boot: drawers");
    let (drawers, drawers_stop) = big_cabinet::keyline_drawers::host_service::boot_host(
        big_cabinet::keyline_drawers::host_service::DrawersConfig {
            hive: Arc::clone(&hive),
            db: config.sql.clone(),
            secrets: Arc::clone(&config.secrets),
            node: node_id.to_owned(),
            authority: authority.client.clone(),
            namespace: drawers_namespace,
            index: Arc::clone(&indexes.datum_set),
            invite_net,
        },
    )
    .await?;
    stop.stages.push(Stage::Service(drawers_stop));
    acting.bind(Arc::clone(&drawers.drawers) as Arc<dyn big_cabinet::hive::DocRealms>);
    drawers
        .drawers
        .observe_realms(Arc::clone(&attachments.realm_servings)
            as Arc<dyn big_cabinet::keyline_drawers::host::RealmObserver>)
        .await?;
    tracing::debug!("boot: docs");
    let (docs, docs_stop) = big_cabinet::doc::prepare(DocsConfig {
        hive: Arc::clone(&hive),
        acting: acting.clone(),
        schema_repo: Arc::clone(schemas),
        authority: authority.client.clone(),
        issuer: docs_actor.capability,
        namespace: docs_namespace,
        access: Arc::new(big_cabinet::keyline_drawers::access::KeylineAccess::new(
            Arc::clone(&hive),
            acting.clone(),
            Arc::clone(&drawers.drawers),
        )) as Arc<dyn DocAccess>,
        sql: config.sql.clone(),
        datum_set: Some(Arc::clone(&indexes.datum_set)),
        datum_ref: Some(Arc::clone(&indexes.datum_ref)),
    })
    .await?;
    stop.stages.push(Stage::Service(docs_stop));
    tracing::debug!("boot: recover");
    docs.recover().await?;
    spawn_drawer_follower(&drawers, &hive, stop);
    tracing::debug!("boot: blob workers");
    let blob_workers = blob_boot::boot(
        blob_boot::BlobBoot {
            sql: config.sql.clone(),
            hive: &hive,
            acting: acting.clone(),
            blobs: &blobs,
            docs: &docs,
            drawers: &drawers,
            indexes: &indexes,
            signer: blobs_actor.capability,
        },
        stop,
    )
    .await?;
    Ok(CabinetBoot {
        hive,
        acting,
        attachments,
        blobs,
        indexes,
        drawers,
        docs,
        blob_workers,
    })
}

fn spawn_drawer_follower(
    drawers: &Drawers,
    hive: &Arc<big_cabinet::hive::Hive>,
    stop: &mut StopToken,
) {
    let (follow_stop, follow_tasks) = service_utils_rs::StopToken::new();
    let cancel = follow_tasks.clone();
    let (follow_drawers, follow_hive) = (Arc::clone(&drawers.drawers), Arc::clone(hive));
    follow_tasks
        .spawn(async move {
            big_cabinet::keyline_drawers::follow::follow(
                follow_drawers,
                follow_hive,
                cancel.cancelled(),
            )
            .await
            .unwrap()
        })
        .expect("a fresh stop token accepts tasks");
    stop.stages.push(Stage::Service(follow_stop));
}

/// Boots the cartridge registry and the nodule service, the two consumers of the acting
/// individual's system drawer (ADR 073): the registry's documents, the node's config document and
/// each cartridge's config document are owned docs in it, and a drawer grant to a cartridge is a
/// recorded policy plus handle scopes, so no actor is made a member of anything.
///
/// The order is the reverse of what stops: the registry boots first (after the blob workers); then
/// the built-in providers ([`register_built_ins`]) are in dispatch's router before the nodule
/// service boots, because its Boot reconcile resolves every nodule's requests against what the
/// router claims (pushed before the executor and nodule stages, so shutdown unbinds them only after
/// the nodule service, their consumer, has stopped); then the executor (`host`), which the nodule
/// service calls and so stops after it; then the nodule service.
#[expect(
    clippy::too_many_arguments,
    reason = "boot wiring of already-built services"
)]
async fn boot_consumers(
    authority: &Authority,
    docs: &DocsRepo,
    drawers: &Drawers,
    blobs: &big_blobs::Blobs,
    dispatch: &Dispatch,
    (dispatch_authority, micros_actor, micros_dispatch_authority): (CapId, OpenedActor, CapId),
    composition: &mut impl NodeComposition,
    (nodules_actor, cartridges_actor): (&OpenedActor, &OpenedActor),
    (nodules_namespace, cartridges_namespace): (Namespace, Namespace),
    schemas: Arc<SchemaRepo>,
    allow_slot_takeover: bool,
    sql: Database,
    stop: &mut StopToken,
) -> Res<(Cartridges, Arc<dyn NoduleExecutor>, Nodules)> {
    let placement = Placement::system(Arc::clone(&drawers.drawers)).await?;
    let (cartridges, cartridges_stop) = big_cartridges::boot(CartridgesConfig {
        authority: authority.client.clone(),
        docs: docs.client.clone(),
        placement: placement.clone(),
        actor: cartridges_actor.clone(),
        namespace: cartridges_namespace,
        blobs: Arc::clone(&blobs.service),
        node_key: big_cartridges::NodeKey {
            public_key: authority.service.node_public_key(),
            sign: Arc::new({
                let service = Arc::clone(&authority.service);
                // The registry hands over its whole signing message; the authority re-binds the
                // cartridge domain itself, so this closure cannot sign anything outside that domain.
                move |message: &[u8]| {
                    let payload = message
                        .strip_prefix(big_cartridges_core::signature::SIGNING_DOMAIN)
                        .expect("the registry only signs cartridge signing messages");
                    service.sign_as_node(big_cartridges_core::signature::SIGNING_DOMAIN, payload)
                }
            }),
        },
        sql: sql.clone(),
    })
    .await?;
    stop.stages.push(Stage::Service(cartridges_stop));
    stop.stages.push(register_built_ins(
        dispatch,
        authority,
        docs,
        drawers,
        blobs,
        &cartridges,
    ));
    let net_platform = composition.net_platform();
    let (executor, executor_stop) = composition
        .executor(ExecutorDeps::of(
            &blobs.service,
            &dispatch.client,
            core_cartridge::id(&cartridges.publisher),
            net_platform,
        ))
        .await?;
    stop.stages.push(Stage::Service(executor_stop));
    // The nodule service resolves the versions its installs pin through the cartridges service,
    // presenting a read-only handle the operator introduces to it, bound to its own actor.
    let cartridges_handle = cartridges
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(authority.root).metadata(),
            MintCartridgesCapability {
                scope: CartridgesScope::default(),
                rights: Rights::USE,
                subject: Some(nodules_actor.actor.actor_id),
            },
        )
        .await?
        .capability_id;
    // The nodule service mints each routine's blobs handle for the blobs operations its permbinds
    // name (ADR 049 §6.2), so it holds, as their delegator, a handle for every operation-level
    // blobs flag. Only the operator's root capability mints a blobs handle unscoped by another, so the
    // operator introduces this one to the service's actor.
    let blobs_delegator =
        mint_blobs_delegator(blobs, authority, nodules_actor.actor.actor_id).await?;
    // The core cartridge's nodule acts as `micros`, a sibling of `nodules`, and an introduction
    // may only name a descendant of the delegator's subject. So its routine handles are minted
    // from delegators the operator introduces to `micros`, as it introduces the nodule service's
    // to `nodules` ([`boot_dispatch`] for dispatch, above for blobs): the blobs one for the
    // operation-level flags, and a docs one that reaches the documents of the default and system drawers, the
    // most a routine's docs handle can name. (A drawers handle is minted by the `micros` actor's
    // identity capability, as the nodule service's are by its own.)
    let micros_blobs_delegator =
        mint_blobs_delegator(blobs, authority, micros_actor.actor.actor_id).await?;
    let default_drawer =
        big_cabinet_core::DocId::new(drawers.node_default_drawer().await?.drawer.node().0);
    let micros_docs_delegator = docs
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(authority.root).metadata(),
            big_cabinet_core::doc::MintDocCapability {
                capability: None,
                scope: big_cabinet_core::doc::DocScope {
                    drawers: [placement.drawer_doc(), default_drawer]
                        .into_iter()
                        .map(|drawer| {
                            let reach = big_cabinet_core::doc::DrawerReach::all_kinds(
                                big_cabinet_core::drawer::DrawerAccess::Write,
                            );
                            (drawer, reach)
                        })
                        .collect(),
                    ..Default::default()
                },
                rights: Rights::USE | Rights::NARROW | Rights::DELEGATE,
                subject: Some(micros_actor.actor.actor_id),
            },
        )
        .await?
        .capability_id;
    let (nodules, nodules_stop) = big_nodule::boot(NodulesConfig {
        authority: authority.client.clone(),
        docs: docs.client.clone(),
        drawers: drawers.client.clone(),
        placement,
        actor: nodules_actor.clone(),
        actor_path: "nodules".into(),
        namespace: nodules_namespace,
        dispatch: Arc::clone(&dispatch.router),
        dispatch_client: dispatch.client.clone(),
        dispatch_authority,
        cartridges: cartridges.client.clone(),
        cartridges_authorization: Authorization {
            authority: cartridges_handle,
            signer: nodules_actor.capability,
        },
        blobs: blobs.client.clone(),
        blobs_capability: blobs_delegator,
        executor: Some(Arc::clone(&executor)),
        net_platform,
        schemas,
        allow_slot_takeover,
        core_cartridge: core_cartridge::pin(
            &cartridges.publisher,
            micros_actor,
            big_nodule::CoreDelegators {
                dispatch: micros_dispatch_authority,
                docs: micros_docs_delegator,
                blobs: micros_blobs_delegator,
            },
        ),
        sql,
        granted: cartridges.granted.clone(),
    })
    .await?;
    stop.stages.push(Stage::Service(nodules_stop));
    Ok((cartridges, executor, nodules))
}

/// The handle for every operation-level blobs flag (`put`) that the operator introduces to a
/// subsystem actor, so it can mint each routine's blobs handle from it (ADR 049 section 6.2).
/// Only the operator's root capability mints a blobs handle unscoped by another.
async fn mint_blobs_delegator(
    blobs: &big_blobs::Blobs,
    authority: &Authority,
    subject: Uuid7,
) -> Res<CapId> {
    Ok(blobs
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(authority.root).metadata(),
            big_blobs_core::MintBlobsCapability {
                capability: None,
                scope: big_blobs_core::protocol::BlobsScope {
                    put: true,
                    ..Default::default()
                },
                rights: Rights::USE | Rights::NARROW | Rights::DELEGATE,
                subject: Some(subject),
            },
        )
        .await?
        .capability_id)
}

/// The schema groups the node's own services declare: blobs, nodules and the cartridge registry.
fn schema_groups() -> impl Iterator<Item = big_cabinet::SchemaRegistrationGroup<'static>> {
    [
        big_blobs::schema::registration(),
        big_nodule::schema_group(),
    ]
    .into_iter()
    .chain(big_cartridges::schema_groups())
}

/// Starts the peers service. It is the last attachment, so it stops first: no connection is
/// served or opened from a node whose services are coming down.
async fn attach_peers(
    node: &CoreNode,
    config: peers::PeersConfig,
    identity: [u8; 32],
    serving: &Arc<ServingNode<Database>>,
    realms: &Arc<realm_serving::RealmServing>,
    stop: &mut StopToken,
) -> Res<peers::Peers> {
    let (peers, peers_stop) = peers::boot(
        peers::Node {
            hive: &node.hive,
            drawers: &node.drawers.drawers,
            serving,
            realms,
            blobs: &node.blobs,
            blob_workers: &node.blob_workers,
        },
        config,
        identity,
    )
    .await?;
    stop.stages.push(Stage::Peers(peers_stop));
    Ok(peers)
}

/// Opens the subsystem actor at `path` under the node root, and its namespace.
async fn open_actor(authority: &Authority, path: &str) -> Res<(OpenedActor, Namespace)> {
    let actor = authority
        .client
        .call(
            RequestContext::root(),
            OpenActor {
                parent: authority.root,
                path: path.into(),
                rights: Rights::all(),
            },
        )
        .await?;
    let namespace = authority
        .service
        .open_namespace(actor.actor.actor_id)
        .await?;
    Ok((actor, namespace))
}

/// The micros runtime's subsystem actor, beside `nodules` (one subsystem actor per runtime, each
/// trusted in its own subtree): the core cartridge's nodule acts as it (ADR 052 §2), so each
/// micro's actor, `micros/<cartridge>/<micro>`, is in its own subtree. No namespace: the micros
/// nodule mints through the services' own namespaces, as every nodule does.
async fn open_micros(authority: &Authority) -> Res<OpenedActor> {
    Ok(authority
        .client
        .call(
            RequestContext::root(),
            OpenActor {
                parent: authority.root,
                path: "micros".into(),
                rights: Rights::all(),
            },
        )
        .await?)
}

/// Boots dispatch first: the nodule service registers its providers in dispatch's router, so it
/// must stop first and dispatch last (reverse of construction).
///
/// Then the operator introduces the nodule service to dispatch: it mints the handle the nodule
/// service mints every nodule's own handle from, bound to `nodules_actor` (an introduction, so
/// it carries `Rights::DELEGATE`, which the nodule service needs to bind each nodule's handle
/// to that nodule), and a second one, of the same scope, bound to the `micros` actor (opened
/// here and returned with it) for the core
/// cartridge's nodule, which acts as `micros`, a sibling of `nodules`: an introduction may only
/// name a descendant of the delegator's subject, so a `nodules`-bound delegator cannot mint a
/// handle for the `micros` actor. `scope` is the most any nodule can be granted. Both are
/// retracted once the nodule service has stopped, which also kills the handles minted from them.
///
/// Returns dispatch with the two delegators and the `micros` actor they are bound to: the
/// `nodules` delegator, the actor, and its delegator.
///
/// The retraction only matters within a live process: the authority's capability ledger is in
/// memory and starts empty every boot, so after a crash nothing of the previous boot's authority
/// survives and there is nothing to sweep.
async fn boot_dispatch(
    authority: &Authority,
    nodules_actor: Uuid7,
    namespace: Namespace,
    stop: &mut StopToken,
) -> Res<(Dispatch, (CapId, OpenedActor, CapId))> {
    let micros_actor = open_micros(authority).await?;
    let (dispatch, dispatch_stop) = big_dispatch::boot(DispatchConfig {
        authority: authority.client.clone(),
        namespace,
    });
    stop.stages.push(Stage::Service(dispatch_stop));
    let mut delegators = Vec::with_capacity(2);
    for subject in [nodules_actor, micros_actor.actor.actor_id] {
        let capability = dispatch
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(authority.root).metadata(),
                MintDispatchCapability {
                    capability: None,
                    // Every method: a nodule's method grants are narrowed from this scope. Its
                    // privilege names every privileged built-in method, the most a handle
                    // minted from it can carry, and a handle carries a method of it only when
                    // its cartridge's grants name that method as privileged
                    // (`GrantBody::privileged`), which only the node writes, for its core
                    // cartridge, for the boot. A person's grant, however it is configured, never
                    // reaches a method that manages nodules or mints authority
                    // (`XrpcMethod::privileged`).
                    scope: DispatchScope {
                        authorities: [DispatchScope::ALL_AUTHORITIES.to_owned()].into(),
                        privileged: method_lexicon::privileged_methods(),
                        ..Default::default()
                    },
                    rights: Rights::USE | Rights::NARROW | Rights::DELEGATE,
                    subject: Some(subject),
                },
            )
            .await?
            .capability_id;
        delegators.push(capability);
    }
    let (retract, tasks) = service_utils_rs::StopToken::new();
    let cancellation = tasks.clone();
    let client = authority.client.clone();
    let retracting = delegators.clone();
    tasks
        .spawn(async move {
            cancellation.cancelled().await;
            for capability in retracting {
                client
                    .call(
                        RequestContext::root(),
                        RetractCapability {
                            via: capability,
                            capability,
                        },
                    )
                    .await
                    .expect("retracting a nodule service dispatch authority");
            }
        })
        .expect("a fresh stop token accepts tasks");
    stop.stages.push(Stage::Service(retract));
    Ok((dispatch, (delegators[0], micros_actor, delegators[1])))
}

enum Stage {
    Service(service_utils_rs::StopToken),
    Indexes(big_cabinet::index::StopToken),
    Hive(hive::NodeHive),
    /// The network attachment; stopping closes its connections, workers, router and endpoint.
    Peers(peers::PeersStop),
    /// The built-in providers registered in dispatch's router; stopping unbinds them.
    BuiltIns {
        router: Arc<big_dispatch_router::Router>,
        provider_ids: Vec<&'static str>,
    },
}

/// How long a stage takes to stop before the log names it.
const SLOW_STOP: std::time::Duration = std::time::Duration::from_secs(10);

impl Stage {
    fn kind(&self) -> &'static str {
        match self {
            Self::Service(_) => "service",
            Self::Indexes(_) => "indexes",
            Self::Hive(_) => "hive",
            Self::Peers(_) => "peers",
            Self::BuiltIns { .. } => "built-in providers",
        }
    }

    async fn stop(self) -> Res<()> {
        match self {
            Self::Service(stop) => stop.stop().await,
            Self::Indexes(stop) => stop.stop().await,
            Self::Hive(hive) => hive.stop().await,
            Self::Peers(peers) => return peers.stop().await,
            Self::BuiltIns {
                router,
                provider_ids,
            } => {
                // The nodule service follows the router's claims and outlives the first of these
                // stages: closing the signal first tells it the node is stopping, so unbinding
                // does not send it to re-resolve requests against the services stopping next.
                router.retire_claims();
                for provider_id in provider_ids {
                    router.unbind(provider_id);
                }
            }
        }
        Ok(())
    }
}

#[must_use]
#[derive(Default)]
pub struct StopToken {
    stages: Vec<Stage>,
}

impl StopToken {
    pub async fn stop(mut self) -> Res<()> {
        let mut failure: Option<utils_rs::prelude::eyre::Report> = None;
        let mut panic = None;
        while let Some(stage) = self.stages.pop() {
            // Everything after a stage that hangs is still up, and a stopping node says nothing else
            // of where it is.
            let (kind, left) = (stage.kind(), self.stages.len());
            let stopping = AssertUnwindSafe(stage.stop()).catch_unwind();
            let mut stopping = std::pin::pin!(stopping);
            let stopped = loop {
                match n0_future::time::timeout(SLOW_STOP, &mut stopping).await {
                    Ok(stopped) => break stopped,
                    Err(_) => {
                        tracing::warn!(stage = kind, left, "still stopping a stage of the node")
                    }
                }
            };
            match stopped {
                Ok(Ok(())) => (),
                Ok(Err(error)) => {
                    failure = Some(match failure {
                        Some(previous) => {
                            previous.wrap_err(format!("additional shutdown failure: {error:#}"))
                        }
                        None => error,
                    })
                }
                Err(payload) => {
                    if panic.is_none() {
                        panic = Some(payload);
                    }
                }
            }
        }
        if let Some(panic) = panic {
            std::panic::resume_unwind(panic);
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_joins_reverse_construction_order_even_after_a_task_panics() {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut stop = StopToken::default();
        let mut workers = Vec::new();
        for ordinal in 0..3 {
            let (component_stop, tasks) = service_utils_rs::StopToken::new();
            let owner = tasks.clone();
            let order = Arc::clone(&order);
            tasks
                .spawn(async move {
                    owner.cancelled().await;
                    order.lock().unwrap().push(ordinal);
                    assert_ne!(ordinal, 1, "injected component failure");
                })
                .unwrap();
            workers.push(tasks);
            stop.stages.push(Stage::Service(component_stop));
        }
        assert!(AssertUnwindSafe(stop.stop()).catch_unwind().await.is_err());
        assert_eq!(*order.lock().unwrap(), vec![2, 1, 0]);
        assert!(workers.iter().all(|tasks| tasks.live_tasks() == 0));
    }

    #[tokio::test]
    async fn delete_secrets_removes_the_identity_entry() {
        let keyring = keyring_core::mock::Store::new().expect("mock keyring")
            as Arc<keyring_core::CredentialStore>;
        let secrets = SecretStore::boot_with_store(keyring).await.unwrap();
        let seed = [42_u8; 32];
        let identity = IdentityKeyring(&secrets);
        identity.store(&seed).await.unwrap();
        assert_eq!(identity.load(&node_id(&seed)).await.unwrap(), seed);

        assert_eq!(delete_secrets(&secrets, &seed, None).await.unwrap(), 1);
        assert!(identity.load(&node_id(&seed)).await.is_err());
        assert_eq!(delete_secrets(&secrets, &seed, None).await.unwrap(), 0);
        secrets.stop().await.unwrap();
    }
}
