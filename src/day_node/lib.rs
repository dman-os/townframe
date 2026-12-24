//! A node's directory and the one way a process boots a node from it.
//!
//! The `day` CLI (which finds a running node or holds one) and the app shells that hold
//! their own (Android has no second process) share this crate, so a node is booted from its
//! directory the same way everywhere (ADR 033 sections 1 and 5).
//!
//! ```text
//! <node>/node.json        node id, peers and dev hooks (0600)
//! <node>/node.sqlite, repo/, blobs/   the node's own storage, opened by `big_node::Bindings`
//! ```
//!
//! Every other secret a node keeps is in the platform keyring, under entries that carry the node
//! id too.

mod holder;

pub use holder::Attached;
pub use holder::Booted;
pub use holder::CONNECT_DEADLINE;
pub use holder::LockHeld;
pub use holder::LockRole;
pub use holder::NodeDir;
pub use holder::NodeLock;
pub use holder::Reached;
pub use holder::SocketState;

use big_node::BigNode;
use big_node::Listeners;
#[cfg(target_os = "linux")]
use secret_utils_rs::LinuxBackend;
use secret_utils_rs::SecretStore;
use serde::Deserialize;
use serde::Serialize;
use sqlite_rs::SqliteRuntime;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::default;
use utils_rs::prelude::eyre;

/// What `node.json` records. The node id is the public half of the identity seed, which remains
/// in the OS keyring (ADR 033 section 6: one node key).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSettings {
    version: u32,
    /// The public half of the identity seed, in lowercase hex.
    node_id: String,
    /// Missing only for legacy Linux nodes. Never interpret absence as permission to probe.
    #[cfg(target_os = "linux")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credential_backend: Option<String>,
    /// The node's network attachment. Absent: the node attaches none, so it neither dials nor
    /// can be dialed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers: Option<PeerSettings>,
    /// Run the node as a relay (ADR 038 section 3): accept any peer and mirror every drawer the
    /// node is admitted to in its Relays role (by invitation or owner admission). A relay needs
    /// the network attachment, so this requires a `peers` section.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub relay: bool,
    /// Development hooks, all off unless set here by hand (a command can't turn one on, since
    /// the node reads this file at boot).
    #[serde(default, skip_serializing_if = "DevSettings::is_default")]
    pub dev: DevSettings,
    /// What a nodule's `#net` permbinds may reach beyond the public internet.
    #[serde(default, skip_serializing_if = "NetSettings::is_default")]
    pub net: NetSettings,
    /// The blob store's tuning.
    #[serde(default, skip_serializing_if = "BlobSettings::is_default")]
    pub blobs: BlobSettings,
    /// Where the server listens besides its Unix socket.
    #[serde(default, skip_serializing_if = "ListenSettings::is_default")]
    pub listen: ListenSettings,
}

/// The `listen` section of `node.json`. Keys are snake_case, as the file's other top-level keys
/// are.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenSettings {
    /// An address to serve XRPC on over TCP, such as `127.0.0.1:8080` (port 0 picks one).
    /// Absent: no TCP listener. TCP has no peer credential, so it admits no anonymous caller:
    /// every request carries a dispatch capability as its bearer. Only `day node serve` binds
    /// it; a command's own node lives for one command and listens on its socket alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp: Option<std::net::SocketAddr>,
}

impl ListenSettings {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// The `blobs` section of `node.json`. Keys are snake_case, as the file's other top-level keys are.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobSettings {
    /// How long an upload nothing references keeps its bytes (ADR 042 §6). Absent: 24 hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_hold_grace_secs: Option<u64>,
}

impl BlobSettings {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }

    fn upload_hold_grace(&self) -> Option<std::time::Duration> {
        self.upload_hold_grace_secs
            .map(std::time::Duration::from_secs)
    }
}

/// The `net` section of `node.json`. Keys are snake_case, as the file's other top-level keys are.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetSettings {
    /// Lets a nodule that holds a `grant/net` for `host.daybook.internal:<port>` reach that
    /// port on this machine's own loopback (a local server, a dev tool). Off by default, and
    /// read at boot, so no nodule or command can turn it on. A guest's own `127.0.0.1` and
    /// `localhost` never reach the machine either way.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_host_loopback: bool,
}

impl NetSettings {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// The `dev` section of `node.json`. Keys are snake_case, as the file's other top-level keys are.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DevSettings {
    /// Lets `day carts dev-takeover` run an installed dev build as another installed cartridge,
    /// with its actor, data and grants (ADR 045 section 5). Never a side effect of anything
    /// else: with it off the node refuses to set a takeover and does not honor one found in
    /// its config document.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_slot_takeover: bool,
}

impl DevSettings {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// The default ciphertext host, independent of the Iroh transport relays.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DefaultMotherSettings {
    pub ticket: String,
    #[serde(default = "default_true")]
    pub auto_anchor: bool,
    #[serde(default = "default_true")]
    pub connect_on_boot: bool,
}

fn default_true() -> bool {
    true
}

/// The `peers` section of `node.json`: its presence is what makes the node attach the peers
/// service (the Iroh endpoint, keyed by the node's identity).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PeerSettings {
    /// Peers dialed as soon as the node starts and redialed with backoff when the connection
    /// drops, as node tickets (the `address` a node's `getNodeInfo` reports: its endpoint
    /// address and its contact card). Which nodes belong here is the composition's policy, not the node's: a user node lists its own other
    /// devices and a relay, a relay lists none.
    #[serde(default)]
    pub bootstrap: Vec<String>,
    /// Bind the loopback interface only, with relays off (see
    /// `big_node_core::peers::PeersConfig::loopback_only`).
    #[serde(default)]
    pub loopback_only: bool,
    /// The UDP port the node listens on (see `big_node_core::peers::PeersConfig::listen_port`). Unset,
    /// a free port is taken at each start and the node's ticket changes with every restart; a
    /// node that others dial by its ticket sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listen_port: Option<u16>,
    /// Upstream Iroh transport relay URLs this node reaches peers through (for example
    /// `https://relay.example.org`). Empty uses Iroh's default relays. Ignored when
    /// `loopback_only` is set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub relays: Vec<String>,
    /// Mount the opt-in ciphertext-hosting enrollment RPCs on the node principal
    /// (see `big_node_core::peers::PeersConfig::accept_anchoring`). Off by default.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub accept_anchoring: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_mother: Option<DefaultMotherSettings>,
}

impl PeerSettings {
    /// The id (lowercase hex) of the endpoint a bootstrap ticket names.
    fn ticket_node_id(ticket: &str) -> Res<String> {
        let ticket = big_node_core::peers::parse_ticket(ticket)?;
        Ok(data_encoding::HEXLOWER.encode(ticket.addr.id.as_bytes()))
    }

    /// Adds `ticket`, replacing an entry for the same endpoint (so a node that changed its
    /// addresses is re-added, not duplicated). Returns whether the list changed.
    pub fn add_bootstrap(&mut self, ticket: &str) -> Res<bool> {
        let id = Self::ticket_node_id(ticket)?;
        for existing in &mut self.bootstrap {
            if Self::ticket_node_id(existing)? == id {
                let changed = existing != ticket;
                ticket.clone_into(existing);
                return Ok(changed);
            }
        }
        self.bootstrap.push(ticket.to_owned());
        Ok(true)
    }

    /// Adds `url` to the transport relay list, replacing an entry for the same relay URL (so a
    /// relay whose address changed is re-added, not duplicated). Returns whether the list
    /// changed. The URL is validated before anything is written.
    pub fn add_relay(&mut self, url: &str) -> Res<bool> {
        let parsed = big_node_core::peers::parse_relay_url(url)?;
        let canonical = parsed.to_string();
        let same = |existing: &String| {
            big_node_core::peers::parse_relay_url(existing)
                .map(|existing| existing.to_string() == canonical)
                .unwrap_or(false)
        };
        if let Some(existing) = self.relays.iter_mut().find(|existing| same(existing)) {
            let changed = existing != url;
            url.clone_into(existing);
            return Ok(changed);
        }
        self.relays.push(url.to_owned());
        Ok(true)
    }

    /// The peers config a node boots with: dial the bootstrap list and reach peers through the
    /// named transport relays. What a peer is served is keyhive standing, so a relay differs from
    /// a user node by what it is delegated, not by how it connects.
    pub fn peers_config(&self) -> Res<big_node_core::peers::PeersConfig> {
        let dial = self
            .bootstrap
            .iter()
            .map(|ticket| {
                big_node_core::peers::parse_ticket(ticket)
                    .map(big_node_core::peers::DialTarget::from)
            })
            .collect::<Res<Vec<_>>>()?;
        let relays = self
            .relays
            .iter()
            .map(|url| big_node_core::peers::parse_relay_url(url))
            .collect::<Res<Vec<_>>>()?;
        let default_mother = match &self.default_mother {
            Some(mother) => Some(big_node_core::peers::DefaultMotherConfig {
                ticket: big_node_core::peers::parse_ticket(&mother.ticket)?,
                auto_anchor: mother.auto_anchor,
                connect_on_boot: mother.connect_on_boot,
            }),
            None => None,
        };
        Ok(big_node_core::peers::PeersConfig {
            default_mother,
            accept_anchoring: self.accept_anchoring,
            loopback_only: self.loopback_only,
            listen_port: self.listen_port,
            relays,
            dial,
            ..default()
        })
    }
}

impl NodeSettings {
    const VERSION: u32 = 2;
    const FILE: &'static str = "node.json";

    /// Whether a node has been created in `root`.
    pub fn exists(root: &Path) -> bool {
        root.join(Self::FILE).is_file()
    }

    /// Creates `root` and `node.json` with a fresh identity, whose seed goes into the keyring.
    /// The settings file is created exclusively, so an existing node is refused here and never
    /// overwritten, whoever else is initializing the same directory at the same time.
    pub async fn create(root: &Path) -> Res<Self> {
        use rand::RngCore;
        std::fs::create_dir_all(root).wrap_err_with(|| format!("creating {}", root.display()))?;
        let mut seed = [0_u8; 32];
        rand::rng().fill_bytes(&mut seed);
        let mut settings = Self {
            version: Self::VERSION,
            node_id: big_node_core::node_id(&seed),
            #[cfg(target_os = "linux")]
            credential_backend: None,
            peers: None,
            relay: false,
            dev: DevSettings::default(),
            net: NetSettings::default(),
            blobs: BlobSettings::default(),
            listen: ListenSettings::default(),
        };
        settings.commit_create(root, &seed).await?;
        Ok(settings)
    }

    async fn commit_create(&mut self, root: &Path, seed: &[u8; 32]) -> Res<()> {
        let path = root.join(Self::FILE);
        let secrets = self.store_identity(seed).await?;
        // Only a fresh identity belongs to this attempt. Verification and file
        // creation share the same rollback; a v1 migration never deletes a seed.
        let result = async {
            self.verify_identity(&secrets, seed).await?;
            let bytes = serde_json::to_vec_pretty(self)?;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .wrap_err_with(|| format!("creating {}", path.display()))?;
            std::io::Write::write_all(&mut file, &bytes)?;
            eyre::Ok(())
        }
        .await;
        if let Err(error) = result {
            let cleanup = big_node_core::delete_secrets(&secrets, seed, None).await;
            secrets.stop().await?;
            if let Err(cleanup) = cleanup {
                return Err(error.wrap_err(cleanup));
            }
            return Err(error);
        }
        secrets.stop().await
    }

    /// Only init and the plaintext v1 upgrade have an identity to deposit.
    async fn store_identity(&mut self, seed: &[u8; 32]) -> Res<SecretStore> {
        #[cfg(target_os = "linux")]
        let secrets = {
            let (backend, secrets) = LinuxBackend::select().await?;
            self.credential_backend = Some(backend.to_string());
            secrets
        };
        #[cfg(not(target_os = "linux"))]
        let secrets = SecretStore::boot().await?;
        big_node_core::IdentityKeyring(&secrets).store(seed).await?;
        Ok(secrets)
    }

    async fn verify_identity(&self, secrets: &SecretStore, seed: &[u8; 32]) -> Res<()> {
        eyre::ensure!(
            self.seed(secrets).await? == *seed,
            "the keyring did not return the identity seed just stored for node {}",
            self.node_id
        );
        Ok(())
    }

    /// The keyring this node's identity was deposited in, which is the only one it opens.
    #[cfg(target_os = "linux")]
    pub fn backend(&self) -> Res<LinuxBackend> {
        let name = self.credential_backend.as_deref().ok_or_else(|| {
            eyre::eyre!(
                "node {} has no pinned credential backend; run `day node pin-credentials <secret-service|systemd-creds>` with the backend holding its identity",
                self.node_id
            )
        })?;
        name.parse().map_err(eyre::Report::msg)
    }

    async fn open_secrets(&self) -> Res<SecretStore> {
        #[cfg(target_os = "linux")]
        return self.backend()?.open().await;
        #[cfg(not(target_os = "linux"))]
        SecretStore::boot().await
    }

    /// Writes `settings` beside `node.json` in `root` and renames it over, so a reader sees the
    /// old file or the new, never half, and a crash leaves the old one. The file is `0600` and
    /// synced before the rename.
    fn write(root: &Path, settings: &Self) -> Res<()> {
        let staging = root.join("node.json.new");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&staging)
            .wrap_err_with(|| format!("creating {}", staging.display()))?;
        std::io::Write::write_all(&mut file, &serde_json::to_vec_pretty(settings)?)?;
        file.sync_all()?;
        let path = root.join(Self::FILE);
        std::fs::rename(&staging, &path)
            .wrap_err_with(|| format!("replacing {}", path.display()))?;
        Ok(())
    }

    /// Rewrites a version 1 `node.json` value (identity seed in the file) into the version 2
    /// shape (its node id) and returns the seed it held; any other value is left alone.
    fn upgrade_v1(value: &mut serde_json::Value) -> Res<Option<[u8; 32]>> {
        if value.get("version").and_then(serde_json::Value::as_u64) != Some(1) {
            return Ok(None);
        }
        let object = value
            .as_object_mut()
            .ok_or_else(|| eyre::eyre!("node.json is not a JSON object"))?;
        let Some(hex) = object.remove("identity_seed") else {
            return Ok(None);
        };
        let hex = hex
            .as_str()
            .ok_or_else(|| eyre::eyre!("node.json identity_seed is not a string"))?;
        let seed = <[u8; 32]>::try_from(
            data_encoding::HEXLOWER
                .decode(hex.as_bytes())
                .wrap_err("node.json holds a hex identity seed")?
                .as_slice(),
        )
        .map_err(|_| eyre::eyre!("node.json holds a 32 byte identity seed"))?;
        let node_id = big_node_core::node_id(&seed);
        if let Some(stored) = object.get("node_id") {
            eyre::ensure!(
                stored.as_str() == Some(&node_id),
                "the plaintext identity does not match the stored node id"
            );
        }
        object.insert("version".into(), Self::VERSION.into());
        object.insert("node_id".into(), node_id.into());
        Ok(Some(seed))
    }

    /// Moves a version 1 node's identity seed out of `node.json` in `root` into the keyring, then
    /// rewrites `node.json` as version 2 (the node id only). Run by whoever opens the node, on the
    /// node lock they hold (the proof is the `lock` argument), so no two processes migrate at
    /// once. The seed is stored and read back equal before the rewrite, and the plaintext is gone
    /// only once the rename lands: a crash in between leaves the version 1 file, which migrates
    /// again (storing the equal seed twice changes nothing). Any other node is left alone.
    pub async fn migrate(root: &Path, _lock: &NodeLock) -> Res<()> {
        let (mut settings, Some(seed)) = Self::read(root)? else {
            return Ok(());
        };
        let secrets = settings.store_identity(&seed).await?;
        let verified = settings.verify_identity(&secrets, &seed).await;
        secrets.stop().await?;
        verified?;
        Self::write(root, &settings)
            .wrap_err_with(|| format!("migrating {}", root.join(Self::FILE).display()))
    }

    /// Pins the keyring a legacy version 2 node in `root` already keeps its identity in, without
    /// copying, creating, replacing or deleting any node secret. Run on the node lock the caller
    /// holds, as [`Self::migrate`] is.
    #[cfg(target_os = "linux")]
    pub(crate) async fn pin_credentials(
        root: &Path,
        _lock: &NodeLock,
        backend: LinuxBackend,
    ) -> Res<()> {
        let (mut settings, plaintext) = Self::read(root)?;
        eyre::ensure!(
            plaintext.is_none(),
            "version 1 nodes migrate their plaintext identity on boot"
        );
        eyre::ensure!(
            settings.credential_backend.is_none(),
            "the node already has a pinned credential backend"
        );
        settings.credential_backend = Some(backend.to_string());
        let secrets = settings.open_secrets().await?;
        let verified = settings.seed(&secrets).await;
        secrets.stop().await?;
        verified.wrap_err_with(|| format!("cannot verify the node identity in {backend}"))?;
        Self::write(root, &settings)
    }

    /// Reads and validates the settings of the node in `root`.
    pub fn load(root: &Path) -> Res<Self> {
        Ok(Self::read(root)?.0)
    }

    /// [`Self::load`], with the seed a version 1 file still holds.
    fn read(root: &Path) -> Res<(Self, Option<[u8; 32]>)> {
        let path = root.join(Self::FILE);
        let bytes = std::fs::read(&path).wrap_err_with(|| {
            format!(
                "reading {}; is there a node here? (`day node init`)",
                path.display()
            )
        })?;
        let mut value: serde_json::Value = serde_json::from_slice(&bytes)
            .wrap_err_with(|| format!("parsing {}", path.display()))?;
        // A version 1 node reads as the version 2 it becomes: the seed in the file names the node
        // id. Only booting the node moves the seed into the keyring ([`Self::migrate`]).
        let seed = Self::upgrade_v1(&mut value)?;
        let settings: Self = serde_json::from_value(value)
            .wrap_err_with(|| format!("parsing {}", path.display()))?;
        eyre::ensure!(
            settings.version == Self::VERSION,
            "{} is version {}, this day understands version {}",
            path.display(),
            settings.version,
            Self::VERSION
        );
        eyre::ensure!(
            !settings.relay || settings.peers.is_some(),
            "{}: a relay needs a `peers` section (it is reached over the network)",
            path.display()
        );
        if let Some(peers) = &settings.peers {
            // Fail on a bad ticket or relay URL whichever command reads the settings, not when a node
            // happens to boot it.
            peers
                .peers_config()
                .wrap_err_with(|| format!("{}: `peers` section", path.display()))?;
        }
        #[cfg(target_os = "linux")]
        if settings.credential_backend.is_some() {
            eyre::ensure!(
                seed.is_none(),
                "a version 1 node cannot have a credential backend pin"
            );
            settings.backend()?;
        }
        Ok((settings, seed))
    }

    /// Rewrites `node.json` in `root` with `change` applied. The new file is written beside it
    /// and renamed over it, so a reader (a node booting) sees the old settings or the new,
    /// never half. Whether the node is serving does not matter: settings are read once, at boot.
    /// Crate-private: a version 1 file loads as version 2 with its seed dropped, so writing it back
    /// before [`Self::migrate`] stored the seed would lose the node's identity. Hosts go through
    /// [`crate::NodeDir::update_settings`], which migrates first.
    pub(crate) fn update<T>(root: &Path, change: impl FnOnce(&mut Self) -> Res<T>) -> Res<T> {
        let mut settings = Self::load(root)?;
        // An edit based on an unpinned file could overwrite a concurrent migration.
        #[cfg(target_os = "linux")]
        settings.backend()?;
        let out = change(&mut settings)?;
        Self::write(root, &settings)?;
        Ok(out)
    }

    pub async fn seed(&self, secrets: &SecretStore) -> Res<[u8; 32]> {
        let seed = big_node_core::IdentityKeyring(secrets)
            .load(&self.node_id)
            .await?;
        eyre::ensure!(
            big_node_core::node_id(&seed) == self.node_id,
            "the keyring identity does not match node {}",
            self.node_id
        );
        Ok(seed)
    }

    /// The node's id: the public half of the identity seed, as the repo derives its own peer id.
    pub fn node_id(&self) -> String {
        self.node_id.clone()
    }

    /// The nodes a reference to something this node holds can name as holders (the `via=` hint,
    /// ADR 035): this node, then the peers it dials at start (its other devices and the relay it
    /// syncs through, `peers.bootstrap`). Read from `node.json`, so it names what the node is
    /// configured to sync with, not whoever is connected at the moment.
    pub fn via_keys(&self) -> Res<Vec<big_cabinet_core::dmeta::MultibaseKey>> {
        let own = self.node_id();
        let own = data_encoding::HEXLOWER.decode(own.as_bytes())?;
        let bootstrap = self.peers.iter().flat_map(|peers| &peers.bootstrap);
        std::iter::once(Ok(own))
            .chain(bootstrap.map(|ticket| {
                let ticket = big_node_core::peers::parse_ticket(ticket)?;
                Ok(ticket.addr.id.as_bytes().to_vec())
            }))
            .map(|key: Res<Vec<u8>>| {
                Ok(big_cabinet_core::dmeta::MultibaseKey::try_from(
                    key?.as_slice(),
                )?)
            })
            .collect()
    }
}

/// A node booted in this process, with everything it must stop, in order.
pub struct HeldNode {
    pub node: BigNode,
    stop: big_node::StopToken,
    secrets: Arc<SecretStore>,
}

impl HeldNode {
    /// Boots the node in `root` (`node.json` read by the caller as `settings`), serving
    /// `listeners`. With `attach_peers` the node attaches the peers service when `settings` has
    /// a `peers` section; without it the node neither dials nor can be dialed, which is right for
    /// a node that lives for one command. `schemas` is the datum vocabulary the node admits.
    pub async fn boot(
        root: &Path,
        settings: &NodeSettings,
        listeners: Listeners,
        attach_peers: bool,
        schemas: Arc<big_cabinet::SchemaRepo>,
    ) -> Res<Self> {
        let peers = if attach_peers {
            settings
                .peers
                .as_ref()
                .map(PeerSettings::peers_config)
                .transpose()?
        } else {
            None
        };
        // The identity comes first: a node whose keyring is unavailable leaves no storage behind.
        let secrets = Arc::new(settings.open_secrets().await?);
        let seed = settings.seed(&secrets).await;
        #[cfg(target_os = "linux")]
        let seed = seed.wrap_err_with(|| {
            format!(
                "cannot read the node identity from pinned credential backend {}",
                settings
                    .credential_backend
                    .as_deref()
                    .expect("opened pinned backend")
            )
        });
        let seed = seed?;
        let runtime = Arc::new(SqliteRuntime::new(default()));
        let bindings = big_node::Bindings::in_directory(&runtime, root).await?;
        let config = big_node::Config {
            identity_seed: seed,
            hive: default(),
            sql: bindings.sql,
            schemas,
            secrets: Arc::clone(&secrets),
            index_concurrency: std::num::NonZeroUsize::new(2).expect("two is not zero"),
            blob_storage: bindings.blobs,
            listeners,
            peers,
            allow_slot_takeover: settings.dev.allow_slot_takeover,
            allow_host_loopback: settings.net.allow_host_loopback,
            upload_hold_grace: settings.blobs.upload_hold_grace(),
        };
        let (node, stop) = BigNode::boot(config).await?;
        Ok(Self {
            node,
            stop,
            secrets,
        })
    }

    /// Stops the node's services in reverse order of their boot, then the secret store they
    /// shared.
    pub async fn stop(self) -> Res<()> {
        let Self {
            node,
            stop,
            secrets,
        } = self;
        drop(node);
        stop.stop().await?;
        // The node's config held the other reference and went with the boot.
        Arc::try_unwrap(secrets)
            .unwrap_or_else(|_| panic!("the stopped node still holds the secret store"))
            .stop()
            .await
    }
}
