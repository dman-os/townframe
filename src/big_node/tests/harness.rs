//! The N-node arena (ADR 033 section 9): several [`BigNode`]s in one process, each on its own
//! bindings, met only through their peers attachments and driven only through their service
//! clients. Scenarios are written against [`Cluster`] in user terms (a drawer the nodes share, a
//! note) and wait on conditions, not on time.
//!
//! The nodes meet the way two nodes outside a test do: the dialer holds the listener's node ticket
//! and the listener is introduced to the dialer's contact card ([`network::link`]). Who is served
//! what is keyhive standing, so a scenario changes standing (a member added to a drawer) and waits
//! for the other node to read; there is no mirroring of documents to ask for and no keyhive round
//! to drive.
//!
//! Of blobs the arena has only [`Cluster::mirror_blobs`], as the bytes a drawer's documents
//! reference are mirrored by the nodes that ask for them: the blob sync is the blobs lane's, and
//! its scenarios (`add_blob`, `blob_arrives`) return to the arena with it.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_cabinet::doc::access::DocAccess;
use big_cabinet::keyline_drawers::access::KeylineAccess;
use big_cabinet::keyline_drawers::realm::Realms;
use big_cabinet_core::doc::BranchDoc;
use big_cabinet_core::doc::MergeDoc;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::PrepareAdmission;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_node_core::peers::DefaultMotherConfig;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::ClientError;
use tokio::sync::broadcast;

use super::*;

/// Which nodes dial which. Edges are `(dialer, listener)` indexes into the cluster's nodes.
#[derive(Debug, Clone, Copy)]
pub(super) enum Topology {
    /// Node 0 dials node 1.
    Pair,
    /// Node 0 dials node 1, which dials node 2: the ends reach each other only through the
    /// middle node.
    Line,
    /// Node 0 dials every other node; the others meet each other only through it.
    Star,
    /// Every pair, the lower index dialing.
    Mesh,
}

impl Topology {
    fn edges(self, nodes: usize) -> Vec<(usize, usize)> {
        match self {
            Self::Pair => {
                assert_eq!(nodes, 2, "a pair is two nodes");
                vec![(0, 1)]
            }
            Self::Line => {
                assert_eq!(nodes, 3, "a line is three nodes");
                vec![(0, 1), (1, 2)]
            }
            Self::Star => (1..nodes).map(|to| (0, to)).collect(),
            Self::Mesh => (0..nodes)
                .flat_map(|from| (from + 1..nodes).map(move |to| (from, to)))
                .collect(),
        }
    }
}

/// Peer key to nickname, so a failure across interleaved logs names `alice` and not hex.
#[derive(Default)]
struct Nicknames(BTreeMap<[u8; 32], String>);

impl Nicknames {
    fn register(&mut self, peer: &Identifier, nickname: &str) {
        let bytes = peer.to_bytes();
        let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        tracing::info!(nickname, peer = %hex, "node nickname registered");
        self.0.insert(bytes, nickname.to_owned());
    }
}

struct Running {
    sql: Database,
    node: BigNode,
    stop: StopToken,
    /// Tasks that wake [`Cluster::until`] on peer, hive, datum index, or drawer listing changes.
    /// They are aborted before the node stops.
    pumps: Vec<tokio::task::JoinHandle<()>>,
}

struct Member {
    nickname: &'static str,
    seed: u8,
    accept_anchoring: bool,
    mother: Option<DefaultMotherConfig>,
    secrets: Arc<SecretStore>,
    home: PathBuf,
    running: Option<Running>,
}

/// A drawer the cluster's nodes share.
#[derive(Debug, Clone)]
pub(super) struct SharedDrawer {
    pub reference: DrawerRef,
    /// The nodes that created it or prepared an admission to it ([`KeylineDrawers::prepare_admission`](big_cabinet::keyline_drawers::host::KeylineDrawers::prepare_admission))
    /// it: a node admitted to a drawer follows it in its listing once the descriptor has reached it.
    owner: usize,
}

impl SharedDrawer {
    pub(super) fn id(&self) -> DrawerId {
        self.reference.drawer
    }

    /// The placement a document created in this drawer names.
    fn placement(&self) -> String {
        format!("drawer {}", self.reference.drawer)
    }
}

/// What a node is admitted as.
#[derive(Debug, Clone, Copy)]
enum AdmittedAs {
    Member(MemberLevel),
    Relay,
}

/// An admission of `member`'s realm group to `drawer`, signed by `owner`.
struct Admission {
    owner: usize,
    member: usize,
    drawer: SharedDrawer,
    admitted_as: AdmittedAs,
    /// The group the member's node prepared, once it has.
    group: Option<GroupKey>,
}

/// A drawer this node can currently use to write the document, not merely read it: one whose
/// realm device stands at Edit over the doc, whether the drawer lists it or not.
async fn writable_drawer(node: &BigNode, doc: &DocId) -> Option<DrawerId> {
    let drawers = &node.core.drawers.drawers;
    let access = KeylineAccess::new(
        std::sync::Arc::clone(&node.core.hive),
        node.core.acting.clone(),
        std::sync::Arc::clone(drawers),
    );
    for entry in drawers.realm_entries().await.unwrap() {
        if access.writes_in(doc, entry.realm.drawer).await.unwrap() {
            return Some(entry.realm.drawer);
        }
    }
    None
}

async fn written_drawer(node: &BigNode, doc: &DocId) -> DrawerId {
    writable_drawer(node, doc)
        .await
        .unwrap_or_else(|| panic!("no local drawer realm can write {doc}"))
}

/// A document as one node reads it.
pub(super) struct Note(DatumsRead);

impl Note {
    pub(super) fn text(&self, field: &str) -> Option<String> {
        match self.0.datums.get(&field_key(field))? {
            DatumRead::Accepted { value, .. } => Some(value["value"].as_str().unwrap().to_owned()),
            DatumRead::Absent { .. } => None,
            other => panic!("datum {field} is not settled: {other:?}"),
        }
    }

    /// The accepted values of the datums tagged `tag`, by key.
    #[expect(dead_code, reason = "used by the parked blob stories")]
    pub(super) fn accepted(&self, tag: &str) -> BTreeMap<DatumKey, serde_json::Value> {
        self.0
            .datums
            .iter()
            .filter(|(key, _)| key.tag().as_str() == tag)
            .filter_map(|(key, read)| match read {
                DatumRead::Accepted { value, .. } => Some((key.clone(), value.clone())),
                DatumRead::Absent { .. } => None,
                other => panic!("datum {key} is not settled: {other:?}"),
            })
            .collect()
    }
}

fn field_key(field: &str) -> DatumKey {
    format!("{NOTE}/{field}").parse().unwrap()
}

pub(super) struct Cluster {
    _directory: tempfile::TempDir,
    runtime: Arc<SqliteRuntime>,
    members: Vec<Member>,
    /// The topology's edges: the links [`Cluster::reconnect`] restores.
    edges: Vec<(usize, usize)>,
    /// The edges that are linked now. Stopping a node drops its links, and a restarted node is
    /// linked to no one until [`Cluster::reconnect`], so a restart without one partitions it.
    links: BTreeSet<(usize, usize)>,
    /// The drawers each node follows in its listing, by node index. A node that stops forgets
    /// them with its `Running`, and follows again when it next creates in the drawer.
    followed: std::sync::Mutex<BTreeSet<(usize, DrawerId)>>,
    /// The drawers each node was admitted to, which it follows once the descriptor has reached it:
    /// [`Cluster::until`] follows them as it waits, as a node that was invited would accept.
    invited: std::sync::Mutex<Vec<(usize, SharedDrawer)>>,
    /// The admissions not committed yet: the owner admits the member's realm group once the group's
    /// founding has reached it, which needs the nodes connected, so [`Cluster::until`] retries them.
    admissions: std::sync::Mutex<Vec<Admission>>,
    /// Nodes that hold a realm proxy for each drawer (owner plus every prepared member/relay).
    /// Active links between any two participants of a drawer dial each other's realm proxy devices.
    drawer_realms: std::sync::Mutex<BTreeMap<DrawerId, BTreeSet<usize>>>,
    nicknames: Nicknames,
    commands: AtomicU64,
    /// The port the first node binds; node `i` binds `ports + i`, so a node keeps its address
    /// across a restart and an invite issued before one still names its issuer.
    ports: u16,
    /// Rung by every node's pumps. One waiter, so a ring that finds nobody waiting is kept as a
    /// permit and the next wait returns at once: a change between a check and the wait is not lost.
    wake: Arc<tokio::sync::Notify>,
}

impl Cluster {
    /// Boots one durable node per nickname, each in a directory of its own, unconnected.
    pub(super) async fn boot(nicknames: &[&'static str]) -> Self {
        Self::boot_with_host(nicknames, None).await
    }

    pub(super) async fn boot_with_host(nicknames: &[&'static str], host: Option<usize>) -> Self {
        utils_rs::testing::setup_tracing_once();
        let directory = tempfile::tempdir().unwrap();
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let mut cluster = Self {
            members: Vec::new(),
            edges: Vec::new(),
            links: BTreeSet::new(),
            followed: Default::default(),
            invited: Default::default(),
            admissions: Default::default(),
            drawer_realms: Default::default(),
            nicknames: Nicknames::default(),
            commands: AtomicU64::new(0),
            ports: network::free_port(),
            wake: Arc::default(),
            _directory: directory,
            runtime,
        };
        for (index, nickname) in nicknames.iter().enumerate() {
            cluster.members.push(Member {
                nickname,
                accept_anchoring: host == Some(index),
                mother: None,
                seed: 100 + u8::try_from(index).unwrap(),
                secrets: secrets().await,
                home: cluster._directory.path().join(nickname),
                running: None,
            });
            cluster.start(index).await;
        }
        cluster
    }

    async fn start(&mut self, index: usize) {
        let member = &mut self.members[index];
        let bindings = Bindings::in_directory(&self.runtime, &member.home)
            .await
            .unwrap();
        let sql = bindings.sql;
        let mut cfg = config(Arc::clone(&member.secrets), sql.clone());
        cfg.blob_storage = bindings.blobs;
        cfg.identity_seed = [member.seed; 32];
        cfg.peers = network::peers(self.ports.saturating_add(u16::try_from(index).unwrap()));
        if let Some(peers) = &mut cfg.peers {
            peers.accept_anchoring = member.accept_anchoring;
            peers.default_mother = member.mother.clone();
        }
        let (node, stop) = BigNode::boot(cfg).await.unwrap();
        self.nicknames.register(
            &Identifier::from(node.core.contact_card().await.id()),
            member.nickname,
        );
        // Two signals that a condition may have become true: a peers event (a connection), and the
        // node's datum index advancing, which happens after a synced document is materialized and
        // so readable.
        let mut events = node.core.peers.as_ref().unwrap().subscribe();
        let wake = Arc::clone(&self.wake);
        let events = tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => wake.notify_one(),
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        let index = Arc::clone(&node.core.indexes.datum_set);
        let from = index.latest_revision().await.unwrap();
        let wake = Arc::clone(&self.wake);
        let index = tokio::spawn(async move {
            let mut reader = index.open_all(from).await.unwrap();
            loop {
                reader.next(RevisionReadLimits::default()).await.unwrap();
                wake.notify_one();
            }
        });
        // The hive moves for a keyhive event, a certificate, a lease: what no peers event or index revision
        // says, such as a membership that has arrived and lets a node follow a drawer.
        let mut moves = node.core.hive.moves();
        let wake = Arc::clone(&self.wake);
        let hive = tokio::spawn(async move {
            while moves.changed().await.is_ok() {
                wake.notify_one();
            }
        });
        let mut listing = node.core.drawers.drawers.listing().subscribe();
        let wake = Arc::clone(&self.wake);
        let listing = tokio::spawn(async move {
            while listing.changed().await.is_ok() {
                wake.notify_one();
            }
        });
        member.running = Some(Running {
            sql,
            node,
            stop,
            pumps: vec![events, index, hive, listing],
        });
    }

    pub(super) fn sql(&self, index: usize) -> &Database {
        &self.members[index].running.as_ref().unwrap().sql
    }

    /// Look up the bidder's private document before admission binds its offered group.
    pub(super) async fn pending_bid_document(
        &self,
        index: usize,
        offered_group: GroupKey,
    ) -> DocId {
        let realms = Realms::open(
            self.sql(index).clone(),
            Arc::clone(&self.members[index].secrets),
            &self.node(index).core.node_id,
        )
        .await
        .unwrap();
        realms
            .unbound_realm(offered_group)
            .await
            .unwrap()
            .expect("a pending bid has an unbound realm")
            .bid_doc
    }

    pub(super) fn node(&self, index: usize) -> &BigNode {
        &self.members[index]
            .running
            .as_ref()
            .unwrap_or_else(|| panic!("{} is stopped", self.members[index].nickname))
            .node
    }

    /// Node `index`'s name, for a failure across interleaved logs.
    pub(super) fn nickname(&self, index: usize) -> &'static str {
        self.members[index].nickname
    }

    /// The directory node `index` keeps all of its durable state in.
    pub(super) fn home(&self, index: usize) -> &std::path::Path {
        &self.members[index].home
    }

    /// Node `index`'s keyhive identity, which is the peer a connection to it reports.
    pub(super) async fn peer(&self, index: usize) -> Identifier {
        Identifier::from(self.node(index).core.contact_card().await.id())
    }

    /// Links the topology's edges through the peers attachments.
    pub(super) async fn connect(&mut self, topology: Topology) {
        for (from, to) in topology.edges(self.members.len()) {
            self.edges.push((from, to));
            self.link(from, to).await;
        }
    }

    pub(super) async fn link(&mut self, from: usize, to: usize) {
        network::link(self.node(from), self.node(to)).await;
        self.links.insert((from, to));
        self.dial_realms().await;
    }

    pub(super) fn is_running(&self, index: usize) -> bool {
        self.members[index].running.is_some()
    }

    /// Whether node `index` is missing a link of the topology to a running node.
    pub(super) fn is_partitioned(&self, index: usize) -> bool {
        self.edges.iter().any(|edge| {
            let other = match *edge {
                (from, to) if from == index => to,
                (from, to) if to == index => from,
                _ => return false,
            };
            self.is_running(other) && !self.links.contains(edge)
        })
    }

    /// Stops node `index`. Its data stays in its directory.
    pub(super) async fn stop(&mut self, index: usize) {
        self.links
            .retain(|(from, to)| *from != index && *to != index);
        self.followed
            .lock()
            .unwrap()
            .retain(|(follower, _)| *follower != index);
        let Running {
            node,
            stop,
            pumps,
            sql,
        } = self.members[index].running.take().unwrap();
        drop(sql);
        for pump in pumps {
            pump.abort();
            // Aborted is expected; a pump that died of its own accord is a failure.
            if let Err(error) = pump.await {
                assert!(error.is_cancelled(), "a wake pump failed: {error}");
            }
        }
        shutdown(node, stop).await;
    }

    /// Gives node `index` the running node `host` as its default mother, which it takes up as it
    /// restarts.
    pub(super) async fn adopt_mother(&mut self, index: usize, host: usize, auto_anchor: bool) {
        let ticket = self.node(host).core.peers.as_ref().unwrap().node_ticket();
        self.members[index].mother = Some(DefaultMotherConfig {
            ticket,
            auto_anchor,
            connect_on_boot: true,
        });
        self.stop(index).await;
        self.restart(index).await;
    }

    /// Boots a stopped node again from its bindings. It is not connected to anyone until
    /// [`Cluster::reconnect`].
    pub(super) async fn restart(&mut self, index: usize) {
        assert!(self.members[index].running.is_none(), "stop it first");
        self.start(index).await;
    }

    /// Links the edges node `index` is on to the nodes that are running, where they are not
    /// linked already.
    pub(super) async fn reconnect(&mut self, index: usize) {
        for (from, to) in self.edges.clone() {
            if ((from == index && self.is_running(to)) || (to == index && self.is_running(from)))
                && !self.links.contains(&(from, to))
            {
                self.link(from, to).await;
            }
        }
    }

    pub(super) async fn stop_all(&mut self) {
        for index in (0..self.members.len()).rev() {
            if self.is_running(index) {
                self.stop(index).await;
            }
        }
    }

    /// A handle on node `index`'s drawer host narrowed to `drawers` at `access`, minted and
    /// presented as the operator.
    pub(super) async fn drawer_capability(
        &self,
        index: usize,
        drawer: DrawerId,
        access: DrawerAccess,
    ) -> CapId {
        let node = self.node(index);
        node.core
            .drawers
            .mint_capability(
                &RequestContext::root(),
                operator(node),
                HostScope {
                    drawer_steward: false,
                    drawers: BTreeMap::from([(drawer, access)]),
                    create: false,
                },
                Rights::USE,
            )
            .await
            .unwrap()
            .capability_id
    }

    /// `owner` removes `who` from the drawer: the member loses its standing, which its own node
    /// sees as a lapsed drawer to dismiss.
    pub(super) async fn revoke(&self, owner: usize, drawer: &SharedDrawer, who: GroupKey) {
        let capability = self
            .drawer_capability(owner, drawer.id(), DrawerAccess::Admin)
            .await;
        let node = self.node(owner);
        node.core
            .drawers
            .client
            .call_with(
                RequestContext::root(),
                operator(node).metadata(),
                ChangeMembers {
                    capability,
                    drawer: drawer.id(),
                    change: MemberChange::RemoveMember { who },
                },
            )
            .await
            .unwrap();
    }

    /// Whether node `index` sees `drawer` as lapsed: the member lost its standing but has not
    /// dismissed the drawer yet, so it is kept with the reason.
    pub(super) async fn lapsed(&self, index: usize, drawer: &SharedDrawer) -> bool {
        self.node(index)
            .core
            .drawers
            .drawers
            .list_drawers()
            .await
            .unwrap()
            .into_iter()
            .any(|view| view.drawer == drawer.id() && matches!(view.standing, Standing::Lapsed))
    }

    /// Node `index` stops showing a drawer it lost standing in: the listing entry goes and the
    /// realm is given up, which is the user's answer to a lapsed drawer.
    pub(super) async fn dismiss(&self, index: usize, drawer: &SharedDrawer) {
        let capability = self
            .drawer_capability(index, drawer.id(), DrawerAccess::Write)
            .await;
        let node = self.node(index);
        node.core
            .drawers
            .client
            .call_with(
                RequestContext::root(),
                operator(node).metadata(),
                DismissDrawer {
                    capability,
                    drawer: drawer.id(),
                },
            )
            .await
            .unwrap();
    }

    /// `owner` creates a drawer and admits `members` to it at the edit level. Safe to call before
    /// or after [`Cluster::connect`]: a member follows the drawer once its descriptor has reached
    /// it, which [`Cluster::try_create_note`] waits for.
    pub(super) async fn share_drawer(&self, owner: usize, members: &[usize]) -> SharedDrawer {
        let node = self.node(owner);
        let created = node
            .core
            .drawers
            .client
            .call_with(
                RequestContext::root(),
                operator(node).metadata(),
                CreateDrawer {
                    command: self.command("share-drawer"),
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .unwrap();
        // The other nodes have never seen the drawer, so what admits them names its descriptor too.
        let reference = node
            .core
            .drawers
            .drawers
            .reference_of(created.drawer)
            .await
            .unwrap();
        let drawer = SharedDrawer { reference, owner };
        self.drawer_realms
            .lock()
            .unwrap()
            .entry(drawer.id())
            .or_default()
            .insert(owner);
        for member in members.iter().filter(|member| **member != owner) {
            self.admit(owner, *member, &drawer, MemberLevel::Edit).await;
        }
        drawer
    }

    /// `owner`'s system drawer, which holds the registry's documents and the node's own, as a drawer to
    /// admit members to. The service refuses to share it; a test can, past the service.
    pub(super) async fn system_drawer(&self, owner: usize) -> SharedDrawer {
        let drawer = SharedDrawer {
            reference: self
                .node(owner)
                .core
                .drawers
                .node_system_drawer()
                .await
                .unwrap(),
            owner,
        };
        self.drawer_realms
            .lock()
            .unwrap()
            .entry(drawer.id())
            .or_default()
            .insert(owner);
        drawer
    }

    /// `owner` admits `member` to `drawer` at `level`: the member's node prepares its realm in the
    /// drawer and the owner admits the realm's group, as soon as the group's founding has reached the
    /// owner (it is retried by [`Cluster::until`]). The owner takes the member's contact card first.
    pub(super) async fn admit(
        &self,
        owner: usize,
        member: usize,
        drawer: &SharedDrawer,
        level: MemberLevel,
    ) {
        self.invited.lock().unwrap().push((member, drawer.clone()));
        self.admit_as(owner, member, drawer, AdmittedAs::Member(level))
            .await;
    }

    /// `owner` admits `relay` to `drawer`'s Relays role: the node is served the drawer and cannot
    /// read it.
    pub(super) async fn admit_relay(&self, owner: usize, relay: usize, drawer: &SharedDrawer) {
        self.admit_as(owner, relay, drawer, AdmittedAs::Relay).await;
    }

    /// Node `index` asks to mirror `drawer`'s main blob inventory. Which inventories a node
    /// mirrors is its own choice ([`big_blobs::InventoryMirrors::select_drawer`]) and nothing
    /// makes it for a node: standing in a drawer brings its documents, and the bytes they reference
    /// only once the node asks. Safe to call before the node follows the drawer: the selection
    /// is kept and takes the inventory when the drawer's descriptor names it.
    pub(super) async fn mirror_blobs(&self, index: usize, drawer: &SharedDrawer) {
        self.node(index)
            .core
            .blob_workers
            .mirrors
            .select_drawer(
                DocId::new(drawer.id().node().0),
                Some(big_blobs::InventorySelection {
                    root: big_cabinet_core::drawer::MetaRoot::Public,
                    name: big_cabinet_core::drawer::node::MAIN_INVENTORY.into(),
                }),
            )
            .await
            .unwrap();
    }

    async fn admit_as(
        &self,
        owner: usize,
        member: usize,
        drawer: &SharedDrawer,
        admitted_as: AdmittedAs,
    ) {
        self.admissions.lock().unwrap().push(Admission {
            owner,
            member,
            drawer: drawer.clone(),
            admitted_as,
            group: None,
        });
        self.settle_admissions().await;
    }

    /// Commits the admissions whose group has reached its owner. An owner that does not know the
    /// group yet fails the plan, and the admission waits for the next wake.
    async fn settle_admissions(&self) {
        let pending = std::mem::take(&mut *self.admissions.lock().unwrap());
        let mut waiting = Vec::new();
        for mut admission in pending {
            if !self.is_running(admission.owner) || !self.is_running(admission.member) {
                waiting.push(admission);
                continue;
            }
            let (owner, member) = (self.node(admission.owner), self.node(admission.member));
            let group = match admission.group {
                Some(group) => group,
                None => {
                    let prepared = member
                        .core
                        .drawers
                        .client
                        .call_with(
                            RequestContext::root(),
                            operator(member).metadata(),
                            PrepareAdmission {
                                capability: None,
                                drawer: admission.drawer.reference.clone(),
                            },
                        )
                        .await
                        .unwrap();
                    admission.group = Some(prepared.group);
                    let proof: Vec<Vec<u8>> = prepared
                        .proof
                        .iter()
                        .map(|event| {
                            data_encoding::BASE32_NOPAD
                                .decode(event.to_uppercase().as_bytes())
                                .unwrap()
                        })
                        .collect();
                    let card_bytes = data_encoding::BASE32_NOPAD
                        .decode(prepared.card.to_uppercase().as_bytes())
                        .unwrap();
                    let member_card =
                        keyhive_core::contact_card::ContactCard::from_bytes(&card_bytes).unwrap();
                    owner
                        .core
                        .welcome_group(&prepared.group, &member_card, &proof)
                        .await
                        .unwrap();
                    // Introduce the invitee's realm proxy device card to the owner even if the two
                    // nodes are not directly linked (for example, when they meet through a relay).
                    owner
                        .core
                        .peers
                        .as_ref()
                        .unwrap()
                        .introduce_realm(member_card)
                        .await
                        .unwrap();
                    {
                        let mut realms = self.drawer_realms.lock().unwrap();
                        let participants = realms.entry(admission.drawer.id()).or_default();
                        participants.insert(admission.owner);
                        participants.insert(admission.member);
                    }
                    prepared.group
                }
            };
            // Dial realm proxy devices across every active link whose endpoints both hold a realm
            // proxy for the drawer (inviter-invitee, relay-member, and member-member).
            self.dial_realms().await;
            let capability = self
                .drawer_capability(admission.owner, admission.drawer.id(), DrawerAccess::Admin)
                .await;
            let change = match admission.admitted_as {
                AdmittedAs::Member(level) => MemberChange::AddMember { who: group, level },
                AdmittedAs::Relay => MemberChange::AddRelay { who: group },
            };
            match owner
                .core
                .drawers
                .client
                .call_with(
                    RequestContext::root(),
                    operator(owner).metadata(),
                    ChangeMembers {
                        capability,
                        drawer: admission.drawer.id(),
                        change,
                    },
                )
                .await
            {
                Ok(()) => {}
                Err(ClientError::Method(DrawersError::Failed)) => waiting.push(admission),
                // The service refuses to share a system drawer, so the member is added past it. As above,
                // an error is a group the owner does not know yet.
                Err(ClientError::Method(DrawersError::SystemDrawer)) => {
                    let AdmittedAs::Member(level) = admission.admitted_as else {
                        unimplemented!("a relay of a system drawer")
                    };
                    let drawers = &owner.core.drawers.drawers;
                    let open = drawers.open_drawer(admission.drawer.id()).await.unwrap();
                    let who = Identifier::from_bytes(group.0).unwrap();
                    if open.add_member(who, level).await.is_err() {
                        waiting.push(admission);
                    }
                }
                Err(error) => panic!(
                    "admitting {}: {error:?}",
                    self.members[admission.member].nickname
                ),
            }
        }
        self.admissions.lock().unwrap().extend(waiting);
    }

    /// Dials every realm pair whose drawer both endpoints participate in, across every active link
    /// in `self.links`: `from`'s realm proxy device for the drawer dials `to`'s. Idempotent.
    async fn dial_realms(&self) {
        let drawers = self.drawer_realms.lock().unwrap().clone();
        for (drawer, participants) in drawers {
            for &(from, to) in &self.links {
                if !participants.contains(&from) || !participants.contains(&to) {
                    continue;
                }
                if !self.is_running(from) || !self.is_running(to) {
                    continue;
                }
                let (from_node, to_node) = (self.node(from), self.node(to));
                let from_card = from_node.core.realm_card(drawer).await.unwrap();
                let to_card = to_node.core.realm_card(drawer).await.unwrap();
                from_node
                    .core
                    .peers
                    .as_ref()
                    .unwrap()
                    .introduce_realm(to_card.clone())
                    .await
                    .unwrap();
                to_node
                    .core
                    .peers
                    .as_ref()
                    .unwrap()
                    .introduce_realm(from_card)
                    .await
                    .unwrap();
                let device = from_node
                    .core
                    .drawers
                    .drawers
                    .realm(drawer)
                    .await
                    .unwrap()
                    .device;
                from_node
                    .core
                    .peers
                    .as_ref()
                    .unwrap()
                    .connect_realm(to_node.core.peers.as_ref().unwrap().addr(), device, to_card)
                    .await
                    .unwrap();
            }
        }
    }

    fn command(&self, what: &str) -> CommandId {
        let ordinal = self.commands.fetch_add(1, Ordering::Relaxed);
        CommandId::try_from(format!("{what}-{ordinal}")).unwrap()
    }

    /// Every drawer a running node was admitted to and does not follow yet is followed if its
    /// descriptor has arrived.
    async fn follow_invited(&self) {
        self.settle_admissions().await;
        let invited = self.invited.lock().unwrap().clone();
        for (index, drawer) in invited {
            if self.is_running(index) {
                self.follows(index, &drawer).await;
            }
        }
    }

    /// Whether node `index` follows `drawer` in its listing: a node follows a drawer once its
    /// admission and the descriptor have reached it, which its drawer service notices on its own
    /// (it holds an interest in the descriptor from [`PrepareAdmission`]). `false` until then.
    pub(super) async fn follows(&self, index: usize, drawer: &SharedDrawer) -> bool {
        if index == drawer.owner
            || self
                .followed
                .lock()
                .unwrap()
                .contains(&(index, drawer.id()))
        {
            return true;
        }
        let held = self
            .node(index)
            .core
            .drawers
            .drawers
            .held_drawers()
            .await
            .unwrap()
            .iter()
            .any(|held| held.drawer == drawer.id());
        if held {
            self.followed.lock().unwrap().insert((index, drawer.id()));
        }
        held
    }

    /// A note in `drawer`, created by node `index`, with `text` in its `main` field.
    pub(super) async fn create_note(
        &self,
        index: usize,
        drawer: &SharedDrawer,
        text: &str,
    ) -> DocId {
        self.try_create_note(index, drawer, text)
            .await
            .unwrap_or_else(|| {
                panic!(
                    "{} was refused a note in {}",
                    self.members[index].nickname,
                    drawer.id()
                )
            })
    }

    /// [`Cluster::create_note`], or `None` when node `index` is refused: a node admitted to a
    /// drawer is refused creating in it until the drawer's records have reached it.
    pub(super) async fn try_create_note(
        &self,
        index: usize,
        drawer: &SharedDrawer,
        text: &str,
    ) -> Option<DocId> {
        if !self.follows(index, drawer).await {
            return None;
        }
        let node = self.node(index);
        let placement = drawer.placement();
        let capability = capability(
            node,
            DocScope {
                create: BTreeSet::from([placement.clone()]),
                ..DocScope::default()
            },
        )
        .await;
        match node
            .core
            .docs
            .client
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability,
                    command: self.command("create-note"),
                    placement,
                    datums: BTreeMap::from([(
                        field_key("main"),
                        json!({"$type": NOTE, "value": text}),
                    )]),
                },
            )
            .await
        {
            Ok(receipt) => Some(receipt.doc_id),
            Err(ClientError::Method(big_cabinet_core::doc::DocsError::Denied)) => None,
            Err(error) => panic!(
                "creating a note on {}: {error:?}",
                self.members[index].nickname
            ),
        }
    }

    pub(super) async fn note_is_writable(&self, index: usize, doc: &DocId) -> bool {
        writable_drawer(self.node(index), doc).await.is_some()
    }

    /// `None` while the node cannot read the document yet: it does not have it, or has it but has
    /// not materialized it (a restarted node loads documents lazily).
    pub(super) async fn read_note(&self, index: usize, doc: &DocId) -> Option<Note> {
        let node = self.node(index);
        let minted = try_mint_capability(
            node,
            Authorization::identity(node.core.drawers_actor.capability),
            DocScope {
                read: DocScope::read_all([doc.clone()]),
                ..DocScope::default()
            },
        )
        .await;
        let capability = match minted {
            Ok(capability) => capability,
            Err(ClientError::Method(big_cabinet_core::doc::DocsError::Denied)) => return None,
            Err(error) => panic!(
                "minting a read of {doc} on {}: {error:?}",
                self.members[index].nickname
            ),
        };
        match node
            .core
            .docs
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: None,
                    optimistic: false,
                },
            )
            .await
        {
            Ok(read) => Some(Note(read)),
            Err(ClientError::Method(
                big_cabinet_core::doc::DocsError::DocNotFound { .. }
                | big_cabinet_core::doc::DocsError::Pending { .. },
            )) => None,
            Err(error) => panic!(
                "reading {doc} on {}: {error:?}",
                self.members[index].nickname
            ),
        }
    }

    /// Writes `field` on top of what node `index` currently has.
    pub(super) async fn update_note(&self, index: usize, doc: &DocId, field: &str, text: &str) {
        self.write(index, doc, WriteMode::AtCurrent, field, text)
            .await;
    }

    /// Writes `field` on top of the state `base` read, so it is concurrent with every write made
    /// since, wherever it was made.
    pub(super) async fn update_note_from(
        &self,
        index: usize,
        doc: &DocId,
        base: &Note,
        field: &str,
        text: &str,
    ) {
        let mode = WriteMode::AtHeads {
            heads: base.0.heads.clone(),
        };
        self.write(index, doc, mode, field, text).await;
    }

    async fn write(&self, index: usize, doc: &DocId, mode: WriteMode, field: &str, text: &str) {
        let node = self.node(index);
        let capability = capability(
            node,
            DocScope {
                write: std::collections::BTreeMap::from([(
                    doc.clone(),
                    big_cabinet_core::doc::DatumKinds::All,
                )]),
                ..DocScope::default()
            },
        )
        .await;
        node.core
            .docs
            .client
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability,
                    command: Some(self.command("update-note")),
                    drawer: written_drawer(node, doc).await,
                    doc_id: doc.clone(),
                    mode,
                    set: BTreeMap::from([(
                        field_key(field),
                        json!({"$type": NOTE, "value": text}),
                    )]),
                    remove: BTreeSet::new(),
                },
            )
            .await
            .unwrap();
    }

    /// A branch of `doc` at node `index`'s current state, in `drawer`.
    pub(super) async fn branch_note(
        &self,
        index: usize,
        doc: &DocId,
        drawer: &SharedDrawer,
        path: &str,
    ) -> DocId {
        let node = self.node(index);
        let placement = drawer.placement();
        let capability = capability(
            node,
            DocScope {
                read: DocScope::read_all([doc.clone()]),
                // A branch is announced on its origin, so it takes write access there too.
                write: std::collections::BTreeMap::from([(
                    doc.clone(),
                    big_cabinet_core::doc::DatumKinds::All,
                )]),
                create: BTreeSet::from([placement.clone()]),
                ..DocScope::default()
            },
        )
        .await;
        node.core
            .docs
            .client
            .call(
                RequestContext::root(),
                BranchDoc {
                    capability,
                    command: self.command("branch-note"),
                    doc_id: doc.clone(),
                    at: At::Current,
                    path: path.to_owned(),
                    stealth: false,
                    placement,
                },
            )
            .await
            .unwrap()
            .doc_id
    }

    /// Merges node `index`'s current `source` into `target`.
    pub(super) async fn merge_note(&self, index: usize, source: &DocId, target: &DocId) {
        let node = self.node(index);
        let capability = capability(
            node,
            DocScope {
                read: DocScope::read_all([source.clone()]),
                write: std::collections::BTreeMap::from([(
                    target.clone(),
                    big_cabinet_core::doc::DatumKinds::All,
                )]),
                ..DocScope::default()
            },
        )
        .await;
        node.core
            .docs
            .client
            .call(
                RequestContext::root(),
                MergeDoc {
                    capability,
                    command: Some(self.command("merge-note")),
                    drawer: written_drawer(node, target).await,
                    source_id: source.clone(),
                    at: At::Current,
                    target_id: target.clone(),
                },
            )
            .await
            .unwrap();
    }

    /// Waits until `condition` holds, re-checking it whenever a node reports a peers event or
    /// its datum index advances. It is checked first, so a condition that already holds returns
    /// at once. There are no sleeps: a condition nothing will ever satisfy runs into nextest's
    /// hard timeout.
    pub(super) async fn until(&self, condition: impl AsyncFn(&Self) -> bool) {
        loop {
            self.follow_invited().await;
            if condition(self).await {
                return;
            }
            self.wake.notified().await;
        }
    }

    /// Waits until every running node reads `doc` with the same heads and returns that state's
    /// notes in node order.
    pub(super) async fn converged(&self, doc: &DocId) -> Vec<Note> {
        tracing::info!(%doc, "STEP awaiting convergence");
        self.until(async |cluster| {
            let mut heads = Vec::new();
            for index in cluster.running() {
                let Some(note) = cluster.read_note(index, doc).await else {
                    return false;
                };
                heads.push(note.0.heads);
            }
            heads.windows(2).all(|pair| pair[0] == pair[1])
        })
        .await;
        let mut notes = Vec::new();
        for index in self.running() {
            notes.push(self.read_note(index, doc).await.unwrap());
        }
        notes
    }

    pub(super) fn running(&self) -> Vec<usize> {
        (0..self.members.len())
            .filter(|index| self.is_running(*index))
            .collect()
    }

    /// Waits until node `index` can read `doc` with `field` equal to `text`.
    pub(super) async fn note_is(&self, index: usize, doc: &DocId, field: &str, text: &str) {
        tracing::info!(node = self.members[index].nickname, %doc, field, text, "STEP awaiting note");
        self.until(async |cluster| {
            cluster
                .read_note(index, doc)
                .await
                .and_then(|note| note.text(field))
                .as_deref()
                == Some(text)
        })
        .await;
    }
}
