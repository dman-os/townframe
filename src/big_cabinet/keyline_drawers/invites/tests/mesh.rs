//! The in-memory wire between independent test hives. The mailbox owns both the
//! serving nodes and their connections, so close cannot race a half-attached link.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Weak;

use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_hive::Connection;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::individual::id::IndividualId;
use sqlite_rs::Database;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::hive::Hive;
use crate::keyline_drawers::host::RealmObserver;
use crate::keyline_drawers::invites::InviteFuture;
use crate::keyline_drawers::invites::InviteNetwork;
use crate::keyline_drawers::realm::Realm;

mod moderation;

type Peer = (usize, IndividualId);

struct Served {
    node: ServingNode<Database>,
    links: Vec<Connection>,
}

impl Served {
    async fn close(self) {
        for conn in self.links {
            self.node.close_connection(&conn).await;
        }
        self.node.shutdown().await;
    }
}

enum Command {
    Serve {
        peer: Peer,
        hive: Arc<Hive>,
        graph_only: bool,
        done: oneshot::Sender<()>,
    },
    Unserve(Peer, oneshot::Sender<()>),
    ShutdownSite(usize, oneshot::Sender<()>),
    Connect {
        from: Peer,
        destinations: Vec<Peer>,
        done: oneshot::Sender<Result<(), String>>,
    },
}

pub(in crate::keyline_drawers) struct Mesh {
    tx: mpsc::Sender<Command>,
    task: tokio::task::JoinHandle<()>,
}

impl Mesh {
    pub(in crate::keyline_drawers) fn start() -> Self {
        let (tx, mut rx) = mpsc::channel(16);
        let task = tokio::spawn(async move {
            let mut served = BTreeMap::<Peer, Served>::new();
            while let Some(command) = rx.recv().await {
                match command {
                    Command::Serve {
                        peer,
                        hive,
                        graph_only,
                        done,
                    } => {
                        if let std::collections::btree_map::Entry::Vacant(slot) = served.entry(peer)
                        {
                            let mut node = hive.serve(peer.1).await.expect("serves individual");
                            if graph_only {
                                node.restrict_replication();
                            }
                            slot.insert(Served {
                                node,
                                links: Vec::new(),
                            });
                        }
                        done.send(()).expect("serve awaits completion");
                    }
                    Command::Unserve(peer, done) => {
                        if let Some(serving) = served.remove(&peer) {
                            serving.close().await;
                        }
                        done.send(()).expect("unserve awaits completion");
                    }
                    Command::ShutdownSite(site, done) => {
                        for (_, serving) in served.extract_if(.., |(at, _), _| *at == site) {
                            serving.close().await;
                        }
                        done.send(()).expect("site shutdown awaits completion");
                    }
                    Command::Connect {
                        from,
                        destinations,
                        done,
                    } => {
                        let result = Self::connect(&mut served, from, destinations).await;
                        // The follow driver aborts in-flight dial tasks on shutdown; a cancelled
                        // dial's receiver may be gone, and that is not a mesh failure.
                        if done.send(result).is_err() {
                            tracing::trace!(
                                "a cancelled invite dial dropped its completion receiver"
                            );
                        }
                    }
                }
            }
            assert!(served.is_empty(), "all sites shut down before the mesh");
        });
        Self { tx, task }
    }

    async fn connect(
        served: &mut BTreeMap<Peer, Served>,
        from: Peer,
        destinations: Vec<Peer>,
    ) -> Result<(), String> {
        let ours = served.get(&from).ok_or("local individual is not served")?;
        let (to, remote) = destinations
            .into_iter()
            .find_map(|peer| Some((peer, served.get(&peer)?)))
            .ok_or("no reachable mesh peer")?;
        let (dialed, accepted) = big_hive::connect_in_memory(&ours.node, &remote.node).await;
        served.get_mut(&from).unwrap().links.push(dialed);
        served.get_mut(&to).unwrap().links.push(accepted);
        Ok(())
    }

    pub(super) fn endpoint(&self, site: usize, hive: &Arc<Hive>) -> MeshEndpoint {
        MeshEndpoint {
            site,
            hive: Arc::downgrade(hive),
            tx: self.tx.clone(),
        }
    }

    pub(in crate::keyline_drawers) async fn shutdown(self) {
        drop(self.tx);
        self.task.await.expect("mesh shuts down cleanly");
    }
}

pub(in crate::keyline_drawers) struct MeshEndpoint {
    pub(in crate::keyline_drawers) site: usize,
    hive: Weak<Hive>,
    tx: mpsc::Sender<Command>,
}

impl MeshEndpoint {
    pub(in crate::keyline_drawers) fn addr(site: usize) -> DnodeAddress {
        DnodeAddress::iroh(format!("node-{site}.local")).unwrap()
    }

    fn site_of(addr: &DnodeAddress) -> Option<usize> {
        addr.target()
            .strip_prefix("node-")?
            .strip_suffix(".local")?
            .parse()
            .ok()
    }

    async fn request<T>(&self, command: impl FnOnce(oneshot::Sender<T>) -> Command) -> T {
        let (done, result) = oneshot::channel();
        assert!(
            self.tx.send(command(done)).await.is_ok(),
            "mesh outlives sites"
        );
        result.await.expect("mesh handled the command")
    }

    pub(in crate::keyline_drawers) async fn serve(&self, individual: IndividualId) {
        self.start_serving(individual, false).await;
    }

    pub(super) async fn serve_graph_only(&self, individual: IndividualId) {
        self.start_serving(individual, true).await;
    }

    async fn start_serving(&self, individual: IndividualId, graph_only: bool) {
        let hive = self.hive.upgrade().expect("hive outlives endpoint");
        self.request(|done| Command::Serve {
            peer: (self.site, individual),
            hive,
            graph_only,
            done,
        })
        .await;
    }

    pub(in crate::keyline_drawers) async fn unserve(&self, individual: IndividualId) {
        self.request(|done| Command::Unserve((self.site, individual), done))
            .await;
    }

    pub(super) async fn shutdown_all(&self) {
        self.request(|done| Command::ShutdownSite(self.site, done))
            .await;
    }
}

impl RealmObserver for MeshEndpoint {
    fn minted<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        self.serve(realm.device).boxed()
    }

    fn forgotten<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        self.unserve(realm.device).boxed()
    }

    fn serve_individual(&self, individual: IndividualId) -> BoxFuture<'_, ()> {
        self.serve(individual).boxed()
    }

    fn unserve_individual(&self, individual: IndividualId) -> BoxFuture<'_, ()> {
        self.unserve(individual).boxed()
    }
}

impl InviteNetwork for MeshEndpoint {
    fn local_addresses(&self) -> InviteFuture<'_, Vec<DnodeAddress>> {
        Box::pin(async { vec![Self::addr(self.site)] })
    }

    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let local_vk = ed25519_dalek::VerifyingKey::from_bytes(&local.0)
                .map_err(|e| format!("local key: {e}"))?;
            let local_id =
                IndividualId::try_from(local_vk).map_err(|e| format!("local individual: {e}"))?;
            let remote_id = ContactCard::from_bytes(peer_card)
                .map_err(|e| format!("peer card: {e}"))?
                .id();
            let destinations = addresses
                .iter()
                .filter_map(Self::site_of)
                .map(|site| (site, remote_id))
                .collect();
            self.request(|done| Command::Connect {
                from: (self.site, local_id),
                destinations,
                done,
            })
            .await
        })
    }
}
