//! The node's realms and standalone invite individuals on the network (ADR 073 section 7, ADR 077):
//! one [`ServingNode`] per served individual, all on the node's one iroh endpoint, so a peer
//! reaches each realm or invite principal by its own individual and the node's identity individual
//! plays no part in any of it.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::host::RealmObserver;
use big_cabinet::keyline_drawers::realm::Realm;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::peers::Peers;

enum Command {
    Serve {
        individual: IndividualId,
        resp: oneshot::Sender<()>,
    },
    Unserve {
        individual: IndividualId,
        resp: oneshot::Sender<()>,
    },
    /// Forget every recorded dial of `individual`: it lost the realm that justified the session.
    ForgetDial {
        individual: IndividualId,
        resp: oneshot::Sender<()>,
    },
    /// Forget `local`'s recorded dial to `peer`: that member left `local`'s realm.
    ForgetSession {
        local: IndividualId,
        peer: Identifier,
        resp: oneshot::Sender<()>,
    },
    Attach {
        peers: Peers,
        resp: oneshot::Sender<Vec<Arc<ServingNode<Database>>>>,
    },
    Shutdown {
        resp: oneshot::Sender<()>,
    },
}

pub(crate) struct RealmServing {
    commands: mpsc::UnboundedSender<Command>,
}

impl RealmServing {
    pub(crate) fn new(hive: Arc<Hive>) -> Arc<Self> {
        let (commands, rx) = mpsc::unbounded_channel();
        let weak_hive = Arc::downgrade(&hive);
        n0_future::task::spawn(run_actor(weak_hive, rx));
        Arc::new(Self { commands })
    }

    /// Attach the running peers service and atomically return every serving node already active so
    /// the endpoint serves both earlier and future individuals once.
    pub(crate) async fn attach(&self, peers: Peers) -> Vec<Arc<ServingNode<Database>>> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Attach { peers, resp })
            .expect("realm serving outlives peers boot");
        answer.await.expect("realm serving answers attach")
    }

    /// Stop serving every realm and invite individual. The peers service has already taken them off
    /// its endpoint.
    pub(crate) async fn shutdown(&self) {
        let (resp, answer) = oneshot::channel();
        if self.commands.send(Command::Shutdown { resp }).is_ok() {
            answer.await.expect("realm serving finishes shutdown");
        }
    }

    async fn serve(&self, individual: IndividualId) {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Serve { individual, resp })
            .expect("realm serving outlives drawer host");
        answer.await.expect("realm serving answers serve");
    }

    async fn unserve(&self, individual: IndividualId) {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Unserve { individual, resp })
            .expect("realm serving outlives drawer host");
        answer.await.expect("realm serving answers unserve");
    }

    async fn forget(&self, individual: IndividualId) {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::ForgetDial { individual, resp })
            .expect("realm serving outlives drawer host");
        answer.await.expect("realm serving answers forget");
    }

    async fn forget_session(&self, local: IndividualId, peer: Identifier) {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::ForgetSession { local, peer, resp })
            .expect("realm serving outlives drawer host");
        answer.await.expect("realm serving answers forget session");
    }
}

async fn run_actor(hive: std::sync::Weak<Hive>, mut rx: mpsc::UnboundedReceiver<Command>) {
    let mut servings: BTreeMap<IndividualId, Arc<ServingNode<Database>>> = BTreeMap::new();
    let mut peers: Option<Peers> = None;
    while let Some(command) = rx.recv().await {
        // A cancelled caller can drop the receipt; an accepted command still completes.
        match command {
            Command::Serve { individual, resp } => {
                if let Entry::Vacant(entry) = servings.entry(individual) {
                    let serving = Arc::new(
                        hive.upgrade()
                            .expect("the hive outlives its realms")
                            .serve(individual)
                            .await
                            .expect("an individual's keys are in the keyring"),
                    );
                    entry.insert(Arc::clone(&serving));
                    if let Some(peers) = &peers {
                        peers.serve(serving).await;
                    }
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%individual, "realm serve caller stopped waiting for its receipt");
                }
            }
            Command::Unserve { individual, resp } => {
                if let Some(serving) = servings.remove(&individual) {
                    if let Some(peers) = &peers {
                        peers.unserve(individual).await;
                    }
                    Arc::into_inner(serving)
                        .expect("the peers service took the individual off its endpoint")
                        .shutdown()
                        .await;
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%individual, "realm unserve caller stopped waiting for its receipt");
                }
            }
            Command::ForgetDial { individual, resp } => {
                if let Some(peers) = &peers {
                    peers
                        .forget_realm_dial(individual)
                        .await
                        .expect("the node's dial table is writable");
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%individual, "realm forget caller stopped waiting for its receipt");
                }
            }
            Command::ForgetSession { local, peer, resp } => {
                if let Some(peers) = &peers {
                    peers
                        .forget_realm_session(local, peer)
                        .await
                        .expect("the node's dial table is writable");
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%local, %peer, "realm forget-session caller stopped waiting for its receipt");
                }
            }
            Command::Attach {
                peers: attached,
                resp,
            } => {
                assert!(
                    peers.replace(attached).is_none(),
                    "the peers service attaches once"
                );
                let existing = servings.values().cloned().collect();
                drop(resp.send(existing));
            }
            Command::Shutdown { resp } => {
                for (_, serving) in std::mem::take(&mut servings) {
                    Arc::into_inner(serving)
                        .expect("the peers service stopped before the realm servings")
                        .shutdown()
                        .await;
                }
                drop(hive);
                if resp.send(()).is_err() {
                    tracing::trace!("realm shutdown caller stopped waiting for its receipt");
                }
                break;
            }
        }
    }
}

impl RealmObserver for RealmServing {
    fn minted<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        self.serve(realm.device).boxed()
    }

    fn forgotten<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        async move {
            // A forgotten realm loses its session for good: the recorded dial goes before the
            // serving, so a reboot cannot bring the connection back.
            self.forget(realm.device).await;
            self.unserve(realm.device).await;
        }
        .boxed()
    }

    fn revoked<'a>(&'a self, realm: &'a Realm, peer: &'a Identifier) -> BoxFuture<'a, ()> {
        async move {
            // The member left the drawer: the realm's own session with it is done, while its
            // sessions with the members that remain still stand.
            self.forget_session(realm.device, *peer).await;
        }
        .boxed()
    }

    fn serve_individual<'a>(&'a self, individual: IndividualId) -> BoxFuture<'a, ()> {
        self.serve(individual).boxed()
    }

    fn unserve_individual<'a>(&'a self, individual: IndividualId) -> BoxFuture<'a, ()> {
        async move {
            // A standalone individual is transient by construction: the invite reader, an unbound
            // proxy the usher gave up. Whatever dial brought it up must not outlive its serving,
            // or a reboot would keep dialing as an individual this node no longer serves.
            self.forget(individual).await;
            self.unserve(individual).await;
        }
        .boxed()
    }
}
