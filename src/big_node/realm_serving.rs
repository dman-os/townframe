//! The node's realms on the network (ADR 073 section 7): one [`ServingNode`] per realm device, all on
//! the node's one iroh endpoint, so a peer reaches a realm by its device and a sync session for a
//! drawer is held between the two nodes' devices for that drawer. A device is served from the moment
//! its realm exists ([`RealmObserver::minted`]), whether the peers service runs yet or not, and the
//! node's identity individual plays no part in any of it.

use std::collections::BTreeMap;
use std::sync::Arc;

use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::host::RealmObserver;
use big_cabinet::keyline_drawers::realm::Realm;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use sqlite_rs::Database;

use crate::peers::Peers;

pub(crate) struct RealmServing {
    /// Weak: the hive's shutdown counts its references, and this observer outlives the drawer service.
    hive: std::sync::Weak<Hive>,
    servings: tokio::sync::Mutex<BTreeMap<IndividualId, Arc<ServingNode<Database>>>>,
    /// The peers service, once it runs: a realm minted after it starts is added to its endpoint.
    peers: std::sync::OnceLock<Peers>,
}

impl RealmServing {
    pub(crate) fn new(hive: Arc<Hive>) -> Arc<Self> {
        Arc::new(Self {
            hive: Arc::downgrade(&hive),
            servings: Default::default(),
            peers: std::sync::OnceLock::new(),
        })
    }

    /// Every serving node of a realm device, in device order.
    pub(crate) async fn all(&self) -> Vec<Arc<ServingNode<Database>>> {
        self.servings.lock().await.values().cloned().collect()
    }

    /// The peers service now runs: realms minted from here on are added to its endpoint.
    pub(crate) fn attach(&self, peers: Peers) {
        assert!(self.peers.set(peers).is_ok(), "the peers service attaches once");
    }

    /// Stop serving every realm device. The peers service has already taken them off its endpoint.
    pub(crate) async fn shutdown(&self) {
        let servings = std::mem::take(&mut *self.servings.lock().await);
        for (_, serving) in servings {
            Arc::into_inner(serving)
                .expect("the peers service stopped before the realm servings")
                .shutdown()
                .await;
        }
    }
}

impl RealmObserver for RealmServing {
    fn minted<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        async move {
            let mut servings = self.servings.lock().await;
            if servings.contains_key(&realm.device) {
                return;
            }
            let serving = Arc::new(
                self.hive
                    .upgrade()
                    .expect("the hive outlives its realms")
                    .serve(realm.device)
                    .await
                    .expect("a realm's keys are in the keyring"),
            );
            servings.insert(realm.device, Arc::clone(&serving));
            if let Some(peers) = self.peers.get() {
                peers.serve(serving);
            }
        }
        .boxed()
    }

    fn forgotten<'a>(&'a self, realm: &'a Realm) -> BoxFuture<'a, ()> {
        async move {
            let Some(serving) = self.servings.lock().await.remove(&realm.device) else {
                return;
            };
            if let Some(peers) = self.peers.get() {
                peers.unserve(realm.device).await;
            }
            Arc::into_inner(serving)
                .expect("the peers service took the realm off its endpoint")
                .shutdown()
                .await;
        }
        .boxed()
    }
}
