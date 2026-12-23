//! Optional deny-by-default restriction on one serving individual's content path.
//! The pump changes the set after checking the current session. Keyline still applies.
use crate::sedimentree::Error;
use keyhive_crypto::identifier::Identifier;
use sedimentree_core::id::SedimentreeId;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use subduction_core::peer::id::PeerId;
use tokio::sync::Semaphore;
use tokio::sync::watch;

type Documents = BTreeSet<[u8; 32]>;
#[derive(Default)]
struct State {
    peers: BTreeMap<[u8; 32], Arc<Documents>>,
    budget: Option<Arc<Budget>>,
    active: std::sync::Weak<Permit>,
}
struct Budget {
    trees: BTreeSet<SedimentreeId>,
    bytes: u64,
    blocked: watch::Sender<bool>,
}
impl Budget {
    async fn fits(&self, tx: &impl sqlite_rs::QueryExecutor) -> Result<bool, Error> {
        // Keep both lists below SQLite's variable limit even for large drawers.
        let mut remaining = self.bytes;
        for trees in self.trees.iter().collect::<Vec<_>>().chunks(12_000) {
            let mut query = sqlite_rs::Sql::new(
                "SELECT COALESCE(SUM(size), 0)
  FROM (SELECT length(signed) + length(blob) AS size
          FROM sedimentree_commits
         WHERE tree_id IN ",
            );
            query
                .bind_list(trees.iter().map(|t| t.as_bytes().to_vec()))
                .push(
                    "
         UNION ALL
        SELECT length(signed) + length(blob) AS size
          FROM sedimentree_fragments
         WHERE tree_id IN ",
                )
                .bind_list(trees.iter().map(|t| t.as_bytes().to_vec()))
                .push(")");
            let retained: u64 = query.query(tx).await?.one()?;
            let Some(left) = remaining.checked_sub(retained) else {
                return Ok(false);
            };
            remaining = left;
        }
        Ok(true)
    }
}
struct Gate {
    state: Mutex<State>,
    /// A dropped driver may have already queued a mutation. The task, not
    /// its waiter, owns the slot until Subduction acknowledges the last write.
    pending: Mutex<Option<n0_future::task::JoinHandle<()>>>,
    slot: Arc<Semaphore>,
}
struct Permit {
    peer: PeerId,
    route: Arc<Documents>,
    tree: SedimentreeId,
    budget: Arc<Budget>,
}
// Subduction authorizes each response inside sync_with_peer, then hands
// save_batch to its separate mutation worker. Check the scoped permit at
// authorization (an unsolicited push cannot borrow it), and its weak lease
// in the writer. Dropping the round invalidates even an admitted write.
tokio::task_local! {static PULL:std::sync::Weak<Permit>;}

#[derive(Default, Clone)]
pub(crate) struct Selection(Arc<OnceLock<Gate>>);
impl Selection {
    pub(crate) fn restrict(&self) {
        assert!(
            self.0
                .set(Gate {
                    state: Mutex::default(),
                    pending: Default::default(),
                    slot: Arc::new(Semaphore::new(1))
                })
                .is_ok(),
            "restrict once before serving"
        );
    }
    pub(crate) fn slot(&self) -> Arc<Semaphore> {
        Arc::clone(&self.0.get().expect("controlled mode").slot)
    }
    pub(crate) fn restricted(&self) -> bool {
        self.0.get().is_some()
    }
    pub(crate) fn replace(&self, peer: PeerId, docs: Documents) -> Documents {
        let mut state = self.0.get().expect("controlled mode").state.lock().unwrap();
        let map = &mut state.peers;
        if map
            .get(peer.as_bytes())
            .is_some_and(|previous| **previous == docs)
        {
            return docs;
        }
        if docs.is_empty() {
            map.remove(peer.as_bytes())
        } else {
            map.insert(*peer.as_bytes(), Arc::new(docs))
        }
        .map(Arc::unwrap_or_clone)
        .unwrap_or_default()
    }
    #[cfg(test)]
    pub(crate) fn selected(&self, peer: PeerId) -> Documents {
        self.0
            .get()
            .expect("controlled mode")
            .state
            .lock()
            .unwrap()
            .peers
            .get(peer.as_bytes())
            .map(|docs| (**docs).clone())
            .unwrap_or_default()
    }
    pub(crate) fn permits(&self, peer: Identifier, doc: Identifier) -> bool {
        self.0.get().is_none_or(|gate| {
            gate.state
                .lock()
                .unwrap()
                .peers
                .get(&peer.to_bytes())
                .is_some_and(|docs| docs.contains(&doc.to_bytes()))
        })
    }
    pub(crate) async fn budget<D: sqlite_rs::SqliteDb>(
        &self,
        db: &D,
        trees: BTreeSet<SedimentreeId>,
        bytes: u64,
    ) -> watch::Receiver<bool> {
        let (blocked, rx) = watch::channel(false);
        let budget = Arc::new(Budget {
            trees,
            bytes,
            blocked,
        });
        {
            let mut state = self.0.get().expect("controlled mode").state.lock().unwrap();
            if let Some(current) = &state.budget
                && current.trees == budget.trees
                && current.bytes == bytes
            {
                return current.blocked.subscribe();
            }
            state.budget = Some(Arc::clone(&budget));
        }
        // A new pin reservation can reduce headroom even without a history write.
        let tx = db.begin_read().await.unwrap();
        if !budget.fits(&tx).await.unwrap() {
            budget.blocked.send_replace(true);
        }
        D::end_read(tx).await.unwrap();
        rx
    }
    pub(crate) async fn drain(&self) {
        if let Some(gate) = self.0.get() {
            let pending = gate.pending.lock().unwrap().take();
            if let Some(previous) = pending {
                previous.await.unwrap();
            }
        }
    }
    pub(crate) async fn round<T: Send + 'static>(
        &self,
        peer: PeerId,
        tree: SedimentreeId,
        fetch: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, Error> {
        let Some(gate) = self.0.get() else {
            return Ok(fetch.await);
        };
        let route = gate
            .state
            .lock()
            .unwrap()
            .peers
            .get(peer.as_bytes())
            .cloned()
            .ok_or(Error::Admission)?;
        let slot = Arc::clone(&gate.slot).acquire_owned().await.unwrap();
        self.drain().await;
        let permit = {
            let mut state = gate.state.lock().unwrap();
            if !route.contains(tree.as_bytes())
                || !state
                    .peers
                    .get(peer.as_bytes())
                    .is_some_and(|current| Arc::ptr_eq(current, &route))
            {
                return Err(Error::Admission);
            }
            let budget = state.budget.clone().ok_or(Error::Admission)?;
            if *budget.blocked.borrow() || !budget.trees.contains(&tree) {
                return Err(Error::Admission);
            }
            let permit = Arc::new(Permit {
                peer,
                tree,
                route,
                budget,
            });
            state.active = Arc::downgrade(&permit);
            permit
        };
        // The waiter owns the only strong permit. Its cancellation fences the
        // writer immediately; the gate owns the call through its mutation ack.
        let (reply, answer) = tokio::sync::oneshot::channel();
        {
            let mut pending = gate.pending.lock().unwrap();
            *pending = Some(n0_future::task::spawn(PULL.scope(
                Arc::downgrade(&permit),
                async move {
                    let result = fetch.await;
                    if reply.send(result).is_err() {
                        tracing::trace!("controlled pull waiter cancelled");
                    }
                    drop(slot);
                },
            )));
        }
        Ok(answer.await.expect("drained pull sent its result"))
    }

    pub(super) fn accepts_put(&self, peer: PeerId, tree: SedimentreeId) -> bool {
        self.0.get().is_none_or(|gate| {
            PULL.try_with(|lease| {
                let Some(permit) = lease.upgrade() else {
                    return false;
                };
                permit.peer == peer
                    && permit.tree == tree
                    && gate.state.lock().unwrap().active.ptr_eq(lease)
            })
            .unwrap_or(false)
        })
    }

    /// Executed under the saving SQLite writer. Reject a retired route even if
    /// its replacement names the same peer, tree and limits. Count the actual
    /// signed records and blobs, not advertised heads or a peer's estimate.
    pub(crate) async fn admit(
        &self,
        tx: &impl sqlite_rs::QueryExecutor,
        tree: SedimentreeId,
        received: u64,
    ) -> Result<(), Error> {
        let Some(gate) = self.0.get() else {
            return Ok(());
        };
        let lease = std::sync::Weak::clone(&gate.state.lock().unwrap().active);
        let budget = Arc::clone(&lease.upgrade().ok_or(Error::Admission)?.budget);
        let accepted = received <= budget.bytes && budget.fits(tx).await?;
        let state = gate.state.lock().unwrap();
        let pull = lease.upgrade().ok_or(Error::Admission)?;
        if pull.tree != tree
            || !state.active.ptr_eq(&lease)
            || !state
                .peers
                .get(pull.peer.as_bytes())
                .is_some_and(|route| Arc::ptr_eq(route, &pull.route))
            || !state
                .budget
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &budget))
        {
            return Err(Error::Admission);
        }
        if !accepted {
            budget.blocked.send_replace(true);
            return Err(Error::Admission);
        }
        Ok(())
    }
}
