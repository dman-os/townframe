//! Optional deny-by-default restriction on one serving individual's content path.
//! Live session selections authorize serving. Only their funded subset drives pulls.
//! Neither set confers standing: Keyline still checks both principals on each request.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use keyhive_crypto::identifier::Identifier;
use sedimentree_core::id::SedimentreeId;
use subduction_core::peer::id::PeerId;
use tokio::sync::Semaphore;
use tokio::sync::watch;

use crate::sedimentree::Error;

type Documents = BTreeSet<[u8; 32]>;
#[derive(Default)]
struct State {
    serving: BTreeMap<[u8; 32], Arc<Documents>>,
    pulls: BTreeMap<[u8; 32], Arc<Documents>>,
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
    changed: tokio::sync::Notify,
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
                    changed: Default::default(),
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

    /// The driver is being discarded. A replacement inherits neither permission.
    pub(crate) fn clear(&self, peer: PeerId) {
        let mut state = self.0.get().expect("controlled mode").state.lock().unwrap();
        state.serving.remove(peer.as_bytes());
        state.pulls.remove(peer.as_bytes());
    }

    /// Install a new selection (or keep the current one for a budget change)
    /// and retire obsolete pull permits under the same lock as writer admission.
    /// The pump applies the returned delta to the driver. Never infer serving
    /// permission from a budget: it can include another peer's bootstrap descriptor.
    pub(crate) fn route(
        &self,
        peer: PeerId,
        selection: Option<Documents>,
    ) -> Option<(Arc<Documents>, Arc<Documents>)> {
        let mut state = self.0.get().expect("controlled mode").state.lock().unwrap();
        let key = peer.as_bytes();
        if let Some(docs) = selection {
            if docs.is_empty() {
                state.serving.remove(key);
            } else {
                state.serving.insert(*key, Arc::new(docs));
            }
        }
        let next = match (state.serving.get(key), &state.budget) {
            (Some(docs), Some(budget)) if !*budget.blocked.borrow() => {
                let funded = |doc: &[u8; 32]| budget.trees.contains(&SedimentreeId::new(*doc));
                if docs.iter().all(funded) {
                    Arc::clone(docs)
                } else {
                    Arc::new(docs.iter().copied().filter(funded).collect())
                }
            }
            _ => return state.pulls.remove(key).map(|old| (old, Arc::default())),
        };
        if state
            .pulls
            .get(key)
            .map_or(next.is_empty(), |old| old == &next)
        {
            return None;
        }
        let old = if next.is_empty() {
            state.pulls.remove(key)
        } else {
            state.pulls.insert(*key, Arc::clone(&next))
        };
        Some((old.unwrap_or_default(), next))
    }

    pub(crate) async fn budget_changed(&self) {
        match self.0.get() {
            Some(gate) => gate.changed.notified().await,
            None => std::future::pending().await,
        }
    }
    #[cfg(test)]
    pub(crate) fn selected(&self, peer: PeerId) -> Documents {
        self.0
            .get()
            .expect("controlled mode")
            .state
            .lock()
            .unwrap()
            .pulls
            .get(peer.as_bytes())
            .map(|docs| (**docs).clone())
            .unwrap_or_default()
    }
    pub(crate) fn serves(&self, peer: Identifier, doc: Identifier) -> bool {
        self.0.get().is_none_or(|gate| {
            gate.state
                .lock()
                .unwrap()
                .serving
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
        let gate = self.0.get().expect("controlled mode");
        // Retire the old permit immediately, but do not admit pulls against
        // the replacement until the retained history has been counted.
        let budget = Arc::new(Budget {
            trees,
            bytes,
            blocked: watch::Sender::new(true),
        });
        {
            let mut state = gate.state.lock().unwrap();
            if let Some(current) = &state.budget
                && current.trees == budget.trees
                && current.bytes == bytes
            {
                return current.blocked.subscribe();
            }
            state.budget = Some(Arc::clone(&budget));
        }
        // A new pin reservation can reduce headroom even without a history write.
        if bytes > 0 {
            let tx = db.begin_read().await.unwrap();
            let fits = budget.fits(&tx).await.unwrap();
            D::end_read(tx).await.unwrap();
            budget.blocked.send_replace(!fits);
        }
        gate.changed.notify_one();
        budget.blocked.subscribe()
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
            .pulls
            .get(peer.as_bytes())
            .cloned()
            .ok_or(Error::Admission)?;
        let slot = Arc::clone(&gate.slot).acquire_owned().await.unwrap();
        self.drain().await;
        let permit = {
            let mut state = gate.state.lock().unwrap();
            if !route.contains(tree.as_bytes())
                || !state
                    .pulls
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
                .pulls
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
            gate.changed.notify_one();
            return Err(Error::Admission);
        }
        Ok(())
    }
}
