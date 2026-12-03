//! [`Pull`]: fetch one sedimentree from one peer, and its subduction implementation.

use std::sync::Arc;

use big_automata_rpc_core::PeerKey;
use future_form::Sendable;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use subduction_core::connection::Connection;
use subduction_core::connection::managed::ManagedCall;
use subduction_core::connection::managed::ManagedConnection;
use subduction_core::connection::message::SyncMessage;
pub use subduction_core::connection::stats::SyncRefusal;
use subduction_core::effects::Effects;
use subduction_core::handler::Handler;
use subduction_core::peer::session::Session;
use subduction_core::remote_heads::RemoteHeadsNotifier;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::SubductionFutureForm;
use subduction_core::subduction::error::ListenError;
use subduction_core::timeout::call::CallTimeout;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

/// "Fetch sedimentree `tree` from `peer`": what a fetch of a document is. No `Send` bound on the
/// future, as for the drivers' other backends.
pub trait Pull {
    /// Bring the local copy of `tree` up to date with `peer`'s, storing what the peer has that
    /// we lack in the hive's [`SedimentreeStore`](crate::sedimentree). Cancel-safe and
    /// idempotent. An error is a network-level failure (a transport error, a timeout): the
    /// driver backs the fetch off and retries it. A pull that was not served is [`NotServed`]:
    /// our own policy's denial (checked before anything is disclosed), or the peer's `NotFound`
    /// or `Unauthorized`; the fetch decides which by our Keyline's state (see the
    /// [sync module](super)).
    fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> impl Future<Output = Res<()>>;

    /// Whether the local copy of `tree` holds every one of `heads` and the history under them:
    /// see [`Holds`]. A peer that advertised heads is done with once the local tree holds them,
    /// and not before, whatever a pull of it answered.
    fn holds(&self, tree: SedimentreeId, heads: &[CommitId]) -> impl Future<Output = bool>;
}

/// What the local copy of a tree holds.
pub trait Holds {
    /// Whether every one of `heads` is a commit the tree stores or the head of a fragment it
    /// stores (an indexed lookup of the stored rows), and nothing under them is missing: a
    /// commit reachable from a head through parents is stored or supported by a fragment. A
    /// commit that is only referred to (the parent of a commit we hold) is not held, and a head
    /// over one is not either: it is exactly what is still to be fetched. A head says nothing
    /// of the history under it, which a lost push or an older round leaves with a gap.
    fn holds(&self, tree: SedimentreeId, heads: &[CommitId]) -> impl Future<Output = bool>;
}

/// The real [`Pull`]: a subduction batch sync of one tree over the session that reaches the peer
/// (`Subduction::sync_with_peer`, see the [module docs](super)).
///
/// The node's `Storage` and `MinimizedTreeStore` are the hive's
/// [`SedimentreeStore`](crate::sedimentree::SedimentreeStore), so what the pull ingests lands in
/// the hive's database and moves the tree's `rev`.
pub struct SubductionPull<Node, Sessions, Trees> {
    node: Arc<Node>,
    sessions: Sessions,
    /// The tree store the node stores into, asked what the pull left held.
    trees: Trees,
}

impl<Node, Sessions, Trees> SubductionPull<Node, Sessions, Trees> {
    /// Pull through `node`. `sessions` names the session that reaches a peer (the connection's
    /// remote and the local principal its handshake signed as), `None` while there is none.
    /// `trees` is the store the node stores into.
    pub fn new(node: Arc<Node>, sessions: Sessions, trees: Trees) -> Self {
        Self {
            node,
            sessions,
            trees,
        }
    }
}

impl<E, Conn, Hdl, Metric, Sessions, Trees> Pull
    for SubductionPull<Subduction<'static, Sendable, E, Conn, Hdl, Metric>, Sessions, Trees>
where
    Trees: Holds,
    E: Effects<Sendable>,
    Conn: Connection<Sendable, Hdl::Message> + PartialEq + Clone + 'static,
    Hdl: Handler<Sendable, Conn> + RemoteHeadsNotifier,
    Metric: DepthMetric,
    Sendable: SubductionFutureForm<'static, Conn, Hdl::Message>,
    Hdl::Message: From<SyncMessage>,
    Hdl::HandlerError: Into<ListenError<Sendable, E::Storage, Conn, Hdl::Message>>,
    ManagedConnection<Conn, Sendable, E::Timer>: ManagedCall<
            Sendable,
            Hdl::Message,
            SendError = <Conn as Connection<Sendable, Hdl::Message>>::SendError,
        >,
    Sessions: Fn(&PeerKey) -> Option<Session>,
{
    async fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> Res<()> {
        let session = (self.sessions)(peer).ok_or_else(|| NoConnection {
            peer: peer.clone(),
            session: None,
        })?;
        // A session whose connection is not (yet) up is a network failure to retry, not the
        // peer's answer: subduction would call it "not served", which a caller takes as final.
        if self.node.get_connection(&session).await.is_none() {
            return Err(NoConnection {
                peer: peer.clone(),
                session: Some(session),
            }
            .into());
        }
        // No subscription: a want is a one-shot catch-up, and a live subscription is the
        // hub's decision about a session, not a fetch's.
        let (succeeded, stats, errors) = self
            .node
            .sync_with_peer(&session, tree, false, CallTimeout::Default)
            .await
            .map_err(|error| {
                eyre::eyre!("the pull of {tree:?} from {session} failed: {error:?}")
            })?;
        if !succeeded && errors.is_empty() {
            // Subduction answers a peer's refusal (`Unauthorized`), a peer that does not hold the
            // tree (`NotFound`), our own policy withholding the request and a session with no
            // connection all as `false` with no errors. It says which of the first three it was
            // (`SyncStats::refusal`); one that it does not say is a session that had no
            // connection to ask, which is a network failure to retry, never an empty success.
            let Some(why) = stats.refusal else {
                return Err(NoConnection {
                    peer: peer.clone(),
                    session: Some(session),
                }
                .into());
            };
            return Err(NotServed { session, tree, why }.into());
        }
        eyre::ensure!(
            succeeded,
            "the pull of {tree:?} from {session} failed on every connection: {:?}",
            errors.iter().map(|(_, error)| error).collect::<Vec<_>>()
        );
        Ok(())
    }

    async fn holds(&self, tree: SedimentreeId, heads: &[CommitId]) -> bool {
        self.trees.holds(tree, heads).await
    }
}

/// There is no connection to pull over: the peer was never connected, its connection is not up
/// yet, or it went between the check and the call. A network failure to retry, never a refusal.
#[derive(Debug, thiserror::Error)]
#[error("no connection to {peer} to pull over ({session:?})")]
pub struct NoConnection {
    pub peer: PeerKey,
    pub session: Option<Session>,
}

/// A pull that was not served: no tree came back and no connection failed. `why` is subduction's
/// word of which of its three refusals it was (old `native.rs:1480-1500` read the same from
/// `local_policy_rejections` and `remote_rejection`): our own policy denying the request before
/// it disclosed anything, the peer's `NotFound`, or the peer's `Unauthorized`.
#[derive(Debug, thiserror::Error)]
#[error("{session} did not serve {tree:?}: {why:?}")]
pub struct NotServed {
    pub session: Session,
    pub tree: SedimentreeId,
    pub why: SyncRefusal,
}
