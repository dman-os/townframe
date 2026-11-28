//! [`Pull`]: fetch one sedimentree from one peer, and its subduction implementation.

use std::sync::Arc;

use big_automata::PeerKey;
use future_form::Sendable;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::id::SedimentreeId;
use subduction_core::connection::Connection;
use subduction_core::connection::managed::ManagedCall;
use subduction_core::connection::managed::ManagedConnection;
use subduction_core::connection::message::SyncMessage;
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

/// "Fetch sedimentree `tree` from `peer`": what the outbox's fetch of a document is. No `Send`
/// bound on the future, as for the drivers' other backends.
pub trait Pull {
    /// Bring the local copy of `tree` up to date with `peer`'s, storing what the peer has that
    /// we lack in the hive's [`SedimentreeStore`](crate::sedimentree). Cancel-safe and
    /// idempotent. An error is a network-level failure (a transport error, a timeout); the outbox
    /// tries the next provider and backs off. A peer that does not serve the tree (it refuses, or
    /// does not hold it) is [`NotServed`], which is its final answer, not a failure to retry.
    fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> impl Future<Output = Res<()>>;

    /// Whether the local copy of `tree` holds every one of `heads` (hex commit ids), as a head of
    /// its own or something a commit or fragment of it refers to. A peer that advertised heads is
    /// done with once the local tree holds them, and not before, whatever a pull of it answered.
    fn holds(&self, tree: SedimentreeId, heads: &[String]) -> impl Future<Output = bool>;
}

/// The real [`Pull`]: a subduction batch sync of one tree over the session that reaches the peer
/// (`Subduction::sync_with_peer`, see the [module docs](super)).
///
/// The node's `Storage` and `MinimizedTreeStore` are the hive's
/// [`SedimentreeStore`](crate::sedimentree::SedimentreeStore), so what the pull ingests lands in
/// the hive's database and moves the tree's `rev`.
pub struct SubductionPull<Node, Sessions> {
    node: Arc<Node>,
    sessions: Sessions,
}

impl<Node, Sessions> SubductionPull<Node, Sessions> {
    /// Pull through `node`. `sessions` names the session that reaches a peer (the connection's
    /// remote and the local principal its handshake signed as), `None` while there is none.
    pub fn new(node: Arc<Node>, sessions: Sessions) -> Self {
        Self { node, sessions }
    }
}

impl<E, Conn, Hdl, Metric, Sessions> Pull
    for SubductionPull<Subduction<'static, Sendable, E, Conn, Hdl, Metric>, Sessions>
where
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
        let session = (self.sessions)(peer)
            .ok_or_else(|| eyre::eyre!("no subduction session to the peer {peer}"))?;
        // A session whose connection is not (yet) up is a network failure to retry, not the
        // peer's answer: subduction would call it "not served", which a caller takes as final.
        eyre::ensure!(
            self.node.get_connection(&session).await.is_some(),
            "no connection to {session} yet"
        );
        // No subscription: a want is a one-shot catch-up, and a live subscription is the
        // hub's decision about a session, not a fetch's.
        let (succeeded, _stats, errors) = self
            .node
            .sync_with_peer(&session, tree, false, CallTimeout::Default)
            .await
            .map_err(|error| {
                eyre::eyre!("the pull of {tree:?} from {session} failed: {error:?}")
            })?;
        if !succeeded && errors.is_empty() {
            // Subduction answers a peer's refusal (`Unauthorized`), a peer that does not hold the
            // tree (`NotFound`), our own policy withholding the request and a session with no
            // connection all as `false` with no errors: they are one answer here, and a refusal
            // is never an empty success.
            return Err(NotServed { session, tree }.into());
        }
        eyre::ensure!(
            succeeded,
            "the pull of {tree:?} from {session} failed on every connection: {:?}",
            errors.iter().map(|(_, error)| error).collect::<Vec<_>>()
        );
        Ok(())
    }

    async fn holds(&self, tree: SedimentreeId, heads: &[String]) -> bool {
        if heads.is_empty() {
            return true;
        }
        let (Some(commits), Some(fragments)) = (
            self.node.get_commits(tree).await,
            self.node.get_fragments(tree).await,
        ) else {
            return false;
        };
        let mut known = std::collections::BTreeSet::new();
        for commit in &commits {
            known.insert(commit.head().to_string());
            known.extend(commit.parents().iter().map(ToString::to_string));
        }
        for fragment in &fragments {
            known.insert(fragment.head().to_string());
            known.extend(fragment.boundary().iter().map(ToString::to_string));
        }
        heads.iter().all(|head| known.contains(head))
    }
}

/// A pull the peer did not serve, as far as subduction says: no tree came back and no
/// connection failed. See [`SubductionPull`] for what that can mean.
#[derive(Debug, thiserror::Error)]
#[error("{session} did not serve {tree:?}: refused, not held, or no connection to it")]
pub struct NotServed {
    pub session: Session,
    pub tree: SedimentreeId,
}
