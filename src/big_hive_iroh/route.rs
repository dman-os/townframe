//! One endpoint, many identities: how a connection to a shared endpoint finds the identity it is
//! for, and how a part-store request on it is attributed to an identity.
//!
//! # Routing a subduction connection
//!
//! A node's endpoint is keyed by the node, not by any of the individuals it hosts, so the QUIC
//! connection names only the remote *node*. The identity a dialer wants is in the first frame it
//! sends: the subduction handshake's `SignedChallenge`, whose payload names its audience
//! (`Audience::Known(individual)`). The accept handler reads that one frame ([`first_frame`]),
//! takes the audience from it **without trusting it** ([`Challenged`]), and hands the connection,
//! with that frame replayed in front of the stream ([`Replayed`]), to the serving node of that
//! individual. The node's own handshake then verifies the challenge as it always did: its signature,
//! that the audience is that node, the clock drift and the nonce. A routing decision grants nothing.
//!
//! The read happens before any node has admitted the remote, so it is bounded by [`RouteLimits`]:
//! a frame larger than a challenge can be is refused from its length prefix, before its body is
//! read; a frame that does not arrive in time is refused; and only so many connections may wait for
//! their first frame at once.
//!
//! # Attributing a part-store request
//!
//! The part store's XRPC rides another QUIC connection of the same endpoints, which again names
//! only the nodes. A request names who sends it and whom it is for in two headers ([`AS_HEADER`],
//! [`TO_HEADER`]), and the endpoint honours them only while a subduction session between those two
//! identities stands over a connection with that remote endpoint ([`Sessions`]). That session's
//! handshake was signed with the sender's key, so the remote node has shown that it speaks for the
//! sender, and no per-request signature is needed. A node can claim only identities it has
//! handshaken as, never another node's, and the claim lapses with the session.
//!
//! Each side starts calling the other's part store as soon as its own handshake finishes, which
//! can be before the other side has seen the end of the handshake. A connection whose handshake
//! is in flight is therefore registered as *pending* for exactly the pair it expects, before the
//! handshake starts. A request for a pending pair waits, up to [`RouteLimits::handshake_deadline`],
//! until the handshake settles: it goes through if the handshake succeeds and is refused if it
//! fails. A pending entry never grants anything, and a request for a pair that is neither pending
//! nor live is refused at once.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::Request;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::Response;
use futures::FutureExt;
use futures::future::BoxFuture;
use http::HeaderMap;
use http::HeaderValue;
use http::StatusCode;
use iroh::endpoint::Connection;
use iroh::endpoint::RecvStream;
use iroh::endpoint::SendStream;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::TransportContext;
use subduction_core::handshake::HandshakeMessage;
use subduction_core::handshake::audience::Audience;
use subduction_core::transport::Transport;
use tower::ServiceExt as _;

/// The header naming the identity a part-store request is sent by.
pub const AS_HEADER: &str = "x-hive-as";
/// The header naming the identity whose part store a request is for.
pub const TO_HEADER: &str = "x-hive-to";

/// What a remote no node has admitted yet can make a shared endpoint spend, and how long a
/// part-store request may wait for the handshake of the session it rides on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteLimits {
    /// The largest first frame read. A challenge is under 200 bytes.
    pub first_frame_bytes: usize,
    /// How long the dialer may take to open its stream and send the first frame.
    pub first_frame_deadline: Duration,
    /// How many connections may wait for their first frame at once.
    pub pending: usize,
    /// Bound outbound establishment (including QUIC) and the time a part-store
    /// request waits for the handshake of the identity pair it names.
    pub handshake_deadline: Duration,
}

impl Default for RouteLimits {
    fn default() -> Self {
        Self {
            first_frame_bytes: 1024,
            first_frame_deadline: Duration::from_secs(10),
            pending: 64,
            handshake_deadline: Duration::from_secs(30),
        }
    }
}

/// Why a connection to a shared endpoint was not handed to a node.
#[derive(Debug, thiserror::Error)]
pub enum RouteRefused {
    #[error("too many connections are waiting for their first handshake frame")]
    Pending,
    #[error("the first handshake frame did not arrive in time")]
    Slow,
    #[error("the first handshake frame announces {0} bytes, more than a challenge can be")]
    Oversized(usize),
    #[error("the stream ended before its first handshake frame: {0}")]
    Read(String),
    #[error("the first frame is not a handshake challenge")]
    NotAChallenge,
    #[error("the challenge is for an identity this endpoint does not host")]
    Unhosted,
}

/// A place among the connections waiting for their first frame, given back when dropped.
pub(crate) struct Waiting(Arc<AtomicUsize>);

impl Waiting {
    /// A place, if fewer than `limit` connections are waiting.
    pub(crate) fn enter(waiting: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        waiting
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held < limit).then_some(held + 1)
            })
            .ok()
            .map(|_| Self(Arc::clone(waiting)))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The stream `quic`'s dialer opens and the first frame on it, in `subduction_iroh`'s framing (a
/// big-endian `u32` length, then that many bytes), within the bounds of `limits`: the deadline
/// covers the stream's opening too, and the length is checked before the body is read.
pub(crate) async fn first_frame(
    quic: &Connection,
    limits: RouteLimits,
) -> Result<(SendStream, RecvStream, Vec<u8>), RouteRefused> {
    let read = async {
        let (send, mut recv) = quic
            .accept_bi()
            .await
            .map_err(|error| RouteRefused::Read(error.to_string()))?;
        let mut length = [0u8; 4];
        recv.read_exact(&mut length)
            .await
            .map_err(|error| RouteRefused::Read(error.to_string()))?;
        let length = usize::try_from(u32::from_be_bytes(length)).expect("a u32 fits a usize");
        if length > limits.first_frame_bytes {
            return Err(RouteRefused::Oversized(length));
        }
        let mut frame = vec![0u8; length];
        recv.read_exact(&mut frame)
            .await
            .map_err(|error| RouteRefused::Read(error.to_string()))?;
        Ok((send, recv, frame))
    };
    n0_future::time::timeout(limits.first_frame_deadline, read)
        .await
        .map_err(|_| RouteRefused::Slow)?
}

/// What a challenge says of itself, **unverified**: whom it is for (which picks the node) and who
/// signed it (whose part store the node calls back). The node's handshake verifies both; a node
/// that accepted the connection has a peer equal to `issuer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Challenged {
    pub audience: Identifier,
    pub issuer: Identifier,
}

impl Challenged {
    pub(crate) fn read(frame: &[u8]) -> Result<Self, RouteRefused> {
        let Ok(HandshakeMessage::SignedChallenge(signed)) = HandshakeMessage::try_decode(frame)
        else {
            return Err(RouteRefused::NotAChallenge);
        };
        let challenge = signed
            .try_decode_trusted_payload()
            .map_err(|_| RouteRefused::NotAChallenge)?;
        // a discovery audience names a service, not an identity: a shared endpoint routes only on
        // the identities it hosts
        let Audience::Known(audience) = challenge.audience else {
            return Err(RouteRefused::Unhosted);
        };
        let audience =
            Identifier::from_bytes(*audience.as_bytes()).map_err(|_| RouteRefused::Unhosted)?;
        let issuer = Identifier::from_bytes(signed.issuer().to_bytes())
            .map_err(|_| RouteRefused::NotAChallenge)?;
        Ok(Self { audience, issuer })
    }
}

/// A transport whose first `recv_bytes` answers a frame read off the stream before the transport
/// was made (the challenge the route was taken from), and which is the inner transport after it.
#[derive(Clone)]
pub(crate) struct Replayed<T> {
    inner: T,
    first: Arc<Mutex<Option<Vec<u8>>>>,
}

impl<T> Replayed<T> {
    pub(crate) fn new(inner: T, first: Vec<u8>) -> Self {
        Self {
            inner,
            first: Arc::new(Mutex::new(Some(first))),
        }
    }
}

impl<T: PartialEq> PartialEq for Replayed<T> {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl<T> Transport<future_form::Sendable> for Replayed<T>
where
    T: Transport<future_form::Sendable> + Send + Sync,
    T::RecvError: Send,
{
    type SendError = T::SendError;
    type RecvError = T::RecvError;
    type DisconnectionError = T::DisconnectionError;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), Self::SendError>> {
        self.inner.send_bytes(bytes)
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, Self::RecvError>> {
        let first = self.first.lock().expect("never held across a panic").take();
        match first {
            Some(frame) => async move { Ok(frame) }.boxed(),
            None => self.inner.recv_bytes(),
        }
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), Self::DisconnectionError>> {
        self.inner.disconnect()
    }
}

/// A pair of identities over one remote endpoint: `(remote endpoint, the remote's identity, ours)`.
type Pair = ([u8; 32], [u8; 32], [u8; 32]);

#[derive(Debug, Default, Clone, Copy)]
struct Standing {
    /// Connections of the pair whose handshake is in flight.
    pending: usize,
    /// Connections of the pair whose session stands.
    live: usize,
}

/// The subduction sessions of an endpoint, by pair, which a part-store request's headers are
/// checked against (see the module docs).
#[derive(Default)]
pub(crate) struct Sessions {
    pairs: Mutex<BTreeMap<Pair, Standing>>,
    settled: tokio::sync::Notify,
}

impl Sessions {
    /// A connection of `pair` starts its handshake: requests for the pair wait for it.
    pub(crate) fn pending(
        self: &Arc<Self>,
        remote: [u8; 32],
        theirs: Identifier,
        ours: Identifier,
    ) -> Binding {
        let pair = (remote, theirs.to_bytes(), ours.to_bytes());
        self.change(pair, |standing| standing.pending += 1);
        Binding {
            sessions: Arc::clone(self),
            pair,
            live: false,
        }
    }

    fn change(&self, pair: Pair, change: impl FnOnce(&mut Standing)) {
        let mut pairs = self.pairs.lock().expect("never held across a panic");
        let standing = pairs.entry(pair).or_default();
        change(standing);
        if standing.pending == 0 && standing.live == 0 {
            pairs.remove(&pair);
        }
        drop(pairs);
        self.settled.notify_waiters();
    }

    fn standing(&self, pair: &Pair) -> Standing {
        self.pairs
            .lock()
            .expect("never held across a panic")
            .get(pair)
            .copied()
            .unwrap_or_default()
    }

    /// Whether a request of `pair` may go through: at once if a session of the pair stands, after
    /// the handshakes in flight settle (up to `deadline`) if one is pending, never otherwise.
    pub(crate) async fn admits(&self, pair: Pair, deadline: Duration) -> bool {
        let wait = async {
            loop {
                // registered before the check, so a change between the check and the wait wakes it
                let settled = self.settled.notified();
                let standing = self.standing(&pair);
                if standing.live > 0 {
                    return true;
                }
                if standing.pending == 0 {
                    return false;
                }
                settled.await;
            }
        };
        n0_future::time::timeout(deadline, wait)
            .await
            .unwrap_or(false)
    }
}

/// One connection's place in [`Sessions`]: pending until [`Binding::live`], live after, and gone
/// when dropped (the handshake failed, or the session ended).
pub(crate) struct Binding {
    sessions: Arc<Sessions>,
    pair: Pair,
    live: bool,
}

impl Binding {
    /// The handshake succeeded and the session stands.
    pub(crate) fn live(&mut self) {
        assert!(!self.live, "a binding goes live once");
        self.live = true;
        self.sessions.change(self.pair, |standing| {
            standing.pending -= 1;
            standing.live += 1;
        });
    }
}

impl Drop for Binding {
    fn drop(&mut self) {
        let live = self.live;
        self.sessions.change(self.pair, |standing| {
            if live {
                standing.live -= 1;
            } else {
                standing.pending -= 1;
            }
        });
    }
}

impl std::fmt::Debug for Binding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Binding")
            .field("live", &self.live)
            .finish_non_exhaustive()
    }
}

/// The headers a part-store request of `ours` to `theirs` carries.
pub(crate) fn stamp(ours: Identifier, theirs: Identifier) -> HeaderMap {
    let value = |id: Identifier| {
        HeaderValue::from_str(&data_encoding::HEXLOWER.encode(&id.to_bytes()))
            .expect("hex is a header value")
    };
    let mut headers = HeaderMap::new();
    headers.insert(AS_HEADER, value(ours));
    headers.insert(TO_HEADER, value(theirs));
    headers
}

/// What the part-store handler of a shared endpoint routes with: each hosted identity's XRPC
/// router, and the endpoint's sessions.
pub(crate) struct Routes {
    pub routers: Mutex<BTreeMap<[u8; 32], axum::Router>>,
    pub sessions: Arc<Sessions>,
    pub limits: RouteLimits,
}

/// Hand a part-store request to the router of the identity it is for, stamped as the identity it
/// is from, if the headers name a pair with a session over this remote endpoint (see the module
/// docs). Anything else is refused before any part store sees it.
pub(crate) async fn dispatch(State(routes): State<Arc<Routes>>, mut request: Request) -> Response {
    let Some(TransportContext::Iroh { endpoint }) =
        request.extensions().get::<TransportContext>().cloned()
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    // read in a block: the body is not `Sync`, so a borrow of the request held over the wait
    // below would make this future not `Send`
    let named = {
        let header = |name: &str| -> Option<[u8; 32]> {
            let hex = request.headers().get(name)?.as_bytes();
            data_encoding::HEXLOWER.decode(hex).ok()?.try_into().ok()
        };
        header(AS_HEADER).zip(header(TO_HEADER))
    };
    let Some((from, to)) = named else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let pair = (*endpoint.as_bytes(), from, to);
    if !routes
        .sessions
        .admits(pair, routes.limits.handshake_deadline)
        .await
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(router) = routes
        .routers
        .lock()
        .expect("never held across a panic")
        .get(&to)
        .cloned()
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    request
        .extensions_mut()
        .insert(TransportContext::IrohSession {
            endpoint,
            principal: service_utils_rs::EndpointId::from_bytes(from),
        });
    match router.oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> Identifier {
        Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[byte; 32]))
    }

    const REMOTE: [u8; 32] = [9; 32];
    const LONG: Duration = Duration::from_secs(30);

    #[tokio::test]
    async fn dispatch_requires_the_exact_live_endpoint_and_both_principals() {
        let routes = Arc::new(Routes {
            routers: Mutex::new(BTreeMap::from([(
                id(2).to_bytes(),
                axum::Router::new().fallback(|| async { StatusCode::OK }),
            )])),
            sessions: Default::default(),
            limits: Default::default(),
        });
        let send = async |endpoint: [u8; 32], from: u8, to: u8| {
            let mut request = Request::new(axum::body::Body::empty());
            *request.headers_mut() = stamp(id(from), id(to));
            request.extensions_mut().insert(TransportContext::Iroh {
                endpoint: service_utils_rs::EndpointId::from_bytes(endpoint),
            });
            dispatch(State(Arc::clone(&routes)), request).await.status()
        };
        let mut link = routes.sessions.pending(REMOTE, id(1), id(2));
        link.live();
        assert_eq!(send(REMOTE, 1, 2).await, StatusCode::OK);
        assert_eq!(send([7; 32], 1, 2).await, StatusCode::FORBIDDEN);
        assert_eq!(send(REMOTE, 3, 2).await, StatusCode::FORBIDDEN);
        assert_eq!(send(REMOTE, 1, 3).await, StatusCode::FORBIDDEN);
        drop(link);
        assert_eq!(send(REMOTE, 1, 2).await, StatusCode::FORBIDDEN);
    }

    fn pair(theirs: u8, ours: u8) -> Pair {
        (REMOTE, id(theirs).to_bytes(), id(ours).to_bytes())
    }

    /// A request is refused at once for a pair that is neither pending nor live, and admitted at
    /// once for a live one; a pending pair grants nothing until it goes live, which admits the
    /// requests waiting on it.
    #[tokio::test]
    async fn a_pending_pair_admits_its_waiting_requests_when_it_goes_live() {
        let sessions = Arc::new(Sessions::default());
        assert!(!sessions.admits(pair(1, 2), LONG).await, "unknown pair");

        let mut binding = sessions.pending(REMOTE, id(1), id(2));
        let waiting = tokio::spawn({
            let sessions = Arc::clone(&sessions);
            async move { sessions.admits(pair(1, 2), LONG).await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "a pending pair grants nothing yet");
        // another pair over the same remote is not this one
        assert!(!sessions.admits(pair(3, 2), LONG).await);
        binding.live();
        assert!(
            waiting.await.unwrap(),
            "going live admits the waiting request"
        );
        assert!(sessions.admits(pair(1, 2), LONG).await);

        drop(binding);
        assert!(
            !sessions.admits(pair(1, 2), LONG).await,
            "the session ended"
        );
    }

    /// A handshake that fails drops its pending binding, which refuses the requests waiting on
    /// it; one that never settles is refused at the deadline.
    #[tokio::test]
    async fn a_failed_or_unsettled_handshake_refuses_the_requests_waiting_on_it() {
        let sessions = Arc::new(Sessions::default());
        let binding = sessions.pending(REMOTE, id(1), id(2));
        let waiting = tokio::spawn({
            let sessions = Arc::clone(&sessions);
            async move { sessions.admits(pair(1, 2), LONG).await }
        });
        tokio::task::yield_now().await;
        drop(binding);
        assert!(!waiting.await.unwrap(), "a failed handshake refuses");

        let _stuck = sessions.pending(REMOTE, id(1), id(2));
        assert!(
            !sessions.admits(pair(1, 2), Duration::from_millis(20)).await,
            "a handshake that never settles is refused at the deadline"
        );
    }

    /// Two connections of one pair: the pair stands while either does.
    #[tokio::test]
    async fn a_pair_stands_while_any_of_its_connections_does() {
        let sessions = Arc::new(Sessions::default());
        let (mut first, mut second) = (
            sessions.pending(REMOTE, id(1), id(2)),
            sessions.pending(REMOTE, id(1), id(2)),
        );
        first.live();
        second.live();
        drop(first);
        assert!(sessions.admits(pair(1, 2), LONG).await);
        drop(second);
        assert!(!sessions.admits(pair(1, 2), LONG).await);
    }

    /// The first frame of a real challenge names its audience and issuer; anything else is not a
    /// challenge.
    #[test]
    fn a_challenge_names_its_audience_and_issuer_and_nothing_else_is_one() {
        use subduction_core::handshake::challenge::Challenge;
        use subduction_core::peer::id::PeerId;
        use subduction_core::timestamp::TimestampSeconds;
        let issuer = ed25519_dalek::SigningKey::from_bytes(&[5; 32]);
        let challenge = Challenge::new(
            Audience::Known(PeerId::new(id(2).to_bytes())),
            TimestampSeconds::now(),
            subduction_crypto::nonce::Nonce::from_u128(1),
        );
        let signed = futures::executor::block_on(subduction_crypto::signed::Signed::seal::<
            future_form::Sendable,
            _,
        >(
            &subduction_crypto::signer::memory::MemorySigner::new(issuer.clone()),
            challenge,
        ))
        .into_signed();
        let frame = HandshakeMessage::SignedChallenge(signed).encode();
        assert_eq!(
            Challenged::read(&frame).unwrap(),
            Challenged {
                audience: id(2),
                issuer: Identifier::from(&issuer),
            }
        );
        assert!(matches!(
            Challenged::read(&[1, 2, 3]),
            Err(RouteRefused::NotAChallenge)
        ));
    }
}
