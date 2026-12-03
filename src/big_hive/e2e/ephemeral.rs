//! Ephemeral topics between hives: each hive here is a subduction node built the way the hive
//! builds one (a `SedimentreeStore` over its own SQLite database, served by a [`KeylinePolicy`]),
//! with the [`ephemeral`](crate::ephemeral) handler composed beside its sync handler, and two
//! nodes are connected by subduction's in-process `ChannelTransport`.
//!
//! Delivery is fire-and-forget, so the first publication after a connect can reach a peer that
//! has not yet handled our subscribe, and is dropped. [`Hive::publish_until_heard`] therefore
//! republishes until the first event lands. That is the tests' crutch for a race the protocol
//! has by design, and nothing in the production module retries. Once one publication has been
//! heard, the publisher holds every subscription of that connection (they travel in one message),
//! so what the tests assert about who did *not* hear is exact and needs no timeout.
//!
//! The tests run on the current-thread runtime on purpose: the router delivers one event to all
//! its listeners without an await in between, so on one thread a test that has seen the event at
//! one subscription sees it at every other that matches.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sqlite_rs::Database;
use subduction_core::authenticated::Authenticated;
use subduction_core::authenticated::Direction;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::connection::test_utils::InstantTimeout;
use subduction_core::connection::test_utils::TokioSpawn;
use subduction_core::effects::config::Config;
use subduction_core::handler::sync::SyncHandler;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::peer::session::TEST_LOCAL;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::signer::memory::MemorySigner;
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_ephemeral::policy::EphemeralPolicy;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::TestDirectory;
use crate::ephemeral::ComposedHandler;
use crate::ephemeral::Ephemeral;
use crate::ephemeral::EphemeralConfig;
use crate::ephemeral::Event;
use crate::ephemeral::Filter;
use crate::ephemeral::OpenEphemeralPolicy;
use crate::ephemeral::Shared;
use crate::ephemeral::Subscription;
use crate::ephemeral::Topic;
use crate::ephemeral::WallClock;
use crate::ephemeral::Wire;
use crate::executor::suite::fresh_db;
use crate::sedimentree::SedimentreeStore;
use crate::sync::KeylinePolicy;

type Store = SedimentreeStore<Database, CountLeadingZeroBytes>;
type Cfg = Config<
    Store,
    KeylinePolicy<SqliteKeyline<(), Database>, TestDirectory>,
    MemorySigner,
    InstantTimeout,
    TokioSpawn,
    Store,
>;
type Conn = MessageTransport<ChannelTransport>;
type Handler<P> = ComposedHandler<
    Shared<SyncHandler<Sendable, Cfg, Conn, CountLeadingZeroBytes>>,
    EphemeralHandler<Sendable, Conn, P, WallClock, TokioSpawn>,
    Wire,
>;
type Attach = Box<dyn Fn(Authenticated<Conn, Sendable>) -> BoxFuture<'static, ()> + Send + Sync>;

/// An ephemeral policy that refuses the peers in a set the test edits while the hive runs,
/// standing in for a rule that can change (a revocation). Subscribing and publishing are
/// refused for them, and fan-out drops them.
#[derive(Clone, Default)]
struct Excluding(Arc<Mutex<BTreeSet<PeerId>>>);

#[derive(Debug, thiserror::Error)]
#[error("the peer is excluded")]
struct Excluded;

impl Excluding {
    fn exclude(&self, peer: PeerId) {
        self.0.lock().unwrap().insert(peer);
    }

    fn allows(&self, peer: &PeerId) -> Result<(), Excluded> {
        if self.0.lock().unwrap().contains(peer) {
            Err(Excluded)
        } else {
            Ok(())
        }
    }
}

impl EphemeralPolicy<Sendable> for Excluding {
    type SubscribeDisallowed = Excluded;
    type PublishDisallowed = Excluded;

    fn authorize_subscribe(&self, peer: PeerId, _id: Topic) -> BoxFuture<'_, Result<(), Excluded>> {
        async move { self.allows(&peer) }.boxed()
    }

    fn authorize_publish(&self, peer: PeerId, _id: Topic) -> BoxFuture<'_, Result<(), Excluded>> {
        async move { self.allows(&peer) }.boxed()
    }

    fn filter_authorized_subscribers(
        &self,
        _id: Topic,
        peers: Vec<PeerId>,
    ) -> BoxFuture<'_, Vec<PeerId>> {
        async move {
            peers
                .into_iter()
                .filter(|peer| self.allows(peer).is_ok())
                .collect()
        }
        .boxed()
    }
}

struct Hive<P: EphemeralPolicy<Sendable>> {
    peer_id: PeerId,
    /// `add_connection` of this hive's node (the node's own type needs the handler's bounds
    /// restated wherever it is a field).
    attach: Attach,
    ephemeral: Ephemeral<Conn, P, TokioSpawn>,
    tasks: Vec<JoinHandle<()>>,
}

impl<P> Drop for Hive<P>
where
    P: EphemeralPolicy<Sendable>,
{
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl<P> Hive<P>
where
    P: EphemeralPolicy<Sendable> + Clone + Send + Sync + 'static,
    P::SubscribeDisallowed: Send + 'static,
    P::PublishDisallowed: Send + 'static,
{
    /// A hive whose signer is `[seed; 32]`, with `policy` as its ephemeral rule.
    async fn open(seed: u8, policy: P) -> Self {
        let db = fresh_db().await;
        let trees = SedimentreeStore::new(db.clone(), CountLeadingZeroBytes, |_| None);
        let keyline = SqliteKeyline::<(), Database>::new(db);
        let signer = MemorySigner::from_bytes(&[seed; 32]);
        let peer_id = PeerId::from(signer.verifying_key());
        let (node, listener, manager, (handler, events)) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(
                trees.clone(),
                Arc::new(KeylinePolicy::new(keyline, TestDirectory::default())),
            )
            .minimized_tree_store(trees)
            .spawner(TokioSpawn)
            .timer(InstantTimeout)
            .build_composed::<Sendable, Conn, Handler<P>, _>(|sync| {
                let (handler, events) = EphemeralHandler::new(
                    sync.connections(),
                    policy,
                    EphemeralConfig::default(),
                    WallClock,
                    TokioSpawn,
                );
                (
                    Arc::new(ComposedHandler::new(Shared(sync), handler.clone())),
                    (handler, events),
                )
            });
        let (ephemeral, router) = Ephemeral::new(handler, signer, events);
        let tasks = vec![
            tokio::spawn(async move {
                listener.await.unwrap();
            }),
            tokio::spawn(async move {
                manager.await.unwrap();
            }),
            tokio::spawn(router),
        ];
        let attach: Attach = Box::new(move |conn| {
            let node = Arc::clone(&node);
            async move {
                node.add_connection(conn).await.unwrap();
            }
            .boxed()
        });
        Self {
            peer_id,
            attach,
            ephemeral,
            tasks,
        }
    }

    /// Connect two hives, `dialer` having dialed, and tell each ephemeral handler of the other.
    async fn connect<Q>(dialer: &Self, target: &Hive<Q>)
    where
        Q: EphemeralPolicy<Sendable> + Clone + Send + Sync + 'static,
        Q::SubscribeDisallowed: Send + 'static,
        Q::PublishDisallowed: Send + 'static,
    {
        let (out, inbound) = ChannelTransport::pair();
        (dialer.attach)(Authenticated::new_for_test(
            MessageTransport::new(out),
            target.peer_id,
            Direction::Dialed,
        ))
        .await;
        (target.attach)(Authenticated::new_for_test(
            MessageTransport::new(inbound),
            dialer.peer_id,
            Direction::Accepted,
        ))
        .await;
        dialer
            .ephemeral
            .peer_connected(Session::new(target.peer_id, TEST_LOCAL))
            .await;
        target
            .ephemeral
            .peer_connected(Session::new(dialer.peer_id, TEST_LOCAL))
            .await;
    }

    /// Publish until `heard` hears an event (see the module docs for why only the first can be
    /// lost), and return it.
    async fn publish_until_heard(
        &self,
        topic: Topic,
        payload: &[u8],
        heard: &Subscription,
    ) -> Event {
        loop {
            self.ephemeral.publish(topic, payload.to_vec()).await;
            let own = async {
                loop {
                    let event = heard.recv().await.expect("the router outlives the test");
                    if event.payload == payload {
                        return event;
                    }
                }
            };
            if let Ok(event) = timeout(Duration::from_millis(200), own).await {
                return event;
            }
        }
    }
}

/// Whether `subscription` has an event waiting, without waiting for one.
fn heard_nothing(subscription: &Subscription) -> bool {
    subscription.recv().now_or_never().is_none()
}

#[tokio::test]
async fn a_publication_reaches_a_subscriber_on_another_hive() {
    let publisher = Hive::open(210, OpenEphemeralPolicy).await;
    let subscriber = Hive::open(211, OpenEphemeralPolicy).await;
    let topic = Topic::new([0xAB; 32]);
    let heard = subscriber
        .ephemeral
        .subscribe(Filter::new(topic).from_sender(publisher.peer_id))
        .await;
    Hive::connect(&subscriber, &publisher).await;

    let event = publisher
        .publish_until_heard(topic, b"hello-ephemeral", &heard)
        .await;

    assert_eq!(event.topic, topic);
    assert_eq!(event.sender, publisher.peer_id);
    assert_eq!(event.payload, b"hello-ephemeral");
}

#[tokio::test]
async fn a_subscriber_hears_its_topic_and_its_sender_and_nothing_else() {
    let publisher = Hive::open(212, OpenEphemeralPolicy).await;
    let subscriber = Hive::open(213, OpenEphemeralPolicy).await;
    let topic = Topic::new([0xAC; 32]);
    let other_topic = Topic::new([0xAD; 32]);
    let matching = subscriber
        .ephemeral
        .subscribe(Filter::new(topic).from_sender(publisher.peer_id))
        .await;
    let any_sender = subscriber.ephemeral.subscribe(Filter::new(topic)).await;
    let wrong_sender = subscriber
        .ephemeral
        .subscribe(Filter::new(topic).from_sender(subscriber.peer_id))
        .await;
    let other = subscriber
        .ephemeral
        .subscribe(Filter::new(other_topic).from_sender(publisher.peer_id))
        .await;
    Hive::connect(&subscriber, &publisher).await;

    let event = publisher
        .publish_until_heard(topic, b"matching", &matching)
        .await;
    assert_eq!(event.payload, b"matching");
    assert_eq!(any_sender.recv().await.unwrap(), event);
    assert!(
        heard_nothing(&wrong_sender),
        "a sender filter names the signer, not the relay"
    );
    assert!(
        heard_nothing(&other),
        "a subscription on another topic does not hear this one"
    );

    // The other topic's subscription hears its own topic, and the first topic's do not hear it.
    let event = publisher
        .publish_until_heard(other_topic, b"other", &other)
        .await;
    assert_eq!(event.topic, other_topic);
    assert_eq!(event.payload, b"other");
    assert!(heard_nothing(&matching));
    assert!(heard_nothing(&any_sender));
    assert!(heard_nothing(&wrong_sender));
}

#[tokio::test]
async fn a_peer_the_rule_no_longer_allows_stops_receiving() {
    let rule = Excluding::default();
    let publisher = Hive::open(216, rule.clone()).await;
    let allowed = Hive::open(217, OpenEphemeralPolicy).await;
    let removed = Hive::open(218, OpenEphemeralPolicy).await;
    let topic = Topic::new([0xAF; 32]);
    let heard_by_allowed = allowed.ephemeral.subscribe(Filter::new(topic)).await;
    let heard_by_removed = removed.ephemeral.subscribe(Filter::new(topic)).await;
    Hive::connect(&allowed, &publisher).await;
    Hive::connect(&removed, &publisher).await;
    // While the rule allows both, both hear: this is what makes the silence below mean something
    // (the removed peer's subscription is registered at the publisher).
    publisher
        .publish_until_heard(topic, b"before", &heard_by_allowed)
        .await;
    publisher
        .publish_until_heard(topic, b"before", &heard_by_removed)
        .await;
    rule.exclude(removed.peer_id);

    let event = publisher
        .publish_until_heard(topic, b"after", &heard_by_allowed)
        .await;

    assert_eq!(event.payload, b"after");
    assert!(
        timeout(Duration::from_millis(250), async {
            loop {
                let event = heard_by_removed.recv().await.unwrap();
                if event.payload == b"after" {
                    break;
                }
            }
        })
        .await
        .is_err(),
        "a peer the rule excludes does not receive"
    );
}
