//! Ephemeral topics between hives, through the public surface: hives opened and served the
//! production way ([`Node`]) and linked over the real handshake, publishing and listening through
//! [`ServingNode::ephemeral`](crate::ServingNode::ephemeral). The policy's own laws are checked
//! beside, on a Keyline and a registry of documents with no node.
//!
//! Delivery is fire-and-forget, so the first publication after a connect can reach a peer that
//! has not yet handled our subscribe, and is dropped. [`publish_until_heard`] therefore
//! republishes until the first event lands. That is the tests' crutch for a race the protocol
//! has by design, and nothing in the production module retries. A negative claim ("this peer did
//! not hear that") is never made by waiting: the publisher publishes on a **witness** topic the
//! peer is subscribed to, after the publication in question, and once the witness is heard at the
//! peer the earlier publication has been delivered or dropped, because one connection carries
//! the frames in order and a publisher fans out one publication at a time.
//!
//! The tests run on the multi-thread runtime like the other node tests, so a listener is checked
//! for silence with [`never_heard`] only after its witness.

use std::time::Duration;

use super::hub_keyhive::Db;
use future_form::Sendable;
use futures::FutureExt;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::Database;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::peer::id::PeerId;
use subduction_ephemeral::policy::EphemeralPolicy;
use tokio::time::timeout;

use super::TestDirectory;
use super::nodes::Node;
use super::nodes::introduce;
use super::nodes::link;
use super::nodes::until;
use super::rounds::Pair;
use crate::NodeEphemeral;
use crate::NodeSubscription;
use crate::ephemeral::Event;
use crate::ephemeral::Filter;
use crate::ephemeral::KeylineEphemeralPolicy;
use crate::ephemeral::PublishError;
use crate::ephemeral::Topic;
use crate::executor::suite::fresh_db;
use crate::executor::suite::tree;

type Eph = NodeEphemeral<Db>;
type Sub = NodeSubscription<Db>;

fn peer_of(node: &Node) -> PeerId {
    PeerId::new(node.local_peer_id().to_bytes())
}

/// Publish until `heard` hears the payload (see the module docs for why only the first
/// publication can be lost), and return the event.
async fn publish_until_heard(publisher: &Eph, topic: Topic, payload: &[u8], heard: &Sub) -> Event {
    loop {
        match publisher.publish(topic, payload.to_vec()).await {
            Ok(()) => {}
            // a document's key reaches a member with the write that rotated it, which is a
            // keyhive round away; a payload that cannot be sealed yet is not sent, so wait for it
            Err(PublishError::NoKey { .. }) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        }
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

/// Drop `old` and listen to `filter` again at once. The unsubscribe and the subscribe that follow
/// are sent back to back, and a peer handles the subscription frames of a session in the order
/// they were sent (`Handler::is_ordered`); before that they were handled as tasks of their own
/// and a subscribe handled first was undone, which left the listener deaf forever. This is the
/// regression test of that fix.
async fn resubscribe(eph: &Eph, old: Sub, filter: Filter) -> Sub {
    drop(old);
    eph.subscribe(filter).await
}

/// Whether none of the events already delivered to `subscription` carries `payload`, without
/// waiting for any (a republished payload may be waiting several times, so a claim of silence is
/// about one payload).
fn never_heard(subscription: &Sub, payload: &[u8]) -> bool {
    while let Some(Some(event)) = subscription.recv().now_or_never() {
        if event.payload == payload {
            return false;
        }
    }
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publication_reaches_a_subscriber_by_topic_and_sender_and_nobody_else() {
    let pair = Pair::open().await;
    let (a, b) = (pair.a.node().ephemeral(), pair.b.node().ephemeral());
    let (a_id, b_id) = (peer_of(&pair.a), peer_of(&pair.b));
    let topic = Topic::new([0xAB; 32]);
    let other_topic = Topic::new([0xAC; 32]);
    let matching = b.subscribe(Filter::new(topic).from_sender(a_id)).await;
    let any_sender = b.subscribe(Filter::new(topic)).await;
    let wrong_sender = b.subscribe(Filter::new(topic).from_sender(b_id)).await;
    let other = b
        .subscribe(Filter::new(other_topic).from_sender(a_id))
        .await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    let event = publish_until_heard(&a, topic, b"matching", &matching).await;

    assert_eq!(event.topic, topic);
    assert_eq!(event.sender, a_id, "the sender is whoever signed");
    assert_eq!(event.payload, b"matching");
    assert_eq!(any_sender.recv().await.unwrap(), event);
    assert!(
        never_heard(&wrong_sender, b"matching"),
        "a sender filter names the signer"
    );
    assert!(
        never_heard(&other, b"matching"),
        "another topic does not hear this one"
    );

    let event = publish_until_heard(&a, other_topic, b"other", &other).await;
    assert_eq!(event.topic, other_topic);
    assert!(
        never_heard(&matching, b"other")
            && never_heard(&any_sender, b"other")
            && never_heard(&wrong_sender, b"other"),
        "the first topic does not hear the other's"
    );

    // and the other direction: a hears b, with b as the sender
    let a_hears = a.subscribe(Filter::new(topic)).await;
    let back = publish_until_heard(&b, topic, b"back", &a_hears).await;
    assert_eq!(back.sender, b_id);

    pair.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_subscription_unsubscribes_and_a_new_one_hears_again() {
    let pair = Pair::open().await;
    let (a, b) = (pair.a.node().ephemeral(), pair.b.node().ephemeral());
    let topic = Topic::new([0xB0; 32]);
    let witness = Topic::new([0xB1; 32]);
    let first = b.subscribe(Filter::new(topic)).await;
    let on_witness = b.subscribe(Filter::new(witness)).await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;
    publish_until_heard(&a, topic, b"first", &first).await;

    let second = resubscribe(&b, first, Filter::new(topic)).await;

    publish_until_heard(&a, topic, b"second", &second).await;
    publish_until_heard(&a, witness, b"w", &on_witness).await;

    pair.close().await;
}

/// The members of a document hear its topic and nobody else does: a peer with no standing is
/// refused its subscribe and its publications are dropped, a grant admits it (when the grant
/// lands), and a revocation stops what it is sent on a connection that stays up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_documents_topic_is_its_members_and_a_revocation_stops_fan_out() {
    let pair = Pair::open().await;
    let (a, b) = (pair.a.node().ephemeral(), pair.b.node().ephemeral());
    let open = Topic::new([0xB2; 32]);
    let b_witness = b.subscribe(Filter::new(open)).await;
    let a_witness = a.subscribe(Filter::new(open)).await;
    let doc = pair.a.create_doc().await.expect("a founds a document");
    write(&pair.a, doc).await;
    let topic = a.document_topic(doc).expect("a holds the document");
    assert_eq!(b.document_topic(doc), None, "b holds no such document");
    let b_hears = b.subscribe(Filter::new(topic)).await;
    let a_hears = a.subscribe(Filter::new(topic)).await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    // no standing: b's subscription is refused, and what b publishes is dropped by a
    a.publish(topic, b"secret".to_vec()).await.unwrap();
    b.publish(topic, b"intruder".to_vec()).await.unwrap();
    publish_until_heard(&a, open, b"witness", &b_witness).await;
    publish_until_heard(&b, open, b"witness", &a_witness).await;
    assert!(
        never_heard(&b_hears, b"secret"),
        "a refuses b's subscription"
    );
    assert!(
        never_heard(&a_hears, b"intruder"),
        "a drops what a non-member publishes"
    );

    // granted: a refused b's subscription and remembered it, and admits it when the grant lands
    // at a, so b does not subscribe again and is heard
    pair.a
        .grant_doc_access(doc, pair.b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    // the grant blanked the group secret, and a write is what makes the next one
    write(&pair.a, doc).await;
    let event = publish_until_heard(&a, topic, b"members", &b_hears).await;
    assert_eq!(event.topic, topic);
    publish_until_heard(&b, topic, b"member", &a_hears).await;

    // revoked: b is still connected and still subscribed at a, and is no longer sent anything
    pair.a
        .revoke_doc_access(doc, pair.b.local_peer_id())
        .await
        .expect("a revokes b");
    write(&pair.a, doc).await;
    a.publish(topic, b"after".to_vec()).await.unwrap();
    publish_until_heard(&a, open, b"witness two", &b_witness).await;
    assert!(
        never_heard(&b_hears, b"after"),
        "a revoked member is not fanned out to"
    );
    b.publish(topic, b"after".to_vec()).await.unwrap();
    publish_until_heard(&b, open, b"witness two", &a_witness).await;
    assert!(
        never_heard(&a_hears, b"after"),
        "a revoked member's publications are dropped"
    );

    pair.close().await;
}

/// Three hives, a - b - c, with a and c not connected: a publication goes to the peers directly
/// connected to the publisher that subscribed at it, and is passed on only by a hive that has
/// itself subscribed, never back to its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fan_out_is_to_the_directly_connected_and_relays_only_through_a_subscribed_hive() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    let (ea, eb, ec) = (
        a.node().ephemeral(),
        b.node().ephemeral(),
        c.node().ephemeral(),
    );
    let (a_id, b_id) = (peer_of(&a), peer_of(&b));
    let topic = Topic::new([0xB3; 32]);
    let to_b = Topic::new([0xB4; 32]);
    let to_a = Topic::new([0xB5; 32]);
    let c_hears = ec.subscribe(Filter::new(topic)).await;
    let b_witness = eb.subscribe(Filter::new(to_b)).await;
    let a_witness = ea.subscribe(Filter::new(to_a)).await;
    link(&a, &b).await;
    link(&c, &b).await;

    // b has not subscribed to the topic: a's publication has nowhere to go, though c is
    // subscribed at b (a subscription is never passed on to a hive's other peers), and b
    // publishing is heard by its direct peer c
    ea.publish(topic, b"from a".to_vec()).await.unwrap();
    publish_until_heard(&ea, to_b, b"witness", &b_witness).await;
    assert!(
        never_heard(&c_hears, b"from a"),
        "no gossip through an unsubscribed hive"
    );
    let event = publish_until_heard(&eb, topic, b"from b", &c_hears).await;
    assert_eq!(event.sender, b_id);

    // b subscribes: a now sends it the topic, and b relays what it hears to c, naming a as the
    // sender, and never back to a
    let a_hears = ea.subscribe(Filter::new(topic)).await;
    let b_hears = eb.subscribe(Filter::new(topic)).await;
    let relayed = publish_until_heard(&ea, topic, b"relayed", &c_hears).await;
    assert_eq!(
        relayed.sender, a_id,
        "the sender is the signer, not the relay"
    );
    let at_b = publish_until_heard(&ea, topic, b"relayed", &b_hears).await;
    assert_eq!(at_b.sender, a_id);
    publish_until_heard(&eb, to_a, b"witness", &a_witness).await;
    assert!(
        never_heard(&a_hears, b"relayed"),
        "a never hears its own publication back"
    );

    // b stops listening: it unsubscribes at a, and a's publications no longer reach c through b
    // (a drops its own listener too: a hive that has itself subscribed to a topic publishes to
    // every connection it has, not only to the peers subscribed at it, since they are the relays
    // it subscribed through)
    drop(b_hears);
    drop(a_hears);
    // a handles each frame as a task of its own (see `resubscribe`), so when it has handled the
    // unsubscribe is not ordered with anything: probe until a publication no longer reaches c
    // (it only can through b), after which nothing may
    let mut probes = 0_u32;
    loop {
        probes += 1;
        let probe = format!("probe {probes}").into_bytes();
        ea.publish(topic, probe.clone()).await.unwrap();
        let relayed = async {
            loop {
                if c_hears.recv().await.expect("the router runs").payload == probe {
                    break;
                }
            }
        };
        if timeout(Duration::from_millis(300), relayed).await.is_err() {
            break;
        }
    }
    ea.publish(topic, b"dropped".to_vec()).await.unwrap();
    publish_until_heard(&ea, to_b, b"witness two", &b_witness).await;
    assert!(
        never_heard(&c_hears, b"dropped"),
        "an unsubscribed hive relays nothing"
    );

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// The individual the fixture's policy serves as.
const LOCAL: u8 = 0xAA;

/// A Keyline whose documents are the test documents of [`TestDirectory`], and the policy over it.
struct Fixture {
    keyline: SqliteKeyline<(), Database>,
    policy: KeylineEphemeralPolicy<SqliteKeyline<(), Database>, TestDirectory>,
}

impl Fixture {
    async fn open() -> Self {
        let keyline = SqliteKeyline::<(), Database>::new(fresh_db().await);
        let policy =
            KeylineEphemeralPolicy::new(keyline.clone(), TestDirectory::default(), id(LOCAL));
        let fixture = Self { keyline, policy };
        // the node's own individual holds standing over the test documents, as a node that
        // takes part in their topics does
        for doc in 1..=2 {
            fixture.grant(doc, LOCAL, Power::Edit).await;
        }
        fixture
    }

    /// The document's own key is the only one that can delegate over it.
    fn issuer(doc: u8) -> Identifier {
        id(doc.wrapping_add(100))
    }

    async fn grant(&self, doc: u8, peer: u8, power: Power) {
        let cert = signed(delegation(
            Self::issuer(doc),
            id(peer),
            Self::issuer(doc),
            power,
        ));
        Keyline::<Sendable>::insert(&self.keyline, vec![cert])
            .await
            .unwrap();
    }

    async fn revoke(&self, doc: u8, peer: u8, power: Power) {
        let granted = delegation(Self::issuer(doc), id(peer), Self::issuer(doc), power);
        let cert = signed(revocation::<()>(Self::issuer(doc), granted.digest()));
        Keyline::<Sendable>::insert(&self.keyline, vec![cert])
            .await
            .unwrap();
    }
}

fn peer(seed: u8) -> PeerId {
    PeerId::new(*id(seed).as_bytes())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_policy_gates_a_documents_topic_by_current_standing_and_leaves_other_topics_open() {
    let fx = Fixture::open().await;
    let policy = &fx.policy;
    // peers 2 (Read), 3 (Relay) and 4 (Edit) hold standing over document 1; 5 holds none; 6
    // held Read over it and lost it
    fx.grant(1, 2, Power::Read).await;
    fx.grant(1, 3, Power::Relay).await;
    fx.grant(1, 4, Power::Edit).await;
    fx.grant(1, 6, Power::Read).await;
    fx.revoke(1, 6, Power::Read).await;
    let peers = [peer(2), peer(3), peer(4), peer(5), peer(6)];
    let gated = Topic::from(tree(1));
    // a topic no document of the hive names (the test documents' trees are one byte repeated)
    let unnamed = Topic::new(std::array::from_fn(|byte| byte as u8));
    let members = [peer(2), peer(3), peer(4)];

    for topic in [gated, unnamed] {
        let admitted = policy
            .filter_authorized_subscribers(topic, peers.to_vec())
            .await;
        let expected: &[PeerId] = if topic == gated { &members } else { &peers };
        assert_eq!(admitted, expected, "{topic}");
        // the three questions never disagree: a peer is admitted to fan-out exactly when it may
        // subscribe and exactly when it may publish
        for peer in peers {
            let allowed = expected.contains(&peer);
            let one = policy
                .filter_authorized_subscribers(topic, vec![peer])
                .await;
            assert_eq!(one.len() == 1, allowed, "{peer:?} on {topic}");
            assert_eq!(
                policy.authorize_subscribe(peer, topic).await.is_ok(),
                allowed
            );
            assert_eq!(policy.authorize_publish(peer, topic).await.is_ok(), allowed);
        }
    }
    // the filter keeps the order it is given and drops, and nothing else
    let reversed: Vec<PeerId> = peers.iter().rev().copied().collect();
    assert_eq!(
        policy.filter_authorized_subscribers(gated, reversed).await,
        vec![peer(4), peer(3), peer(2)]
    );
    assert!(
        policy
            .filter_authorized_subscribers(gated, Vec::new())
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_policy_follows_a_standing_that_moves_in_either_direction() {
    let fx = Fixture::open().await;
    let (policy, topic) = (&fx.policy, Topic::from(tree(2)));
    assert!(policy.authorize_subscribe(peer(2), topic).await.is_err());

    fx.grant(2, 2, Power::Read).await;
    assert!(policy.authorize_subscribe(peer(2), topic).await.is_ok());

    fx.revoke(2, 2, Power::Read).await;
    assert!(
        policy.authorize_subscribe(peer(2), topic).await.is_err(),
        "a revocation counts: the standing asked is the effective one"
    );
    assert!(
        policy
            .filter_authorized_subscribers(topic, vec![peer(2)])
            .await
            .is_empty()
    );
}

/// A write to `doc`, which `node` holds: what rotates the group secret after a membership change,
/// so that the members can seal to each other again.
async fn write(node: &Node, doc: DocumentId) {
    use automerge::ROOT;
    use automerge::transaction::Transactable as _;
    static COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let handle = node
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("the node holds the document");
    handle
        .with_document(move |tx| tx.put(ROOT, format!("k{n}"), "v"))
        .await
        .expect("the write commits");
}

/// A payload on a document's topic is sealed for its members: one linked to the writer only
/// through a relay hears it, and the relay, which may subscribe and forward, opens nothing. What
/// a peer that is not a member (the relay, which holds only `Relay` standing) puts on the topic in
/// the clear is dropped by the members.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_documents_payload_is_sealed_so_a_relay_forwards_what_it_cannot_read() {
    let (owner, relay, reader) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&owner, &relay).await;
    link(&reader, &relay).await;
    introduce(&owner, &reader).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc).await;
    owner
        .grant_doc_access(doc, relay.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    owner
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();
    write(&owner, doc).await;
    // the reader holds the new epoch once it reads what the owner wrote in it
    until("the reader holds what the owner wrote", async || {
        let handle = reader.get_doc(&doc).await.unwrap().into_ready(doc);
        let Ok(handle) = handle else { return false };
        handle
            .with_document_read(|doc| doc.get_heads().len())
            .await
            .is_ok()
    })
    .await;

    let (eo, er, ed) = (
        owner.node().ephemeral(),
        relay.node().ephemeral(),
        reader.node().ephemeral(),
    );
    let topic = eo
        .document_topic(doc)
        .expect("the owner holds the document");
    let relay_hears = er.subscribe(Filter::new(topic)).await;
    let reader_hears = ed.subscribe(Filter::new(topic)).await;
    let owner_id = peer_of(&owner);

    let event = publish_until_heard(&eo, topic, b"cursor at 12", &reader_hears).await;
    assert_eq!(event.sender, owner_id, "the signer, not the relay");
    assert_eq!(
        event.payload, b"cursor at 12",
        "the reader opens what was sealed"
    );
    assert!(
        never_heard(&relay_hears, b"cursor at 12"),
        "the relay holds no key and hears nothing of it"
    );

    // a relay may stand on the topic but cannot seal, so its own publish is refused, and one that
    // is modified to send in the clear is not believed by a member
    assert!(matches!(
        er.publish(topic, b"spoof".to_vec()).await,
        Err(PublishError::NoKey { .. })
    ));
    er.publish_unsealed(topic, b"spoof".to_vec()).await;
    publish_until_heard(&eo, topic, b"witness", &reader_hears).await;
    assert!(
        never_heard(&reader_hears, b"spoof"),
        "an unsealed payload on a document's topic is dropped"
    );

    owner.shutdown().await;
    relay.shutdown().await;
    reader.shutdown().await;
}

/// After a membership change the group secret is not derivable until someone writes, and until
/// then a payload on the document's topic is refused rather than sent in the clear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_documents_payload_is_never_sent_in_the_clear_when_there_is_no_key() {
    let pair = Pair::open().await;
    let a = pair.a.node().ephemeral();
    let doc = pair.a.create_doc().await.unwrap();
    write(&pair.a, doc).await;
    let topic = a.document_topic(doc).unwrap();
    a.publish(topic, b"first".to_vec())
        .await
        .expect("the owner wrote in this epoch, so it holds its key");

    pair.a
        .grant_doc_access(doc, pair.b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert!(
        matches!(
            a.publish(topic, b"second".to_vec()).await,
            Err(PublishError::NoKey { .. })
        ),
        "the grant blanked the group secret and nothing was written since"
    );

    write(&pair.a, doc).await;
    a.publish(topic, b"third".to_vec())
        .await
        .expect("the write rotated a secret");

    pair.close().await;
}
