//! Several hives, several individuals each, over the real handshake: the scenes that show the
//! individuals of one hive are independent of one another (laws 1, 8 and 9 of the multi-individual
//! design), and that two hives with two individuals each converge through crossing grants,
//! revocation and a restart. A [`Site`] is one hive on its own database with its individuals
//! registered and each served on a node of its own; [`dial`] links two nodes the way the embedder
//! does, over a transport it holds. A test waits on a public condition ([`until`]), never by
//! driving a round.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use future_form::Sendable;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use subduction_core::transport::Transport;

use super::hub_keyhive::Db;
use super::hub_keyhive::TestEmbedder;
use super::nodes::Client;
use super::nodes::Node;
use super::nodes::until;
use super::rounds::Cuttable;
use crate::BigHive;
use crate::ServingNode;

mod interest;
mod prekey_bundle;
mod stranger;

/// One hive on a database of its own, which outlives the hive, with `seeds`' individuals
/// registered and each served.
pub(super) struct Site {
    embedder: Arc<TestEmbedder>,
    pub(super) hive: Arc<BigHive<Db>>,
    pub(super) who: Vec<IndividualId>,
    nodes: Vec<ServingNode<Db>>,
}

impl Site {
    pub(super) async fn open(seeds: &[u8]) -> Self {
        Self::open_with(seeds, Node::config()).await
    }

    /// [`open`](Self::open) on a database that excludes as the browser's does (see
    /// `sqlite_rs::RuntimeConfig::web_rules`).
    pub(super) async fn open_strict(seeds: &[u8]) -> Self {
        let embedder = TestEmbedder::strict().await;
        let who = seeds
            .iter()
            .map(|seed| embedder.individual(*seed))
            .collect();
        Self::boot(embedder, who, Node::config()).await
    }

    pub(super) async fn open_with(seeds: &[u8], config: crate::Config) -> Self {
        let embedder = TestEmbedder::new().await;
        let who = seeds
            .iter()
            .map(|seed| embedder.individual(*seed))
            .collect();
        Self::boot(embedder, who, config).await
    }

    async fn boot(
        embedder: Arc<TestEmbedder>,
        who: Vec<IndividualId>,
        config: crate::Config,
    ) -> Self {
        let hive = BigHive::open(Arc::clone(&embedder), config).await;
        let mut nodes = Vec::new();
        for individual in &who {
            hive.register_individual(*individual)
                .await
                .expect("the embedder holds the seed");
            nodes.push(
                hive.serve(*individual)
                    .await
                    .expect("the individual serves"),
            );
        }
        Self {
            embedder,
            hive,
            who,
            nodes,
        }
    }

    /// Register and serve one more individual, seed `seed`.
    pub(super) async fn add_individual(&mut self, seed: u8) {
        let individual = self.embedder.individual(seed);
        self.hive
            .register_individual(individual)
            .await
            .expect("the embedder holds the seed");
        self.nodes.push(
            self.hive
                .serve(individual)
                .await
                .expect("the individual serves"),
        );
        self.who.push(individual);
    }

    /// Returns once every served node's loop has applied what was sent to it before this: the
    /// startup of `serve` and the commands it queued are done, so what a node holds is what it
    /// holds at rest.
    pub(super) async fn settled(&self) {
        for node in &self.nodes {
            node.settled().await;
        }
    }

    /// Shut the hive down and open another on the same database: the connections are gone.
    async fn restart(self) -> Self {
        let (embedder, who) = (Arc::clone(&self.embedder), self.who.clone());
        self.shutdown().await;
        Self::boot(embedder, who, Node::config()).await
    }

    pub(super) async fn shutdown(self) {
        for node in self.nodes {
            node.shutdown().await;
        }
        self.hive.shutdown().await;
    }

    /// The database the site's hive runs on.
    pub(super) fn db(&self) -> Database {
        self.embedder.database()
    }

    /// The `i`th individual as peers and Keyline name it.
    pub(super) fn id(&self, i: usize) -> Identifier {
        self.who[i].into()
    }

    /// The `i`th individual takes `of`'s card, as handed out of band.
    async fn take(&self, i: usize, of: &ContactCard) {
        self.hive
            .receive_keyhive_contact_card(self.who[i], of)
            .await
            .expect("an individual takes a card");
    }

    pub(super) async fn create(&self, i: usize) -> DocumentId {
        self.hive
            .create_doc(self.who[i], crate::NewDoc::default())
            .await
            .expect("founds a document")
    }

    pub(super) async fn grant(&self, i: usize, doc: DocumentId, to: Identifier, power: Power) {
        self.hive
            .grant_doc_access(self.who[i], doc, to, power)
            .await
            .expect("grants");
    }

    pub(super) async fn write(&self, i: usize, doc: DocumentId, key: &'static str) {
        let handle = self
            .hive
            .get_doc(&doc, crate::OpenOptions::default())
            .await
            .unwrap();
        handle
            .edit(
                self.who[i],
                crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "v")),
            )
            .await
            .expect("the individual writes");
    }

    /// What the hive reads at `key` of `doc`: `Err` if the document is not held or no individual
    /// of the hive stands over it. A read is of the hive, not of one of its individuals: they are
    /// perfectly connected, and the one machine of a document reads while any of them does.
    async fn peek(&self, doc: DocumentId, key: &'static str) -> Result<Option<String>, ()> {
        let handle = self
            .hive
            .get_doc(&doc, crate::OpenOptions::default())
            .await
            .unwrap();
        // not held is `Err`; a held document is waited for while it hydrates
        if !handle.is_held().await {
            return Err(());
        }
        handle
            .read(move |doc| {
                doc.get(ROOT, key)
                    .unwrap()
                    .map(|(value, _)| value.into_string().unwrap())
            })
            .await
            .map_err(|_| ())
    }

    pub(super) async fn reads(&self, doc: DocumentId, key: &'static str) -> bool {
        matches!(self.peek(doc, key).await, Ok(Some(_)))
    }

    /// The actors of every change of `doc` the hive holds.
    async fn actors(&self, doc: DocumentId) -> BTreeSet<automerge::ActorId> {
        let handle = self
            .hive
            .get_doc(&doc, crate::OpenOptions::default())
            .await
            .unwrap();
        handle
            .read(|doc| {
                doc.get_changes(&[])
                    .iter()
                    .map(|change| change.actor_id().clone())
                    .collect()
            })
            .await
            .expect("reads")
    }
}

/// The nodes `a` and `b` of two sites, linked over `ours` and `theirs` with the real handshake,
/// each holding the other's card first.
async fn dial<T>(a: &Site, i: usize, b: &Site, j: usize, ours: T, theirs: T)
where
    T: Transport<Sendable> + Send + Sync + 'static,
{
    // each serves the part of the principal that pulls it: the same parts are declared on both
    a.hive.index_group_parts(&[b.id(j)]).await;
    b.hive.index_group_parts(&[a.id(i)]).await;
    connect(a, i, b, j, ours, theirs).await;
}

/// [`dial`] with no part declared: what a peer is granted reaches it only by interest. The
/// connection each side holds, `a`'s then `b`'s.
async fn connect<T>(
    a: &Site,
    i: usize,
    b: &Site,
    j: usize,
    ours: T,
    theirs: T,
) -> (crate::Connection, crate::Connection)
where
    T: Transport<Sendable> + Send + Sync + 'static,
{
    a.take(i, b.nodes[j].contact_card()).await;
    b.take(j, a.nodes[i].contact_card()).await;
    let (dialed, accepted) = tokio::join!(
        a.nodes[i].connect(ours, Client::to(&b.nodes[j], a.id(i)), b.id(j)),
        b.nodes[j].accept(
            b.nodes[j].admit().unwrap(),
            theirs,
            Client::to(&a.nodes[i], b.id(j))
        ),
    );
    let (dialed, accepted) = (dialed.expect("dials"), accepted.expect("accepts"));
    assert_eq!(dialed.peer, b.id(j));
    assert_eq!(accepted.peer, a.id(i));
    (dialed, accepted)
}

/// [`dial`] over a plain channel.
pub(super) async fn link(a: &Site, i: usize, b: &Site, j: usize) {
    let (ours, theirs) = subduction_core::connection::test_utils::ChannelTransport::pair();
    dial(a, i, b, j, ours, theirs).await;
}

#[tokio::test]
async fn controlled_realm_serves_held_history_while_quota_blocks_pulls() {
    let (reader, mut host) = (Site::open(&[164]).await, Site::open(&[165]).await);
    host.nodes[0].restrict_replication();
    host.take(0, reader.nodes[0].contact_card()).await;
    let held = host.create(0).await;
    let other = host.create(0).await;
    for doc in [held, other] {
        host.write(0, doc, "before").await;
        host.grant(0, doc, reader.id(0), Power::Read).await;
    }
    let blocked = host.nodes[0].replication_budget(&[held, other], 1).await;
    assert!(*blocked.borrow());
    let (_, incoming) = link_undeclared(&reader, 0, &host, 0).await;
    reader.nodes[0]
        .sync_keyhive_with_peer(host.id(0))
        .await
        .unwrap();
    let fetch = |doc| reader.nodes[0].sync_doc_with_peer(doc, host.id(0));
    // A reservation alone cannot grant access, even to a reader with standing.
    assert!(matches!(
        fetch(held).await,
        Err(crate::SyncDocError::Unauthorized)
    ));
    assert!(host.nodes[0].select_replication(&incoming, &[held]).await);
    assert!(
        host.hive
            .object_routes(host.who[0], reader.id(0))
            .is_empty(),
        "quota parks the pull driver"
    );
    assert!(matches!(
        fetch(other).await,
        Err(crate::SyncDocError::Unauthorized)
    ));
    fetch(held).await.expect("quota does not block serving");
    assert!(reader.reads(held, "before").await);
    assert!(!reader.reads(other, "before").await);
    // A separate bootstrap reservation for another tree must neither start
    // pulling the held document nor authorize the bootstrap tree on this link.
    let bootstrap = host.nodes[0].replication_budget(&[other], 4_194_304).await;
    assert!(!*bootstrap.borrow());
    assert!(host.nodes[0].select_replication(&incoming, &[held]).await);
    assert!(
        host.hive
            .object_routes(host.who[0], reader.id(0))
            .is_empty()
    );
    fetch(held).await.unwrap();
    assert!(matches!(
        fetch(other).await,
        Err(crate::SyncDocError::Unauthorized)
    ));
    // Expiry retracts the live selection, regardless of the remaining budget.
    assert!(host.nodes[0].select_replication(&incoming, &[]).await);
    assert!(matches!(
        fetch(held).await,
        Err(crate::SyncDocError::Unauthorized)
    ));
    host.shutdown().await;
    reader.shutdown().await;
}

#[tokio::test]
async fn controlled_realm_starts_with_no_content_routes() {
    use subduction_core::connection::test_utils::ChannelTransport;
    let (writer, mut host) = (Site::open(&[162]).await, Site::open(&[163]).await);
    host.nodes[0].restrict_replication();
    writer.hive.index_group_parts(&[host.id(0)]).await;
    writer.take(0, host.nodes[0].contact_card()).await;
    let descriptor = writer.create(0).await;
    let note = writer.create(0).await;
    for doc in [note, descriptor] {
        writer.write(0, doc, "before").await;
        writer.grant(0, doc, host.id(0), Power::Read).await;
    }
    let (a, b) = ChannelTransport::pair();
    let (outgoing, incoming) = connect(&writer, 0, &host, 0, a, b).await;
    assert!(!writer.nodes[0].select_replication(&outgoing, &[]).await);
    assert!(host.nodes[0].select_replication(&incoming, &[]).await);
    until("grant arrived", async || {
        host.hive.agent_access_on(host.id(0), note.into()).await == Some(Power::Read)
    })
    .await;
    let _lease = host
        .hive
        .interest(host.who[0], crate::Subject::Document(note))
        .await
        .unwrap();
    // A real response bigger than the entire reservation must not publish
    // even its first commit, nor mark the missing note as covered.
    let mut exhausted = host.nodes[0]
        .replication_budget(&[descriptor, note], 1)
        .await;
    assert!(
        host.nodes[0]
            .select_replication(&incoming, &[descriptor])
            .await
    );
    exhausted.wait_for(|blocked| *blocked).await.unwrap();
    assert!(!host.reads(descriptor, "before").await);
    let routes = || host.hive.object_routes(host.who[0], writer.id(0));
    until("exhausted history parks pulls", async || {
        routes().is_empty()
    })
    .await;
    // No new session or selection: replacing the budget alone rearms the descriptor.
    let raised = host.nodes[0]
        .replication_budget(&[descriptor, note], 4_194_304)
        .await;
    assert!(!*raised.borrow());
    until("bootstrap descriptor", async || {
        host.reads(descriptor, "before").await
    })
    .await;
    assert_eq!(
        routes(),
        [big_automata_rpc_core::ObjKey::new(
            &keyhive_crypto::identifier::Identifier::from(descriptor).to_bytes()
        )]
    );
    assert!(!host.reads(note, "before").await);
    assert!(host.nodes[0].select_replication(&incoming, &[note]).await);
    until("note after activation", async || {
        host.reads(note, "before").await
    })
    .await;
    assert!(host.nodes[0].select_replication(&incoming, &[]).await);
    assert!(routes().is_empty());
    host.nodes[0].close_connection(&incoming).await;
    assert!(!host.nodes[0].select_replication(&incoming, &[note]).await);
    drop(_lease);
    host.shutdown().await;
    writer.shutdown().await;
}

/// Only the dialer has a card (as when opening a drawer invite). The acceptor must learn the
/// dialer from the wire. Even if the acceptor's round delivers the grant, the dialer's first
/// automatic round must not strand the next caller behind an answer that will never come.
#[tokio::test]
async fn one_sided_contact_delivers_a_grant_and_allows_another_dialer_round() {
    use subduction_core::connection::test_utils::ChannelTransport;

    utils_rs::testing::setup_tracing_once();
    let (dialer, acceptor) = (Site::open(&[160]).await, Site::open(&[161]).await);
    dialer.take(0, acceptor.nodes[0].contact_card()).await;
    let doc = dialer.create(0).await;
    dialer.grant(0, doc, acceptor.id(0), Power::Read).await;
    eprintln!("one-sided contact: grant created; starting handshake");
    let (ours, theirs) = ChannelTransport::pair();
    let (dialed, accepted) = tokio::join!(
        dialer.nodes[0].connect(
            ours,
            Client::to(&acceptor.nodes[0], dialer.id(0)),
            acceptor.id(0)
        ),
        acceptor.nodes[0].accept(
            acceptor.nodes[0].admit().unwrap(),
            theirs,
            Client::to(&dialer.nodes[0], acceptor.id(0))
        ),
    );
    dialed.expect("the dialer connects using the acceptor's card");
    accepted.expect("the acceptor has not taken the dialer's card");
    eprintln!("one-sided contact: handshake complete; waiting on grant");
    until(
        "the acceptor learns the grant on first contact",
        async || {
            acceptor
                .hive
                .agent_access_on(acceptor.id(0), doc.into())
                .await
                == Some(Power::Read)
        },
    )
    .await;
    eprintln!("one-sided contact: grant visible; starting explicit reconciliation");
    dialer.nodes[0]
        .sync_keyhive_with_peer(acceptor.id(0))
        .await
        .expect("a fresh dialer reconciliation completes after first contact");
    eprintln!("one-sided contact: reconciliation complete; shutting down");
    acceptor.shutdown().await;
    dialer.shutdown().await;
}

/// [`link`] with no part declared on either hive. The connection each side holds, `a`'s then
/// `b`'s.
pub(super) async fn link_undeclared(
    a: &Site,
    i: usize,
    b: &Site,
    j: usize,
) -> (crate::Connection, crate::Connection) {
    let (ours, theirs) = subduction_core::connection::test_utils::ChannelTransport::pair();
    connect(a, i, b, j, ours, theirs).await
}

/// The two hives of the scene: `H1` with individuals `a1` and `b1`, `H2` with `a2` and `b2`.
const A1: usize = 0;
const B1: usize = 1;
const A2: usize = 0;
const B2: usize = 1;

/// Link the three pairs the scene's grants need: `a1`-`a2`, `b1`-`b2` and `a2`-`b1`.
async fn link_scene(h1: &Site, h2: &Site) {
    link(h1, A1, h2, A2).await;
    link(h1, B1, h2, B2).await;
    link(h1, B1, h2, A2).await;
}

#[tokio::test]
async fn two_hives_with_two_individuals_each_converge_through_crossing_grants_revocation_and_a_restart()
 {
    let (mut h1, mut h2) = (Site::open(&[1, 2]).await, Site::open(&[3, 4]).await);
    link_scene(&h1, &h2).await;

    // a1 founds D1 and grants a2 edit; b1 founds D2 and grants b2 read; a2 founds D3 and grants
    // b1 edit
    let d1 = h1.create(A1).await;
    h1.grant(A1, d1, h2.id(A2), Power::Edit).await;
    let d2 = h1.create(B1).await;
    h1.grant(B1, d2, h2.id(B2), Power::Read).await;
    let d3 = h2.create(A2).await;
    h2.grant(A2, d3, h1.id(B1), Power::Edit).await;

    // every grantee converges on what it was granted
    h1.write(A1, d1, "one").await;
    h1.write(B1, d2, "two").await;
    h2.write(A2, d3, "three").await;
    until("a2 reads D1", async || h2.reads(d1, "one").await).await;
    until("b2 reads D2", async || h2.reads(d2, "two").await).await;
    until("b1 reads D3", async || h1.reads(d3, "three").await).await;
    h1.write(B1, d3, "three_b").await;
    h2.write(A2, d1, "one_a2").await;
    until("a2 reads b1's write of D3", async || {
        h2.reads(d3, "three_b").await
    })
    .await;
    until("a1 reads a2's write of D1", async || {
        h1.reads(d1, "one_a2").await
    })
    .await;

    // a read names no individual: each hive reads what any of its individuals stands over, so H1
    // reads D2 and D3 (b1 stands) though a1 does not, and D1 (a1 stands) though b1 does not, and
    // H2 reads D1 (a2 stands) though b2 does not, and D2 (b2 stands) though a2 does not. Who
    // stands over what is Keyline's, pinned by `individuals_with_access` below.
    assert!(h1.reads(d2, "two").await, "H1 reads D2 through b1");
    assert!(h1.reads(d3, "three").await, "H1 reads D3 through b1");
    assert!(h1.reads(d1, "one").await, "H1 reads D1 through a1");
    assert!(h2.reads(d1, "one").await, "H2 reads D1 through a2");
    assert!(h2.reads(d2, "two").await, "H2 reads D2 through b2");
    // b2 holds read only: its write is refused locally, and a change it authored regardless
    // (the refusal lifted for the test) is read by no one, since a change whose author never held
    // Edit is withheld (backend.rs)
    let handle = h2
        .hive
        .get_doc(&d2, crate::OpenOptions::default())
        .await
        .unwrap();
    let refused = handle
        .edit(
            h2.who[B2],
            crate::DocEdit::plain(|tx| tx.put(ROOT, "intrusion", "v")),
        )
        .await;
    assert!(
        matches!(refused, Err(crate::coordinator::PlanError::Denied { .. })),
        "{refused:?}"
    );
    drop(handle);
    h2.hive.write_regardless_of_standing();
    h2.write(B2, d2, "intrusion").await;
    h1.write(B1, d2, "ping").await;
    until("b2 reads the ping", async || h2.reads(d2, "ping").await).await;
    assert!(
        !h1.reads(d2, "intrusion").await,
        "b1 reads what a reader wrote"
    );

    // each hive reports exactly the individuals the grants name, in one snapshot
    let holders = |with: &[Vec<(IndividualId, Power)>], of: usize| -> BTreeSet<IndividualId> {
        with[of].iter().map(|(who, _)| *who).collect()
    };
    let on_h1 = h1
        .hive
        .individuals_with_access(&[d1, d2, d3], Power::Read)
        .await;
    assert_eq!(holders(&on_h1, 0), BTreeSet::from([h1.who[A1]]));
    assert_eq!(holders(&on_h1, 1), BTreeSet::from([h1.who[B1]]));
    assert_eq!(holders(&on_h1, 2), BTreeSet::from([h1.who[B1]]));
    let on_h2 = h2
        .hive
        .individuals_with_access(&[d1, d2, d3], Power::Read)
        .await;
    assert_eq!(holders(&on_h2, 0), BTreeSet::from([h2.who[A2]]));
    assert_eq!(holders(&on_h2, 1), BTreeSet::from([h2.who[B2]]));
    assert_eq!(holders(&on_h2, 2), BTreeSet::from([h2.who[A2]]));

    // a1 revokes a2 from D1: a2 stops reading what a1 writes next, and every other grant stands
    h1.hive
        .revoke_doc_access(h1.who[A1], d1, h2.id(A2))
        .await
        .expect("a1 revokes a2");
    h1.write(A1, d1, "after_revocation").await;
    h1.write(B1, d2, "control").await;
    until("b2 reads D2's later write", async || {
        h2.reads(d2, "control").await
    })
    .await;
    assert!(
        !h2.reads(d1, "after_revocation").await,
        "a2 reads what a1 wrote after revoking it"
    );
    assert_eq!(h1.peek(d1, "after_revocation").await, Ok(Some("v".into())));

    // a restart of both hives: the individuals are still registered, nothing is connected, and
    // after the nodes are linked again each reads and writes as before
    h1 = h1.restart().await;
    h2 = h2.restart().await;
    assert_eq!(h1.hive.individuals().len(), 2);
    assert_eq!(h2.hive.individuals().len(), 2);
    assert_eq!(h1.peek(d1, "one").await, Ok(Some("v".into())));
    assert_eq!(h1.peek(d2, "two").await, Ok(Some("v".into())));
    link_scene(&h1, &h2).await;
    h1.write(B1, d2, "after_restart").await;
    until("b2 reads D2 after the restart", async || {
        h2.reads(d2, "after_restart").await
    })
    .await;
    h2.write(A2, d3, "three_after_restart").await;
    until("b1 reads D3 after the restart", async || {
        h1.reads(d3, "three_after_restart").await
    })
    .await;
    assert!(
        !h2.reads(d1, "after_revocation").await,
        "the revocation survives a restart"
    );

    h1.shutdown().await;
    h2.shutdown().await;
}

/// Law 8 (P9): one peer connected to two individuals of one hive holds two independent
/// connections, each with a round and a session of its own: losing one leaves the other serving.
#[tokio::test]
async fn law_8_a_peer_connected_to_two_individuals_of_a_hive_holds_two_independent_connections() {
    let (host, peer) = (Site::open(&[1, 2]).await, Site::open(&[9]).await);
    let (ours_a, theirs_a) = Cuttable::pair();
    let (ours_b, theirs_b) = Cuttable::pair();
    dial(&peer, 0, &host, A1, ours_a.clone(), theirs_a.clone()).await;
    dial(&peer, 0, &host, B1, ours_b, theirs_b).await;
    assert!(host.nodes[A1].has_session(peer.id(0)) && host.nodes[B1].has_session(peer.id(0)));

    // each individual shares a document with the peer, and the peer reads both through the
    // connection of the individual that founded it
    let (da, db) = (host.create(A1).await, host.create(B1).await);
    host.grant(A1, da, peer.id(0), Power::Edit).await;
    host.grant(B1, db, peer.id(0), Power::Edit).await;
    host.write(A1, da, "a").await;
    host.write(B1, db, "b").await;
    until("the peer reads both", async || {
        peer.reads(da, "a").await && peer.reads(db, "b").await
    })
    .await;

    // the connection to A1 is lost: A1's session ends, B1's stands and keeps delivering
    ours_a.cut();
    theirs_a.cut();
    until("A1's session ends", async || {
        !host.nodes[A1].has_session(peer.id(0))
    })
    .await;
    assert!(
        host.nodes[B1].has_session(peer.id(0)),
        "B1's connection is unaffected"
    );
    host.write(B1, db, "b_later").await;
    until(
        "the peer reads what B1 wrote after A1 was lost",
        async || peer.reads(db, "b_later").await,
    )
    .await;
    host.write(A1, da, "a_later").await;
    let (ours, theirs) = subduction_core::connection::test_utils::ChannelTransport::pair();
    dial(&peer, 0, &host, A1, ours, theirs).await;
    until(
        "the peer reads what A1 wrote once connected again",
        async || peer.reads(da, "a_later").await,
    )
    .await;

    peer.shutdown().await;
    host.shutdown().await;
}

/// A node's accept limits turn a peer away at accept and touch no connection that stands: the
/// peer over its own limit is refused after the handshake names it (and the connection it holds
/// keeps its session and its end), and a node at its total refuses at `admit`, before any byte of
/// the arriving connection is read, until a connection ends and gives its place back.
#[tokio::test]
async fn a_peer_over_the_per_peer_limit_and_a_node_over_its_total_are_refused_and_standing_connections_stand()
 {
    let config = crate::Config {
        accept: crate::AcceptLimits {
            total: 2,
            per_peer: 1,
        },
        ..Node::config()
    };
    let host = Site::open_with(&[1], config).await;
    let peers = Site::open(&[2, 3, 4]).await;
    let (_dialed, held) = link_undeclared(&peers, 0, &host, 0).await;

    // the same peer again: the handshake names it, and it holds its one
    let (ours, theirs) = subduction_core::connection::test_utils::ChannelTransport::pair();
    let admission = host.nodes[0].admit().expect("room under the total");
    let (dialed, refused) = tokio::join!(
        peers.nodes[0].connect(ours, Client::to(&host.nodes[0], peers.id(0)), host.id(0)),
        host.nodes[0].accept(admission, theirs, Client::to(&peers.nodes[0], host.id(0))),
    );
    assert!(
        matches!(refused, Err(crate::NetError::AcceptLimit(_))),
        "{refused:?}"
    );
    // the dialer's handshake finished before the acceptor named it a refusal: it is left with a
    // transport the acceptor dropped, which its own node sees end
    drop(dialed);
    assert_eq!(host.nodes[0].connections(peers.id(0)).await.len(), 1);
    assert!(host.nodes[0].has_session(peers.id(0)));
    assert!(!held.is_closed(), "the standing connection is untouched");
    // the refused attempt gave its place back: a peer that is not over its own limit still fits
    let (_other, other_held) = link_undeclared(&peers, 1, &host, 0).await;

    // two are held, which is the total: a third is refused before it is read
    assert!(matches!(
        host.nodes[0].admit(),
        Err(crate::NetError::AcceptLimit(_))
    ));
    assert!(host.nodes[0].has_session(peers.id(0)) && host.nodes[0].has_session(peers.id(1)));

    // a connection that ends gives its place back
    host.nodes[0].close_connection(&other_held).await;
    drop(host.nodes[0].admit().expect("a place is free again"));

    peers.shutdown().await;
    host.shutdown().await;
}

/// C74 F1, a pin: on the browser backend a revocation hangs the hive. `register` reads the
/// delegation a revocation revokes through the keyhive driver's routed Keyline handle after the
/// run has handed its write transaction to the part store (`SharedTx::close`), so the routed
/// handle finds its slot empty and opens a snapshot of its own under the writer that the same
/// task holds. Native lets that read run beside the writer; the browser's one connection waits for
/// itself (`sqlite_rs::RuntimeConfig::web_rules` panics naming both acquisitions once the wait
/// outlasts its grace). It was red until the read went through the transaction the run holds, which it now does.
#[tokio::test]
async fn a_revocation_does_not_open_a_snapshot_under_its_own_writer() {
    let (owner, reader) = (Site::open_strict(&[1]).await, Site::open(&[2]).await);
    link(&owner, 0, &reader, 0).await;
    let doc = owner.create(0).await;
    owner.grant(0, doc, reader.id(0), Power::Read).await;
    owner
        .hive
        .revoke_doc_access(owner.who[0], doc, reader.id(0))
        .await
        .expect("revokes");
    reader.shutdown().await;
    owner.shutdown().await;
}

/// The public keys of every key pair each individual of `site` holds, from the rows.
async fn key_pairs(site: &Site) -> BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>> {
    let rows = crate::sqlite::queries::key_pair_publics(&site.embedder.database())
        .await
        .expect("the key pairs are listed");
    let mut by: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>> = BTreeMap::new();
    for row in rows {
        by.entry(row.individual_id)
            .or_default()
            .insert(row.public_key);
    }
    by
}

/// Law 1: after the individuals of one database have written the same document, no key of one is
/// a key of the other: signing keys, every prekey and leaf key in the rows, the endpoints the
/// nodes sign their sessions as, and the automerge actors of what each wrote.
#[tokio::test]
async fn law_1_the_individuals_of_one_hive_share_no_key_endpoint_or_actor() {
    let site = Site::open(&[1, 2]).await;
    let (a, b) = (site.who[0], site.who[1]);
    site.take(0, site.nodes[1].contact_card()).await;
    let doc = site.create(0).await;
    site.grant(0, doc, site.id(1), Power::Edit).await;

    // each writes alone, so its changes are told from the other's by the actor
    site.write(0, doc, "a1").await;
    site.write(0, doc, "a2").await;
    let after_a = site.actors(doc).await;
    site.write(1, doc, "b1").await;
    site.write(1, doc, "b2").await;
    let all = site.actors(doc).await;
    let actors_b: BTreeSet<_> = all.difference(&after_a).cloned().collect();
    assert!(!after_a.is_empty() && !actors_b.is_empty(), "each wrote");
    assert!(
        after_a.is_disjoint(&actors_b),
        "an actor is of one individual"
    );

    // the keys in the rows
    let pairs = key_pairs(&site).await;
    let (keys_a, keys_b) = (
        &pairs[&Identifier::from(a).to_bytes().to_vec()],
        &pairs[&Identifier::from(b).to_bytes().to_vec()],
    );
    assert!(
        !keys_a.is_empty() && !keys_b.is_empty(),
        "each holds key pairs"
    );
    assert!(
        keys_a.is_disjoint(keys_b),
        "a key pair is of one individual"
    );

    // the identities themselves, and what each node signs its sessions as
    assert_ne!(a, b);
    assert_ne!(site.nodes[0].individual(), site.nodes[1].individual());
    assert!(
        !keys_a.contains(&Identifier::from(b).to_bytes().to_vec())
            && !keys_b.contains(&Identifier::from(a).to_bytes().to_vec()),
        "one's signing key is not among the other's key pairs"
    );
    site.shutdown().await;
}

/// Law 9: two individuals writing one document at once never share an actor between concurrent
/// changes: every actor's changes are a contiguous sequence, and both individuals read every
/// write.
#[tokio::test]
async fn law_9_a_burst_of_concurrent_writes_from_two_individuals_uses_distinct_actors() {
    const KEYS: [&str; 8] = ["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"];
    let site = Site::open(&[1, 2]).await;
    site.take(0, site.nodes[1].contact_card()).await;
    let doc = site.create(0).await;
    site.grant(0, doc, site.id(1), Power::Edit).await;

    let burst = |who: usize| {
        let site = &site;
        async move {
            for key in KEYS {
                let key: &'static str = Box::leak(format!("{who}-{key}").into_boxed_str());
                site.write(who, doc, key).await;
            }
        }
    };
    tokio::join!(burst(0), burst(1));

    // the one machine of the document has applied every write by the time it was answered: no
    // wait for it to reach another individual's view
    for owner in [0, 1] {
        for key in KEYS {
            let key: &'static str = Box::leak(format!("{owner}-{key}").into_boxed_str());
            assert!(site.reads(doc, key).await, "{key} is read at once");
        }
    }
    let handle = site
        .hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    let seqs = handle
        .read(|doc| {
            let mut seqs: BTreeMap<automerge::ActorId, Vec<u64>> = BTreeMap::new();
            for change in doc.get_changes(&[]) {
                seqs.entry(change.actor_id().clone())
                    .or_default()
                    .push(change.seq());
            }
            seqs
        })
        .await
        .expect("reads");
    assert!(
        seqs.len() >= 2,
        "the two views wrote as different actors: {seqs:?}"
    );
    for (actor, mut seen) in seqs {
        seen.sort_unstable();
        let expected: Vec<u64> = (1..=seen.len() as u64).collect();
        assert_eq!(seen, expected, "the changes of {actor} are one sequence");
    }
    drop(handle);
    site.shutdown().await;
}

/// A relay is an individual like any other: it founds a document, grants a user, and writes, all
/// signed as itself with the keyhive state of its own instance, and the user reads what it
/// published through the relay's own node. (The first serving-as relays signed with the relay's
/// key while taking cards from the host's keyhive, which only a workaround could publish through.)
#[tokio::test]
async fn a_relay_individual_publishes_as_itself_and_a_user_reads_it() {
    let (host, user) = (Site::open(&[1, 2]).await, Site::open(&[9]).await);
    const RELAY: usize = 1;
    let (ours, theirs) = subduction_core::connection::test_utils::ChannelTransport::pair();
    dial(&user, 0, &host, RELAY, ours, theirs).await;

    let doc = host.create(RELAY).await;
    host.grant(RELAY, doc, user.id(0), Power::Edit).await;
    host.write(RELAY, doc, "from_the_relay").await;
    until("the user reads what the relay published", async || {
        user.reads(doc, "from_the_relay").await
    })
    .await;
    // and the user publishes back through the relay
    user.write(0, doc, "from_the_user").await;
    until("the relay reads what the user published", async || {
        host.reads(doc, "from_the_user").await
    })
    .await;
    // the host's other individual holds no standing over the relay's document (a Keyline fact:
    // the host reads it all the same, through the relay, since a read names no individual)
    let holders = host.hive.individuals_with_access(&[doc], Power::Read).await;
    assert_eq!(
        holders[0].iter().map(|(who, _)| *who).collect::<Vec<_>>(),
        vec![host.who[RELAY]]
    );
    assert!(host.reads(doc, "from_the_relay").await);

    user.shutdown().await;
    host.shutdown().await;
}

/// A seeded random run over two hives with two individuals each, who all found a document and
/// grant everyone else edit: individuals write at random, links are cut and dialed again, and a
/// hive restarts, and in the end every individual of both hives reads every write. The seed is
/// `TEST_SEED` (or a fresh one), printed so a failure replays; this is a single run, not a sweep.
#[tokio::test]
async fn long_af_test_two_hives_with_two_individuals_each_converge_under_random_writes_cuts_and_restarts()
 {
    use rand08::Rng as _;
    use rand08::SeedableRng as _;

    const OPS: usize = 40;
    let seed: u64 = std::env::var("TEST_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(rand08::random);
    eprintln!("TEST_SEED={seed}");
    let mut rng = rand08::rngs::StdRng::seed_from_u64(seed);

    let mut sites = vec![Site::open(&[1, 2]).await, Site::open(&[3, 4]).await];
    // every link the run holds: (individual of hive 0, individual of hive 1) and its two ends
    let mut links: Vec<((usize, usize), (Cuttable, Cuttable))> = Vec::new();
    for i in 0..2 {
        for j in 0..2 {
            let pair = Cuttable::pair();
            dial(&sites[0], i, &sites[1], j, pair.0.clone(), pair.1.clone()).await;
            links.push(((i, j), pair));
        }
    }

    // the individuals of one hive know each other's cards (a grant needs the grantee's)
    for site in &sites {
        site.take(0, site.nodes[1].contact_card()).await;
        site.take(1, site.nodes[0].contact_card()).await;
    }

    // every individual founds a document and grants all the others edit
    let everyone: Vec<(usize, usize)> = (0..2).flat_map(|s| (0..2).map(move |i| (s, i))).collect();
    let mut docs = Vec::new();
    for &(s, i) in &everyone {
        let doc = sites[s].create(i).await;
        for &(other_s, other_i) in &everyone {
            if (other_s, other_i) != (s, i) {
                sites[s]
                    .grant(i, doc, sites[other_s].id(other_i), Power::Edit)
                    .await;
            }
        }
        sites[s].write(i, doc, "init").await;
        docs.push(doc);
    }

    // the grants and the first write of every document have reached everyone before the random
    // part starts (a document nobody has written has no tree to hold yet)
    // (no timeout of its own: the run's nextest limit is the bound)
    loop {
        let mut missing = false;
        for doc in &docs {
            for site in &sites {
                missing |= !site.reads(*doc, "init").await;
            }
        }
        if !missing {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let mut written: Vec<(DocumentId, &'static str)> = Vec::new();
    for op in 0..OPS {
        let pick = rng.gen_range(0..20);
        match pick {
            0 => {
                eprintln!("OP {op}: a link is cut");
                // a link is lost and dialed again
                let at = rng.gen_range(0..links.len());
                let ((i, j), (ours, theirs)) = &links[at];
                ours.cut();
                theirs.cut();
                until("the cut link's sessions end", async || {
                    !sites[0].nodes[*i].has_session(sites[1].id(*j))
                })
                .await;
                let pair = Cuttable::pair();
                dial(&sites[0], *i, &sites[1], *j, pair.0.clone(), pair.1.clone()).await;
                links[at].1 = pair;
            }
            1 => {
                eprintln!("OP {op}: a hive restarts");
                // a hive restarts, and every link is dialed again
                for (_, (ours, theirs)) in &links {
                    ours.cut();
                    theirs.cut();
                }
                let s = rng.gen_range(0..2);
                let old = sites.remove(s);
                sites.insert(s, old.restart().await);
                for ((i, j), _) in &links {
                    until("every session of the old links ends", async || {
                        !sites[0].nodes[*i].has_session(sites[1].id(*j))
                            && !sites[1].nodes[*j].has_session(sites[0].id(*i))
                    })
                    .await;
                }
                for ((i, j), pair) in &mut links {
                    *pair = Cuttable::pair();
                    dial(&sites[0], *i, &sites[1], *j, pair.0.clone(), pair.1.clone()).await;
                }
            }
            _ => {
                let &(s, i) = &everyone[rng.gen_range(0..everyone.len())];
                let doc = docs[rng.gen_range(0..docs.len())];
                let key: &'static str = Box::leak(format!("op{op}").into_boxed_str());
                eprintln!(
                    "OP {op}: individual {i} of hive {s} writes document {}",
                    docs.iter().position(|d| *d == doc).unwrap()
                );
                until("the writer holds the document", async || {
                    sites[s].peek(doc, key).await.is_ok()
                })
                .await;
                sites[s].write(i, doc, key).await;
                written.push((doc, key));
            }
        }
    }

    for (doc, key) in &written {
        for site in &sites {
            until("every individual reads every write", async || {
                site.reads(*doc, key).await
            })
            .await;
        }
    }
    let mut sites = sites.into_iter();
    let (first, second) = (sites.next().unwrap(), sites.next().unwrap());
    first.shutdown().await;
    second.shutdown().await;
}

/// Two individuals of one hive that have each other's cards: one founds a document and grants the
/// other edit, the other writes first, and the founder still reads its own document and what the
/// other wrote.
#[tokio::test]
async fn a_founder_reads_its_own_document_after_a_co_hosted_individual_wrote_first() {
    let site = Site::open(&[1, 2]).await;
    site.take(0, site.nodes[1].contact_card()).await;
    site.take(1, site.nodes[0].contact_card()).await;
    let doc = site.create(1).await;
    site.grant(1, doc, site.id(0), Power::Edit).await;
    until("the grantee holds the document", async || {
        site.peek(doc, "k").await.is_ok()
    })
    .await;
    site.write(0, doc, "from_grantee").await;
    until("the founder reads its own document", async || {
        site.peek(doc, "k").await.is_ok()
    })
    .await;
    until("the founder reads the grantee's write", async || {
        site.reads(doc, "from_grantee").await
    })
    .await;
    site.shutdown().await;
}

/// Shutdown is the reverse of construction, whatever interleaving the other tasks take at its
/// start: the group-part worker ends on the hive's stop, and its wakers outlive it (dropped first,
/// the worker panics on the closed channel; the first panic of a parallel run of `tests::ephemeral::*` was
/// "the group-part worker outlives the hive"). The current-thread runtime plus the hive's
/// `settle_before_stop` runs every task between taking the hive apart and signalling the stop,
/// which a multi-thread run does only when a worker thread happens to be free.
#[tokio::test]
async fn shutdown_stops_the_group_part_worker_by_signal_with_every_task_run_first() {
    let site = Site::open(&[1]).await;
    site.hive.settle_shutdown_before_stop();
    site.shutdown().await;
}
