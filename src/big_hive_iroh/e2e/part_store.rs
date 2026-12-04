//! The replay protocol through the hosted service: a typed client drives a `ReplayClient`
//! machine against a `ReplayService` over a `MemoryPartStore`, in process and over iroh.

use std::collections::BTreeMap;

use big_automata::driver::memory::LwwPayload;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::Holding;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::laws::NAMESPACE;
use big_automata::part_store::laws::add;
use big_automata::part_store::laws::grant;
use big_automata::part_store::laws::obj;
use big_automata::part_store::laws::part;
use big_automata::part_store::laws::principal;
use big_automata::part_store::laws::revoke;
use big_automata::part_store::laws::stage;
use big_automata::part_store::memory::MemoryPartStore;
use big_automata::part_store::memory::NamespacedMemoryStore;
use big_automata::part_store::oracle::PartWrite;
use big_automata::replay::client::ReplayClient;
use big_automata::replay::client::RoundOutcome;
use big_automata::replay::client::TargetOutcome;
use big_automata::replay::client::UpdateOutcome;
use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::Cursor;
use big_automata_rpc_core::LogKey;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::fingerprint::FingerprintSeed;
use big_automata_rpc_core::replay::CloseSession;
use big_automata_rpc_core::replay::PageEvent;
use big_automata_rpc_core::replay::PageSession;
use big_automata_rpc_core::replay::ReplayProtocol;
use big_automata_rpc_core::replay::Route;
use big_automata_rpc_core::replay::SessionError;
use big_automata_rpc_core::replay::TargetAddition;
use big_automata_rpc_core::replay::TargetCursor;
use big_automata_rpc_core::replay::TargetId;
use big_automata_rpc_core::replay::UpdateSession;
use big_automata_rpc_core::sync_rpc::MAX_SUMMARY_PARTS;
use big_automata_rpc_core::sync_rpc::bucket::BucketObjPageEntry;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsRequest;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
use service_client_core_rs::Client as CoreClient;
use service_client_core_rs::UnaryTransport;
use service_client_iroh_rs::IROH_XRPC_HTTP_ALPN;
use service_client_iroh_rs::IrohHttp;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_utils_rs::CallOrigin;
use service_utils_rs::ClientError;
use service_utils_rs::EndpointId;
use service_utils_rs::RequestContext;
use service_utils_rs::ServerBinding;
use service_utils_rs::TransportContext;
use service_utils_rs::xrpc::XrpcRouter;
use service_utils_rs::xrpc::iroh_protocol_handler;
use utils_rs::prelude::Uuid;

use std::sync::Arc;

use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata_rpc_core::sync_rpc::SyncRpcProtocol;
use big_automata_rpc_core::sync_rpc::bucket::BucketsError;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesError;
use method_core::ContextError;
use service_utils_rs::StopToken;

use big_automata_rpc::PeerRpcClient;
use big_automata_rpc::serve::Replay;
use big_automata_rpc::serve::ReplayBinding;
use big_automata_rpc::serve::SyncRpcBinding;
use big_automata_rpc::serve::boot;
use big_automata_sqlite::SqliteAccessRows;
use big_automata_sqlite::SqlitePartStore;

// The crate's end-to-end tests are `e2e`, not `tests`: a `tests/` directory beside `lib.rs` is
// Cargo's integration tests.
mod service_load;

/// The one principal every test client acts as, so the grants and revokes below are its own.
fn client_principal() -> PeerKey {
    principal(0)
}

/// The embedder's mapping under test: the local node and the one endpoint the test lets in act as
/// [`client_principal`]; any other endpoint is refused before the store is read.
fn principal_of(
    allowed: EndpointId,
) -> impl Fn(&RequestContext, &TransportContext) -> Result<PeerKey, ContextError> {
    move |_, transport| match transport {
        TransportContext::Direct {
            origin: CallOrigin::LocalNode,
        } => Ok(client_principal()),
        TransportContext::Direct {
            origin: CallOrigin::Endpoint(endpoint),
        }
        | TransportContext::Iroh { endpoint }
            if *endpoint == allowed =>
        {
            Ok(client_principal())
        }
        _ => Err(ContextError::Unauthenticated),
    }
}

fn booted(allowed: EndpointId) -> (NamespacedMemoryStore, Replay<MemoryPartStore>, StopToken) {
    let host = MemoryPartStore::served([NAMESPACE.clone()]);
    let (replay, stop) = boot(host.clone(), principal_of(allowed));
    (host.ns(&NAMESPACE), replay, stop)
}

/// A stand-in endpoint no test client claims to be.
fn stranger() -> EndpointId {
    EndpointId::from_bytes([9; 32])
}

/// Commits `writes` and answers the rev that stamped their rows. `None` is a commit that changed no
/// row: a policy change (a grant or a revoke) stamps nothing, so it moves no rev.
async fn commit(store: &NamespacedMemoryStore, writes: Vec<PartWrite>) -> Option<u64> {
    let mut tx = store.begin();
    for write in writes {
        stage(store, &mut tx, write).await.unwrap();
    }
    tx.commit()
}

fn part_route(index: u8) -> Route {
    Route::Part {
        part_key: part(index),
    }
}

/// What a method answered, with a transport failure (which no test provokes) crashing the test.
fn answer<T>(result: Result<T, ClientError<SessionError>>) -> Result<T, SessionError> {
    match result {
        Ok(value) => Ok(value),
        Err(ClientError::Method(error)) => Err(error),
        Err(error @ ClientError::Transport { .. }) => panic!("the transport failed: {error}"),
    }
}

/// One replay client's side of a peer: the machine, the cursors it owns (the machine keeps
/// none, law 9) and every row it has received.
struct Puller {
    machine: ReplayClient,
    cursors: BTreeMap<Route, Cursor<LogKey>>,
    received: Vec<PageEvent>,
}

impl Puller {
    fn new(session: u128, wanted: &[Route]) -> Self {
        Self::in_namespace(NAMESPACE.clone(), session, wanted)
    }

    fn in_namespace(namespace: Namespace, session: u128, wanted: &[Route]) -> Self {
        let mut machine = ReplayClient::new(namespace, Uuid::from_u128(session));
        for route in wanted {
            machine.want(route.clone());
        }
        Self {
            machine,
            cursors: default_cursors(wanted),
            received: Vec::new(),
        }
    }

    /// Send updates until the machine has none to send.
    async fn settle<T>(&mut self, client: &CoreClient<T>)
    where
        T: UnaryTransport<UpdateSession>,
    {
        while let Some(update) = self.machine.next_update().cloned() {
            let reply = answer(client.call(RequestContext::root(), update.clone()).await);
            let outcome = self
                .machine
                .update_answered(&update, &reply, &mut Vec::new())
                .expect("the server answers correctly");
            assert!(
                matches!(outcome, UpdateOutcome::Applied { .. }),
                "{outcome:?}"
            );
        }
    }

    /// One round over every acknowledged target from its cursor, `limit` rows at most. Applies
    /// the answer: received rows and advanced cursors. `None` when no target is acknowledged.
    async fn round<T>(
        &mut self,
        client: &CoreClient<T>,
        limit: u32,
    ) -> Option<Vec<(TargetId, Route, TargetOutcome)>>
    where
        T: UnaryTransport<PageSession>,
    {
        let cursors = &self.cursors;
        let request = self
            .machine
            .round(|route| cursors.get(route).cloned(), limit, 0, None)?;
        let reply = answer(client.call(RequestContext::root(), request.clone()).await);
        let mut outcomes = Vec::new();
        let round = self
            .machine
            .round_answered(&request, &reply, &mut outcomes)
            .expect("the server answers correctly");
        assert_eq!(round, RoundOutcome::Answered);
        let page = reply.expect("an answered round carries its page");
        self.received.extend(page.events);
        for (_, route, outcome) in &outcomes {
            if let TargetOutcome::Advance { resume, .. } = outcome {
                self.cursors.insert(route.clone(), resume.clone());
            }
        }
        Some(outcomes)
    }

    /// Pages until every target reports drained; returns how many rounds that took.
    async fn catch_up<T>(&mut self, client: &CoreClient<T>, limit: u32) -> usize
    where
        T: UnaryTransport<PageSession>,
    {
        let mut rounds = 0;
        loop {
            let outcomes = self.round(client, limit).await.expect("a target is held");
            rounds += 1;
            assert!(
                outcomes
                    .iter()
                    .all(|(_, _, outcome)| matches!(outcome, TargetOutcome::Advance { .. })),
                "{outcomes:?}"
            );
            if outcomes.iter().all(|(_, _, outcome)| {
                matches!(outcome, TargetOutcome::Advance { drained: true, .. })
            }) {
                return rounds;
            }
            assert!(rounds < 16, "the pull does not converge");
        }
    }
}

fn default_cursors(wanted: &[Route]) -> BTreeMap<Route, Cursor<LogKey>> {
    wanted
        .iter()
        .map(|route| (route.clone(), Cursor::whole(0)))
        .collect()
}

fn changed(rev: u64, index: u8, value: u8) -> PageEvent {
    PageEvent::Changed {
        rev,
        obj_key: obj(index),
        targets: vec![0],
        payload: LwwPayload::at(value),
    }
}

/// The store's two commits every pull test reads back: object 1 at one rev, object 2 at the next,
/// both members of part 1, which the client's principal may read.
async fn seed(store: &NamespacedMemoryStore) -> (u64, u64) {
    let first = commit(
        store,
        vec![
            grant(&[(1, 0)]),
            LwwPayload::set(&[(1, 10)]),
            add(&[(1, 1)]),
        ],
    )
    .await
    .expect("the writes change a row");
    let second = commit(store, vec![LwwPayload::set(&[(2, 20)]), add(&[(2, 1)])])
        .await
        .expect("the writes change a row");
    (first, second)
}

#[tokio::test]
async fn a_client_machine_pulls_a_part_from_the_hosted_service() {
    let (store, replay, stop) = booted(stranger());
    let (first, second) = seed(&store).await;

    let mut puller = Puller::new(1, &[part_route(1)]);
    puller.settle(&replay.client).await;
    // One row's worth per round, and the two commits are two revs: the pull takes two rounds
    // and one more to see it is caught up.
    let rounds = puller.catch_up(&replay.client, 1).await;
    assert!(rounds >= 2, "{rounds}");

    assert_eq!(
        puller.received,
        [changed(first, 1, 10), changed(second, 2, 20)]
    );
    assert_eq!(puller.cursors[&part_route(1)], Cursor::whole(second));

    // A write after the pull is the next round's row, from the cursor the client kept.
    let third = commit(&store, vec![LwwPayload::set(&[(2, 21)])])
        .await
        .expect("the writes change a row");
    puller.received.clear();
    puller.catch_up(&replay.client, 8).await;
    assert_eq!(puller.received, [changed(third, 2, 21)]);

    answer(
        replay
            .client
            .call(
                RequestContext::root(),
                CloseSession {
                    namespace: NAMESPACE.clone(),
                    session_id: puller.machine.session_id(),
                },
            )
            .await,
    )
    .expect("close");
    stop.stop().await;
}

#[tokio::test]
async fn an_unreadable_part_is_refused_at_the_update_and_a_revoke_refuses_it_at_the_round() {
    let (store, replay, stop) = booted(stranger());
    seed(&store).await;

    // Part 2 is known to no one: admission refuses it without saying why.
    let mut puller = Puller::new(2, &[part_route(1), part_route(2)]);
    let update = puller.machine.next_update().cloned().expect("an update");
    let updated = answer(
        replay
            .client
            .call(RequestContext::root(), update.clone())
            .await,
    )
    .expect("update");
    assert_eq!(updated.refused.len(), 1);
    assert_eq!(
        puller
            .machine
            .update_answered(&update, &Ok(updated), &mut Vec::new())
            .unwrap(),
        UpdateOutcome::Applied { blocked: 1 }
    );
    puller.catch_up(&replay.client, 8).await;
    assert_eq!(puller.received.len(), 2);

    // Access is decided at the round, not at the update: the revoke between rounds makes the
    // held target Refused, and the round carries no row.
    commit(&store, vec![revoke(&[(1, 0)])]).await;
    puller.received.clear();
    let outcomes = puller
        .round(&replay.client, 8)
        .await
        .expect("a target is held");
    assert_eq!(
        outcomes
            .iter()
            .map(|(_, route, outcome)| (route.clone(), outcome.clone()))
            .collect::<Vec<_>>(),
        [(part_route(1), TargetOutcome::Refused)]
    );
    assert!(puller.received.is_empty());
    stop.stop().await;
}

/// The service resolves the `namespace` of each request against the store's registry as it is when
/// the request arrives: a namespace added after the service booted is served over it, and until
/// then it is refused like a part the store does not know.
#[tokio::test]
async fn a_namespace_added_after_the_service_booted_is_served_over_it() {
    let late = Namespace::literal("org.townframe.part.test.late");
    let host = SqlitePartStore::open(
        super::SQLITE
            .ephemeral(big_automata_sqlite::MIGRATIONS)
            .expect("an ephemeral database"),
        Arc::new(web_time::Instant::now),
        big_automata::kit::Rng::os(),
        [(
            NAMESPACE.clone(),
            Holding::served(SqliteAccessRows::new(NAMESPACE.clone())),
        )],
    )
    .await
    .expect("the store opens");
    let (replay, stop) = boot(host.clone(), principal_of(stranger()));

    // Before: the name is not held, and asking for its part is refused at the update.
    let mut before = Puller::in_namespace(late.clone(), 1, &[part_route(1)]);
    let update = before.machine.next_update().cloned().expect("an update");
    let updated = answer(replay.client.call(RequestContext::root(), update).await)
        .expect("an unheld namespace is refused, not an error");
    assert_eq!(updated.refused.len(), 1);

    // The embedder adds the namespace, writes a part the client's principal may read, and the
    // same service answers it with no restart.
    let policy = SqliteAccessRows::new(late.clone());
    let added = host
        .add_namespace(late.clone(), Holding::served(policy.clone()))
        .await
        .expect("the namespace registers");
    let mut tx = host.begin().await.expect("a writer");
    policy
        .grant(&mut tx, &[(part(1), client_principal(), AccessLevel::Read)])
        .await
        .expect("the grant stages");
    added
        .set_payloads(&mut tx, vec![(obj(1), LwwPayload::at(10))])
        .await
        .expect("the payload stages");
    added
        .add_members(&mut tx, &[(obj(1), part(1))])
        .await
        .expect("the member stages");
    let rev = tx.commit().await.expect("commits").expect("a row changed");

    let mut after = Puller::in_namespace(late.clone(), 2, &[part_route(1)]);
    after.settle(&replay.client).await;
    after.catch_up(&replay.client, 8).await;
    assert_eq!(after.received, [changed(rev, 1, 10)]);

    // A namespace the store never held is still refused on the same service.
    let unheld = Namespace::literal("org.townframe.part.test.unheld");
    let mut never = Puller::in_namespace(unheld, 3, &[part_route(1)]);
    let update = never.machine.next_update().cloned().expect("an update");
    let updated = answer(replay.client.call(RequestContext::root(), update).await)
        .expect("an unheld namespace is refused, not an error");
    assert_eq!(updated.refused.len(), 1);
    stop.stop().await;
}
#[tokio::test]
async fn a_session_the_server_does_not_hold_is_unknown() {
    let (_, replay, stop) = booted(stranger());
    let session_id = Uuid::from_u128(3);

    let page = replay
        .client
        .call(
            RequestContext::root(),
            PageSession {
                namespace: NAMESPACE.clone(),
                session_id,
                targets: vec![TargetCursor {
                    target: 0,
                    cursor: Cursor::whole(0),
                }],
                limit: 8,
                hold_ms: 0,
                linger_ms: None,
            },
        )
        .await;
    assert_eq!(answer(page), Err(SessionError::UnknownSession));

    // Only seq 0 opens a session (law 1).
    let update = replay
        .client
        .call(
            RequestContext::root(),
            UpdateSession {
                namespace: NAMESPACE.clone(),
                session_id,
                seq: 1,
                additions: vec![TargetAddition {
                    target: 0,
                    route: part_route(1),
                }],
                generations: vec![],
                removals: Vec::new(),
            },
        )
        .await;
    assert_eq!(answer(update), Err(SessionError::UnknownSession));

    // Closing a session the server does not hold already has the outcome asked for.
    answer(
        replay
            .client
            .call(
                RequestContext::root(),
                CloseSession {
                    namespace: NAMESPACE.clone(),
                    session_id,
                },
            )
            .await,
    )
    .expect("close");
    stop.stop().await;
}

#[tokio::test]
async fn the_principal_seam_decides_before_the_store_is_read() {
    let (_, replay, stop) = booted(stranger());
    // The same service, called as an endpoint the embedder does not admit.
    let outsider = Client::<ReplayProtocol>::new(Transport::direct(
        ReplayBinding::new(Arc::clone(&replay.host)),
        CallOrigin::Endpoint(EndpointId::from_bytes([1; 32])),
    ));
    let result = outsider
        .call(
            RequestContext::root(),
            UpdateSession {
                namespace: NAMESPACE.clone(),
                session_id: Uuid::from_u128(4),
                seq: 0,
                additions: Vec::new(),
                generations: vec![],
                removals: Vec::new(),
            },
        )
        .await;
    assert_eq!(
        answer(result),
        Err(SessionError::Context(
            method_core::ContextError::Unauthenticated
        ))
    );
    stop.stop().await;
}

async fn endpoint() -> iroh::Endpoint {
    iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .clear_ip_transports()
        .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await
        .unwrap()
}

/// The same pull over iroh: the embedder's mapping sees the endpoint the connection
/// authenticated (and refuses every other), and rows round-trip the XRPC wire.
#[tokio::test]
async fn a_client_machine_pulls_a_part_over_iroh() {
    let server = endpoint().await;
    let client_endpoint = endpoint().await;
    let allowed = EndpointId::from_bytes(*client_endpoint.id().as_bytes());
    let (store, replay, stop) = booted(allowed);
    let (first, second) = seed(&store).await;

    let mut router = XrpcRouter::new(1 << 20);
    <ReplayBinding<_> as ServerBinding<ReplayProtocol>>::mount(
        &mut router,
        ReplayBinding::new(Arc::clone(&replay.host)),
    )
    .expect("mount the replay protocol");
    let server_router = iroh::protocol::Router::builder(server.clone())
        .accept(
            IROH_XRPC_HTTP_ALPN,
            // Two connections: the pulling client keeps its own open while the stranger dials in.
            iroh_protocol_handler(router.into_router(), 2, 8),
        )
        .spawn();
    let client = CoreClient::new(IrohHttp::new(
        client_endpoint.clone(),
        server.addr(),
        1 << 20,
    ));

    let mut puller = Puller::new(5, &[part_route(1)]);
    puller.settle(&client).await;
    puller.catch_up(&client, 1).await;
    assert_eq!(
        puller.received,
        [changed(first, 1, 10), changed(second, 2, 20)]
    );

    // Another endpoint reaches the same service and is turned away by the seam.
    let other = endpoint().await;
    let refused = CoreClient::new(IrohHttp::new(other.clone(), server.addr(), 1 << 20))
        .call(
            RequestContext::root(),
            UpdateSession {
                namespace: NAMESPACE.clone(),
                session_id: Uuid::from_u128(6),
                seq: 0,
                additions: Vec::new(),
                generations: vec![],
                removals: Vec::new(),
            },
        )
        .await;
    assert_eq!(
        answer(refused),
        Err(SessionError::Context(
            method_core::ContextError::Unauthenticated
        ))
    );

    server_router.shutdown().await.expect("router shutdown");
    other.close().await;
    client_endpoint.close().await;
    server.close().await;
    stop.stop().await;
}

/// Every call of `BigSyncRpcClient` against the store `seed` wrote, through whatever carries it:
/// summaries (per part, refusal as absence, the cap), the bucket listing, leaf paging with the
/// echoed `after`, and the replay methods delegating to the replay protocol.
async fn exercise_the_rpc_client(client: &impl BigSyncRpcClient, (first, second): (u64, u64)) {
    let asked = |parts: &[(u8, u64)]| PartSummariesRequest {
        namespace: NAMESPACE.clone(),
        parts: parts
            .iter()
            .map(|&(index, since)| (part(index), since))
            .collect(),
    };

    // Part 1 is readable, part 2 is known to no one: the answer names only the first.
    let summaries = client
        .part_summaries(asked(&[(1, 0), (2, 0)]))
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(summaries.summaries.keys().collect::<Vec<_>>(), [&part(1)]);
    let summary = summaries.summaries[&part(1)];
    assert_eq!(summary.member_count, 2);
    assert_eq!(summary.latest_cursor, second);
    assert_eq!(summary.dirty.member_changes, 2);
    let from_first = client
        .part_summaries(asked(&[(1, first)]))
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(from_first.summaries[&part(1)].dirty.member_changes, 1);

    let over = PartSummariesRequest {
        namespace: NAMESPACE.clone(),
        parts: (0..=MAX_SUMMARY_PARTS)
            .map(|index| (PartKey::new(&index.to_be_bytes()), 0))
            .collect(),
    };
    assert_eq!(
        client.part_summaries(over).await.expect("transport"),
        Err(PartSummariesError::TooManyParts {
            cap: MAX_SUMMARY_PARTS
        })
    );

    // The listing: one root bucket holding both members; a refused part is unknown.
    let list = |part_key| GetChangedBucketsRequest {
        namespace: NAMESPACE.clone(),
        part_key,
        offset: BuckId::ROOT,
        to_level: 0,
        since: 0,
        limit_hint: 16,
    };
    let listed = client
        .get_changed_buckets(list(part(1)))
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(listed.buckets.len(), 1);
    assert_eq!(
        (
            listed.buckets[0].id,
            listed.buckets[0].live_count,
            listed.buckets[0].changed_at
        ),
        (BuckId::ROOT, 2, second)
    );
    assert_eq!(
        client
            .get_changed_buckets(list(part(2)))
            .await
            .expect("transport"),
        Err(BucketsError::UnknownPart)
    );

    // Leaves, one entry a page: the second page echoes the position the first named.
    let seed = FingerprintSeed::new(3, 4);
    let leaves = |part_key, after| LeafBucketsRequest {
        namespace: NAMESPACE.clone(),
        part_key,
        since: 0,
        buckets: vec![LeafBucketRequest {
            buck_id: BuckId::ROOT,
            after,
        }],
        seed,
        limit_hint: Some(1),
    };
    let mut pages = Vec::new();
    let mut after = None;
    loop {
        let mut answer = client
            .leaf_buckets(leaves(part(1), after.clone()))
            .await
            .expect("transport")
            .expect("method");
        let page = answer
            .pages
            .remove(&BuckId::ROOT)
            .expect("the asked bucket");
        assert_eq!(page.after, after);
        after = page.next_after.clone();
        let done = after.is_none();
        pages.push(page);
        if done {
            break;
        }
    }
    let entries = pages
        .iter()
        .flat_map(|page| page.entries.iter().cloned())
        .collect::<Vec<_>>();
    let entry = |index, value| BucketObjPageEntry {
        obj_key: obj(index),
        fp: Some(BucketObjPageEntry::fingerprint(
            &seed,
            &obj(index),
            big_automata_rpc_core::part::PayloadDigest::of(&LwwPayload::at(value)).unwrap(),
        )),
    };
    assert_eq!(pages.len(), 2);
    let mut expected = [entry(1, 10), entry(2, 20)];
    expected.sort_by(|a, b| a.obj_key.cmp(&b.obj_key));
    assert_eq!(entries, expected);
    assert_eq!(
        client
            .leaf_buckets(leaves(part(2), None))
            .await
            .expect("transport"),
        Err(BucketsError::UnknownPart)
    );

    // The replay methods are the replay protocol's calls.
    let session_id = Uuid::from_u128(11);
    let updated = client
        .update_replay_session(UpdateSession {
            namespace: NAMESPACE.clone(),
            session_id,
            seq: 0,
            additions: vec![TargetAddition {
                target: 0,
                route: part_route(1),
            }],
            generations: vec![],
            removals: Vec::new(),
        })
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(updated.refused, Vec::<u32>::new());
    let round = || PageSession {
        namespace: NAMESPACE.clone(),
        session_id,
        targets: vec![TargetCursor {
            target: 0,
            cursor: Cursor::whole(0),
        }],
        limit: 8,
        hold_ms: 0,
        linger_ms: None,
    };
    let page = client
        .page_replay_session(round())
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(page.events, [changed(first, 1, 10), changed(second, 2, 20)]);
    client
        .close_replay_session(CloseSession {
            namespace: NAMESPACE.clone(),
            session_id,
        })
        .await
        .expect("transport")
        .expect("method");
    assert_eq!(
        client
            .page_replay_session(round())
            .await
            .expect("transport"),
        Err(SessionError::UnknownSession)
    );
}

#[tokio::test]
async fn the_rpc_client_calls_both_protocols_of_the_hosted_service_in_process() {
    let (store, replay, stop) = booted(stranger());
    let revs = seed(&store).await;
    let client = PeerRpcClient::new(replay.client, replay.rpc_client);
    exercise_the_rpc_client(&client, revs).await;
    stop.stop().await;
}

/// The same calls over iroh: both protocols mounted on one router, one connection.
#[tokio::test]
async fn the_rpc_client_calls_both_protocols_over_iroh() {
    let server = endpoint().await;
    let client_endpoint = endpoint().await;
    let allowed = EndpointId::from_bytes(*client_endpoint.id().as_bytes());
    let (store, replay, stop) = booted(allowed);
    let revs = seed(&store).await;

    let mut router = XrpcRouter::new(1 << 20);
    <ReplayBinding<_> as ServerBinding<ReplayProtocol>>::mount(
        &mut router,
        ReplayBinding::new(Arc::clone(&replay.host)),
    )
    .expect("mount the replay protocol");
    <SyncRpcBinding<_> as ServerBinding<SyncRpcProtocol>>::mount(
        &mut router,
        SyncRpcBinding::new(Arc::clone(&replay.host)),
    )
    .expect("mount the sync rpc protocol");
    let server_router = iroh::protocol::Router::builder(server.clone())
        .accept(
            IROH_XRPC_HTTP_ALPN,
            iroh_protocol_handler(router.into_router(), 1, 8),
        )
        .spawn();
    let wire = IrohHttp::new(client_endpoint.clone(), server.addr(), 1 << 20);
    // The browser's client: `IrohHttp` under the core client, no native transport.
    let client = PeerRpcClient::over_wire(wire);
    exercise_the_rpc_client(&client, revs).await;

    server_router.shutdown().await.expect("router shutdown");
    client_endpoint.close().await;
    server.close().await;
    stop.stop().await;
}

/// Two nodes over the real binding: a driver pulls a part from a hosted store through
/// `PeerRpcClient` over iroh into a memory backend, reaches `Synced`, and follows a later write
/// of the peer.
#[tokio::test]
async fn a_driver_syncs_a_part_between_two_nodes_over_iroh() {
    use big_automata::driver::DriverConfig;
    use big_automata::driver::Facts;
    use big_automata::driver::PeerDriver;
    use big_automata::driver::RouteUpdate;
    use big_automata::driver::memory::MemoryBackend;
    use big_automata::driver::memory::MemoryPeerCursors;
    use big_automata::part_store::PartStoreRead;

    let server = endpoint().await;
    let client_endpoint = endpoint().await;
    let allowed = EndpointId::from_bytes(*client_endpoint.id().as_bytes());
    let (store, replay, stop) = booted(allowed);
    seed(&store).await;

    let mut router = XrpcRouter::new(1 << 20);
    <ReplayBinding<_> as ServerBinding<ReplayProtocol>>::mount(
        &mut router,
        ReplayBinding::new(Arc::clone(&replay.host)),
    )
    .expect("mount the replay protocol");
    <SyncRpcBinding<_> as ServerBinding<SyncRpcProtocol>>::mount(
        &mut router,
        SyncRpcBinding::new(Arc::clone(&replay.host)),
    )
    .expect("mount the sync rpc protocol");
    let server_router = iroh::protocol::Router::builder(server.clone())
        .accept(
            IROH_XRPC_HTTP_ALPN,
            iroh_protocol_handler(router.into_router(), 1, 8),
        )
        .spawn();
    let wire = IrohHttp::new(client_endpoint.clone(), server.addr(), 1 << 20);
    let rpc = PeerRpcClient::over_wire(wire);

    let local = MemoryPartStore::served([NAMESPACE.clone()]).ns(&NAMESPACE);
    let peer = principal(5);
    let facts = Facts::new();
    // the local node's own membership source: objects 1 and 2 are members of part 1, whatever
    // the peer's jobs say
    let backend = MemoryBackend::new(local.clone(), store.clone());
    for at in [1, 2] {
        backend.member_added(&obj(at), &part(1)).await.unwrap();
    }
    let (driver, driver_loop) = PeerDriver::start(
        DriverConfig::new(
            peer.clone(),
            NAMESPACE.clone(),
            "memory",
            big_automata::kit::Rng::os(),
        ),
        Arc::new(std::time::Instant::now),
        facts.clone(),
        backend,
        MemoryPeerCursors::default(),
        local.clone(),
    );
    tokio::spawn(driver_loop);
    driver
        .update_routes(RouteUpdate {
            added_parts: vec![part(1)],
            ..Default::default()
        })
        .await;
    driver.connect(rpc);
    facts
        .wait_for_full_sync([(peer.clone(), part(1))])
        .await
        .expect("part 1 stays wanted");

    let payload_of = async |index: u8| {
        let states = local.obj_states(&[obj(index)]).await.unwrap();
        states[0]
            .as_ref()
            .and_then(|state| state.content.as_ref())
            .map(|(payload, _)| payload.clone())
    };
    assert_eq!(payload_of(1).await, Some(LwwPayload::at(10)));
    assert_eq!(payload_of(2).await, Some(LwwPayload::at(20)));

    // a later write reaches the held round and the local store
    commit(&store, vec![LwwPayload::set(&[(2, 99)])]).await;
    while payload_of(2).await != Some(LwwPayload::at(99)) {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    drop(driver);
    server_router.shutdown().await.expect("router shutdown");
    client_endpoint.close().await;
    server.close().await;
    stop.stop().await;
}
