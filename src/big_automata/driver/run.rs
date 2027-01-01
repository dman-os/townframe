//! The loop: one task per (peer, backend) that owns the machine and runs its commands.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Map;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::fingerprint::FingerprintSeed;
use big_automata_rpc_core::replay::CloseSession;
use big_automata_rpc_core::replay::SessionError;
use big_automata_rpc_core::replay::SessionId;
use big_automata_rpc_core::replay::SessionPage;
use big_automata_rpc_core::replay::SessionUpdated;
use big_automata_rpc_core::sync_rpc::MAX_SUMMARY_PARTS;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsRequest;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesError;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
use futures::FutureExt;
use utils_rs::default;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::prelude::Uuid;

use super::Fact;
use super::Facts;
use super::PeerCursors;
use super::SyncBackend;
use crate::AllowedStrat;
use crate::kit::Clock;
use crate::kit::Rng;
use crate::kit::calls::Aborts;
use crate::kit::calls::Event;
use crate::kit::calls::Pool;
use crate::part_store::PartStoreRead;
use crate::replay::server::MAX_HOLD;
use crate::sync::PeerCursor;
use crate::sync::bucket::BucketMachine;
use crate::sync::bucket::BucketObjLeafPage;
use crate::sync::bucket::FilteredBuckets;
use crate::sync::bucket::filter_buckets;
use crate::sync::bucket::filter_objects;
use crate::sync::lifecycle;
use crate::sync::object_jobs;
use crate::sync::object_jobs::Outcome;
use crate::sync::object_jobs::Settle;
use crate::sync::peer::CallId;
use crate::sync::peer::PeerCommand;
use crate::sync::peer::PeerSync;
use crate::sync::peer::Reply;
use crate::sync::peer::SummaryReply;
use crate::sync::rpc::BigSyncRpcClient;

/// What one driver is: whose parts it pulls, for which backend, and how hard.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    /// The local principal pulling; scopes its cursors alongside `peer`.
    pub local: PeerKey,
    /// The peer pulled from; keys its cursors and its facts.
    pub peer: PeerKey,
    /// The namespace of the peer's part store this driver syncs, and the one its local store handle
    /// is on: every request it makes names it, and its replay session belongs to it. A peer with
    /// two namespaces to sync has two drivers.
    pub namespace: Namespace,
    /// Names the backend in the peer-cursor table: a peer with two backends has two drivers
    /// whose cursors must not meet.
    pub backend: String,
    /// The receive window: unsettled objects admitted before the next replay round waits. At
    /// least 3 (the machine needs room for a `Live` and a `Bulk` round beside a walk).
    pub window: usize,
    /// The cap on objects the machine tracks, including ones waiting out a failure backoff
    /// (law 7 of `ObjectJobs`): the window bounds work in flight, this bounds memory. At least
    /// `window`; once reached, no further objects are admitted until tracked ones settle.
    pub max_tracked: usize,
    /// Fetches in flight at once.
    pub fetch_cap: usize,
    pub strat: AllowedStrat,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    /// The linger hint sent with each held `Live` replay round: the responder answers a burst
    /// of commits within this window as one page, capped by its own linger cap. `None` asks
    /// for the first commit to be answered at once. `Bulk` rounds never send a hint.
    pub live_linger: Option<Duration>,
    /// Where the driver's randomness comes from: the session id of each connection and the
    /// fingerprint seed of each leaf-bucket request. A seeded source makes a run replayable.
    pub rng: Rng,
}

impl DriverConfig {
    pub fn new(
        local: PeerKey,
        peer: PeerKey,
        namespace: Namespace,
        backend: impl Into<String>,
        rng: Rng,
    ) -> Self {
        Self {
            local,
            peer,
            namespace,
            backend: backend.into(),
            rng,
            window: 64,
            max_tracked: 16 * 64,
            fetch_cap: 4,
            strat: AllowedStrat::default(),
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            // a starting point to tune by benchmark
            live_linger: Some(Duration::from_millis(20)),
        }
    }

    fn machine(&self) -> crate::sync::peer::Config {
        let backoffs = (self.min_backoff, self.max_backoff);
        crate::sync::peer::Config {
            lifecycle: lifecycle::Config {
                max_parts: MAX_SUMMARY_PARTS,
                min_backoff: backoffs.0,
                max_backoff: backoffs.1,
            },
            jobs: object_jobs::Config {
                window: self.window,
                max_tracked: self.max_tracked,
                fetch_cap: self.fetch_cap,
                min_backoff: backoffs.0,
                max_backoff: backoffs.1,
            },
            lanes: crate::replay::lanes::Config {
                hold_ms: u32::try_from(MAX_HOLD.as_millis()).expect(ERROR_IMPOSSIBLE),
                live_linger_ms: self.live_linger.map(|linger| {
                    u32::try_from(linger.as_millis()).expect("live linger fits a u32 of millis")
                }),
                bulk_linger_ms: None,
                // a held `Live` round takes at most a quarter of the window, which leaves the
                // machine's requirement that the window exceed twice that
                live_limit: (self.window / 4).max(1),
                // a quarter of the window is what `Bulk` is left even while a walk takes half
                // of it and a held `Live` round a quarter, so the batch is always reachable;
                // the linger only covers long fetches holding the window (lanes law 9)
                bulk_batch: (self.window / 4).max(1),
                bulk_linger: Duration::from_millis(50),
                // a round trip on most links, so an answer on its way is rarely thrown away
                regroup: Duration::from_millis(100),
                min_backoff: backoffs.0,
                max_backoff: backoffs.1,
            },
            strat: self.strat,
            min_backoff: backoffs.0,
            max_backoff: backoffs.1,
        }
    }
}

/// A change of the routes wanted from the peer, incremental as `PeerSync` law 1: nothing is
/// diffed, adding a wanted route or removing an unwanted one is a no-op, and removals apply
/// before additions.
#[derive(Debug, Clone, Default)]
pub struct RouteUpdate {
    pub added_parts: Vec<PartKey>,
    pub removed_parts: Vec<PartKey>,
    pub added_objects: Vec<ObjKey>,
    pub removed_objects: Vec<ObjKey>,
}

enum Input<C> {
    /// With the channel that answers once the update is applied.
    Routes(RouteUpdate, async_channel::Sender<()>),
    Connect(C),
    Disconnect,
}

/// The handle of a running driver. Clones share the driver; it ends, with a `Removed` fact for
/// each of its parts, when the last one is dropped.
pub struct PeerDriver<C> {
    inputs: async_channel::Sender<Input<C>>,
}

impl<C> Clone for PeerDriver<C> {
    fn clone(&self) -> Self {
        Self {
            inputs: self.inputs.clone(),
        }
    }
}

impl<C> PeerDriver<C>
where
    C: BigSyncRpcClient,
{
    /// The handle of a driver and its loop. The loop is a future the embedder spawns on its
    /// runtime (`tokio::spawn` natively, `wasm_bindgen_futures::spawn_local` in the browser);
    /// nothing runs until it is polled. The future is `Send` exactly when the embedder's
    /// client, backend, cursors and store are, because nothing in it is type-erased: natively
    /// it can go to a multi-threaded runtime, and a browser embedder whose futures hold JS
    /// handles spawns it locally.
    ///
    /// The loop ends, with a `Removed` fact for each part, when the last handle drops; a
    /// panic in it is a bug, which the embedder's spawn must surface (the process panic hook
    /// natively). The driver is idle until [`connect`](Self::connect). `local` is the part
    /// store the backend writes: bucket walks filter the peer's listings against it.
    pub fn start<B, K, S>(
        config: DriverConfig,
        clock: Clock,
        facts: Facts,
        backend: B,
        cursors: K,
        local: S,
    ) -> (Self, impl Future<Output = ()> + use<C, B, K, S>)
    where
        B: SyncBackend,
        K: PeerCursors,
        S: PartStoreRead,
    {
        let (inputs, receiver) = async_channel::unbounded();
        let driver = Driver {
            config,
            clock,
            facts,
            backend: Arc::new(backend),
            cursors,
            local: Arc::new(local),
            routes: default(),
            conn: None,
            stale_session: None,
        };
        (Self { inputs }, driver.run(receiver))
    }

    fn send(&self, input: Input<C>) {
        // This handle keeps the channel open, so the loop only goes away by panicking.
        self.inputs
            .try_send(input)
            .expect("the driver loop outlives its handles");
    }

    /// Resolves once the loop has applied the update: its parts are facts from then on
    /// (`Unsynced`, or `Removed`), so a wait asked for right after sees them. The update
    /// applies even if this future is dropped first.
    pub async fn update_routes(&self, update: RouteUpdate) {
        let (applied, done) = async_channel::bounded(1);
        self.send(Input::Routes(update, applied));
        done.recv()
            .await
            .expect("the driver loop answers every update it takes");
    }

    /// A connection to the peer is up: a fresh machine pulls the current routes from the
    /// cursors persisted for them. A connection still up is ended first.
    pub fn connect(&self, client: C) {
        self.send(Input::Connect(client));
    }

    /// The connection is lost. Every call in flight is dropped and every part is `Unsynced`;
    /// only the persisted cursors survive.
    pub fn disconnect(&self) {
        self.send(Input::Disconnect);
    }
}

/// The wanted routes, kept to be re-added on a new connection (law 7).
#[derive(Default)]
struct Routes {
    parts: BTreeSet<PartKey>,
    objects: BTreeSet<ObjKey>,
}

/// What a call came back with, for the machine input that names its kind.
enum Done {
    Summary(SummaryReply),
    Session(Reply<Result<SessionUpdated, SessionError>>),
    Round(Reply<Result<SessionPage, SessionError>>),
    List(Reply<Vec<BucketSummary>>),
    Leaf(Reply<Map<BuckId, BucketObjLeafPage>>),
    Record(Outcome<Settle>),
    Fetch(Outcome<()>),
}

impl Done {
    /// What an aborted call reports (law 2): `Cancelled` for backend work, `Lost` for the
    /// rest. Only backend calls are aborted while their machine lives.
    fn aborted(cmd: &PeerCommand) -> Self {
        match cmd {
            PeerCommand::Summary { .. } => Self::Summary(SummaryReply::Lost),
            PeerCommand::Session { .. } => Self::Session(Reply::Lost),
            PeerCommand::Round { .. } => Self::Round(Reply::Lost),
            PeerCommand::ListBuckets { .. } => Self::List(Reply::Lost),
            PeerCommand::LeafBuckets { .. } => Self::Leaf(Reply::Lost),
            PeerCommand::Record { .. } => Self::Record(Outcome::Cancelled),
            PeerCommand::Fetch { .. } => Self::Fetch(Outcome::Cancelled),
            _ => unreachable!("not a call: {cmd:?}"),
        }
    }
}

/// What the calls of one connection run against.
struct Env<C, B, S> {
    client: C,
    namespace: Namespace,
    rng: Rng,
    backend: Arc<B>,
    local: Arc<S>,
}

/// One connection: the machine and the means to cancel the calls it has in flight. The calls
/// are futures in the loop's own set (a local of [`Driver::run`], so their type is the
/// compiler's and the loop future stays `Send` exactly when they are): nothing runs while the
/// loop is not polled, and the loop clears the set whenever it drops the connection.
struct Conn<C, B, S> {
    sync: PeerSync,
    env: Arc<Env<C, B, S>>,
    aborts: Aborts<CallId>,
}

struct Driver<C, B, K, S> {
    config: DriverConfig,
    clock: Clock,
    facts: Facts,
    backend: Arc<B>,
    cursors: K,
    local: Arc<S>,
    routes: Routes,
    conn: Option<Conn<C, B, S>>,
    /// The session of the connection last dropped, closed through the next one (law 6).
    stale_session: Option<SessionId>,
}

impl<C, B, K, S> Driver<C, B, K, S>
where
    C: BigSyncRpcClient,
    B: SyncBackend,
    K: PeerCursors,
    S: PartStoreRead,
{
    /// Law 1: every input reaches the machine from here, one at a time, and the machine is
    /// never borrowed across an await.
    ///
    /// `calls` holds the futures of the connection's calls in flight and `closes` the best-effort
    /// closes of replaced sessions. Both are locals so that their future types are inferred
    /// rather than boxed (a boxed `dyn Future` would be `!Send` and so would this loop).
    async fn run(mut self, inputs: async_channel::Receiver<Input<C>>) {
        let mut calls = Pool::default();
        let mut closes = Pool::default();
        // Outcomes of calls that ended while a route update read its cursors inline, fed after
        // the flush that owes their cancels (`Pool::drive`).
        let mut ended = Vec::new();
        loop {
            // Outcomes that arrive while a cursor write is awaited are fed at its end, and the
            // machine is owed a flush after them (law 4), so flush until a flush persists nothing.
            loop {
                let (issued, persists) = self.flush();
                calls.extend(issued);
                let fed = !ended.is_empty();
                for (call, done) in ended.drain(..) {
                    self.feed(call, done);
                }
                if persists.is_empty() && !fed {
                    break;
                }
                if !persists.is_empty() {
                    self.persist(persists, &mut calls).await;
                }
            }
            let now = (self.clock)();
            let due = self.conn.as_ref().and_then(|conn| conn.sync.next_due());
            // the closes' arm is the driver's own (law 4 orders it after inputs)
            match calls.wait(&inputs, closes.next(), now, due).await {
                Event::Input(Some(Input::Routes(update, applied))) => {
                    ended = self.update_routes(update, &mut calls).await;
                    // the caller may have stopped waiting: the update stands either way
                    applied.try_send(()).ok();
                }
                Event::Input(Some(Input::Connect(client))) => {
                    // the old connection's calls end with it, before any call of the new one
                    calls.clear();
                    closes.extend(self.connect(client).await);
                }
                Event::Input(Some(Input::Disconnect)) => {
                    self.disconnect();
                    calls.clear();
                }
                // every handle dropped
                Event::Input(None) => break,
                Event::Done((call, done)) => self.feed(call, done),
                Event::Extra(()) | Event::Timer => {}
            }
        }
        self.disconnect();
        for part in std::mem::take(&mut self.routes.parts) {
            self.facts.publish(&self.config.peer, &part, Fact::Removed);
        }
    }

    /// The cursor persisted for each part, `None` for one never seen. A table that answers a
    /// different number of cursors than asked is broken.
    /// Borrows the table and the config alone: the whole driver is not `Sync`.
    async fn cursors_of(
        cursors: &K,
        config: &DriverConfig,
        parts: &[PartKey],
    ) -> Vec<(PartKey, Option<PeerCursor>)> {
        if parts.is_empty() {
            return vec![];
        }
        let cursors = cursors
            .read(&config.local, &config.peer, &config.backend, parts)
            .await
            .expect("the peer-cursor table failed a read");
        assert_eq!(cursors.len(), parts.len(), "the table answers every part");
        parts.iter().cloned().zip(cursors).collect()
    }

    /// Apply a route update. It reads the cursors of the parts it adds inline, driving `calls`
    /// meanwhile (law 9 of the skeleton): a call of the pool may hold a connection the read
    /// waits for. The outcomes that came meanwhile are returned, to be fed after the next flush.
    async fn update_routes<Call: Future>(
        &mut self,
        update: RouteUpdate,
        calls: &mut Pool<Call>,
    ) -> Vec<Call::Output> {
        let removed_parts: Vec<_> = update
            .removed_parts
            .into_iter()
            .filter(|part| self.routes.parts.remove(part))
            .collect();
        let removed_objects: Vec<_> = update
            .removed_objects
            .into_iter()
            .filter(|obj| self.routes.objects.remove(obj))
            .collect();
        let added_parts: Vec<_> = update
            .added_parts
            .into_iter()
            .filter(|part| self.routes.parts.insert(part.clone()))
            .collect();
        let added_objects: Vec<_> = update
            .added_objects
            .into_iter()
            .filter(|obj| self.routes.objects.insert(obj.clone()))
            .collect();
        for part in &removed_parts {
            self.facts.publish(&self.config.peer, part, Fact::Removed);
        }
        for part in &added_parts {
            self.facts.publish(&self.config.peer, part, Fact::Unsynced);
        }
        if self.conn.is_none() {
            return Vec::new();
        }
        let (added, ended) = calls
            .drive(Self::cursors_of(&self.cursors, &self.config, &added_parts))
            .await;
        if let Some(conn) = self.conn.as_mut() {
            conn.sync
                .update(&added, &removed_parts, &added_objects, &removed_objects);
        }
        ended
    }

    /// Law 6: a fresh machine and session, given the current routes with their persisted
    /// cursors.
    ///
    /// Returns the close of the replaced connection's session, which the loop drives to its
    /// end beside everything else.
    async fn connect(&mut self, client: C) -> Option<impl Future<Output = ()> + use<C, B, K, S>> {
        self.disconnect();
        let parts: Vec<_> = self.routes.parts.iter().cloned().collect();
        let added = Self::cursors_of(&self.cursors, &self.config, &parts).await;
        let objects: Vec<_> = self.routes.objects.iter().cloned().collect();
        let mut sync = PeerSync::new(
            self.config.machine(),
            self.config.namespace.clone(),
            Uuid::from_u128(self.config.rng.u128()),
        );
        sync.update(&added, &[], &objects, &[]);
        let env = Arc::new(Env {
            client,
            namespace: self.config.namespace.clone(),
            rng: self.config.rng.clone(),
            backend: Arc::clone(&self.backend),
            local: Arc::clone(&self.local),
        });
        // The peer holds the dropped connection's session until its TTL, and caps the sessions
        // a client may hold, so a reconnect closes it through the new connection. Best effort:
        // the old one's transport is usually what failed, and the peer sweeps expired sessions
        // anyway, so a failed close only means waiting for the TTL.
        let close = self.stale_session.take().map(|session_id| {
            let env = Arc::clone(&env);
            async move {
                let outcome = env
                    .client
                    .close_replay_session(CloseSession {
                        namespace: env.namespace.clone(),
                        session_id,
                    })
                    .await;
                if !matches!(outcome, Ok(Ok(()))) {
                    tracing::debug!(?outcome, "closing the replaced replay session failed");
                }
            }
        });
        self.conn = Some(Conn {
            sync,
            env,
            aborts: default(),
        });
        close
    }

    /// Law 6: the machine says what to cancel; dropping the connection drops those calls, and
    /// nothing is reported to a machine that is gone (ObjectJobs law 10).
    fn disconnect(&mut self) {
        let Some(Conn { sync, aborts, .. }) = self.conn.take() else {
            return;
        };
        self.stale_session = Some(sync.session_id());
        let mut cmds = vec![];
        sync.disconnect(&mut cmds);
        for cmd in cmds {
            let PeerCommand::Cancel { call } = cmd else {
                unreachable!("a disconnect only cancels: {cmd:?}");
            };
            aborts.cancel(&call);
        }
        for part in &self.routes.parts {
            self.facts.publish(&self.config.peer, part, Fact::Unsynced);
        }
    }

    /// Law 2: an outcome goes to the machine once, by the input that names its kind.
    fn feed(&mut self, call: CallId, done: Done) {
        let conn = self.conn.as_mut().expect("calls live in a connection");
        conn.aborts.finish(&call);
        let sync = &mut conn.sync;
        tracing::debug!(target: "instr", call = ?call, "done");
        match done {
            Done::Summary(reply) => sync.summary_replied(call, reply),
            Done::Session(reply) => sync.update_replied(call, reply),
            Done::Round(reply) => sync.round_replied(call, reply),
            Done::List(reply) => sync.list_replied(call, reply),
            Done::Leaf(reply) => sync.leaf_replied(call, reply),
            Done::Record(outcome) => sync.record_ended(call, outcome),
            Done::Fetch(outcome) => sync.fetch_ended(call, outcome),
        }
    }

    /// The flush the machine is owed after every input (law 4), and its commands. Returns the
    /// futures of the calls it issued, for the loop to run, and the cursors to persist, for
    /// [`Driver::persist`].
    #[expect(
        clippy::type_complexity,
        reason = "the issued calls and the cursors to persist are this flush's two outputs"
    )]
    fn flush(
        &mut self,
    ) -> (
        Vec<impl Future<Output = (CallId, Done)> + use<C, B, K, S>>,
        Vec<(PartKey, PeerCursor)>,
    ) {
        let Some(conn) = self.conn.as_mut() else {
            return (vec![], vec![]);
        };
        let mut cmds = vec![];
        conn.sync.flush((self.clock)(), &mut cmds);
        let mut persists = vec![];
        let mut issued = vec![];
        tracing::debug!(
            target: "instr",
            cmds = cmds.len(),
            in_flight = conn.aborts.len(),
            next_due = ?conn.sync.next_due(),
            "flush"
        );
        for cmd in cmds {
            tracing::debug!(target: "instr", ?cmd, "issue");
            match cmd {
                PeerCommand::Cancel { call } => conn.aborts.cancel(&call),
                PeerCommand::PersistCursor { part, cursor } => persists.push((part, cursor)),
                PeerCommand::Restarted {
                    held,
                    peer_generation,
                    peer_latest,
                    ..
                } => tracing::warn!(
                    stored_generation = %held.generation,
                    stored_cursor = held.rev,
                    peer_generation = %peer_generation,
                    peer_latest,
                    "the peer's part is not the one our cursor is in (data loss, an unreminted \
                     restore, or the part was dropped and declared again); the part restarts \
                     from cursor 0"
                ),
                // An edge of a part whose route was removed since is stale: the removal
                // already published `Removed`.
                PeerCommand::Synced { part } => {
                    if self.routes.parts.contains(&part) {
                        self.facts.publish(&self.config.peer, &part, Fact::Synced);
                    }
                }
                PeerCommand::Unsynced { part } => {
                    if self.routes.parts.contains(&part) {
                        self.facts.publish(&self.config.peer, &part, Fact::Unsynced);
                    }
                }
                call => {
                    let id = call_id(&call);
                    let aborted = Done::aborted(&call);
                    let task =
                        conn.aborts
                            .track(id, run_call(Arc::clone(&conn.env), call), aborted);
                    issued.push(async move { (id, task.await) });
                }
            }
        }
        (issued, persists)
    }

    /// Law 5: one write per flush, its entries in the order the machine issued them, and the
    /// loop waits for it: the next batch and a re-added part's read both see it.
    ///
    /// The loop keeps polling `calls` while it waits, and feeds their outcomes once the write is
    /// done. A call is a future only this loop polls, and it may hold something the write needs:
    /// a backend that shares a SQLite file with the cursor table is in a transaction, holding
    /// the file's one writer lease, between two of its statements. Waiting for the write alone
    /// would then wait on a call that is never polled to release it.
    async fn persist<Call>(&mut self, persists: Vec<(PartKey, PeerCursor)>, calls: &mut Pool<Call>)
    where
        Call: Future<Output = (CallId, Done)>,
    {
        if persists.is_empty() {
            return;
        }
        let mut finished = vec![];
        {
            let write = self
                .cursors
                .write(
                    &self.config.local,
                    &self.config.peer,
                    &self.config.backend,
                    &persists,
                )
                .fuse();
            futures::pin_mut!(write);
            loop {
                let call = calls.next().fuse();
                futures::pin_mut!(call);
                futures::select_biased! {
                    written = write => {
                        written.expect("the peer-cursor table failed a write");
                        break;
                    }
                    done = call => finished.push(done),
                }
            }
        }
        for (call, done) in finished {
            self.feed(call, done);
        }
    }
}

fn call_id(cmd: &PeerCommand) -> CallId {
    match cmd {
        PeerCommand::Summary { call, .. }
        | PeerCommand::Session { call, .. }
        | PeerCommand::Round { call, .. }
        | PeerCommand::ListBuckets { call, .. }
        | PeerCommand::LeafBuckets { call, .. }
        | PeerCommand::Record { call, .. }
        | PeerCommand::Fetch { call, .. } => *call,
        _ => unreachable!("not a call: {cmd:?}"),
    }
}

/// Run one call to its outcome. A transport failure, or an answer the machine cannot take
/// from a correct peer, is `Lost`; a backend failure is `Failed`. Both are retried by the
/// machine (law 9); the warning is the only trace they leave.
async fn run_call<C, B, S>(env: Arc<Env<C, B, S>>, cmd: PeerCommand) -> Done
where
    C: BigSyncRpcClient,
    B: SyncBackend,
    S: PartStoreRead,
{
    match cmd {
        PeerCommand::Summary { parts, .. } => Done::Summary(
            match env
                .client
                .part_summaries(PartSummariesRequest {
                    namespace: env.namespace.clone(),
                    parts,
                })
                .await
            {
                Ok(Ok(summaries)) => SummaryReply::Summaries(summaries.summaries),
                Ok(Err(PartSummariesError::TooManyParts { cap })) => {
                    SummaryReply::TooManyParts { cap }
                }
                Ok(Err(error)) => lost(&error, SummaryReply::Lost),
                Err(error) => lost(&error, SummaryReply::Lost),
            },
        ),
        PeerCommand::Session { update, .. } => {
            Done::Session(answered(env.client.update_replay_session(update).await))
        }
        PeerCommand::Round { page, .. } => {
            Done::Round(answered(env.client.page_replay_session(page).await))
        }
        PeerCommand::ListBuckets {
            part_key,
            offset,
            since,
            working_level,
            ..
        } => Done::List(list_buckets(&env, part_key, offset, since, working_level).await),
        PeerCommand::LeafBuckets {
            part_key,
            since,
            buckets,
            ..
        } => {
            let seed = FingerprintSeed::new(env.rng.u64(), env.rng.u64());
            let request = LeafBucketsRequest {
                namespace: env.namespace.clone(),
                part_key: part_key.clone(),
                since,
                buckets,
                seed,
                limit_hint: Some(BucketMachine::LEAF_BUCKET_LIMIT_HINT),
            };
            Done::Leaf(match env.client.leaf_buckets(request).await {
                Ok(Ok(pages)) => Reply::Answer(
                    filter_objects(part_key, pages.pages, seed, &*env.local)
                        .await
                        .expect("the local part store failed a read"),
                ),
                Ok(Err(error)) => lost(&error, Reply::Lost),
                Err(error) => lost(&error, Reply::Lost),
            })
        }
        PeerCommand::Record { job, .. } => Done::Record(match env.backend.record(job).await {
            Ok(settle) => Outcome::Succeeded(settle),
            Err(error) => lost(&error, Outcome::Failed),
        }),
        PeerCommand::Fetch { job, .. } => Done::Fetch(match env.backend.fetch(job).await {
            Ok(()) => Outcome::Succeeded(()),
            Err(error) => lost(&error, Outcome::Failed),
        }),
        _ => unreachable!("not a call: {cmd:?}"),
    }
}

fn lost<T>(error: &dyn std::fmt::Debug, outcome: T) -> T {
    tracing::warn!(?error, "a call failed; the machine retries it");
    outcome
}

/// A method's own error is the call's answer; a transport failure is a lost call.
fn answered<T, E>(result: Result<Result<T, E>, crate::sync::rpc::RpcError>) -> Reply<Result<T, E>> {
    match result {
        Ok(answer) => Reply::Answer(answer),
        Err(error) => lost(&error, Reply::Lost),
    }
}

/// The filtered listing the machine asks for: list from `offset`, filter against the local
/// part, and relist past a page that filtered to nothing; an empty answer ends the listing.
async fn list_buckets<C, B, S>(
    env: &Env<C, B, S>,
    part_key: PartKey,
    mut offset: BuckId,
    since: Rev,
    working_level: BuckLevel,
) -> Reply<Vec<BucketSummary>>
where
    C: BigSyncRpcClient,
    S: PartStoreRead,
{
    loop {
        let request = GetChangedBucketsRequest {
            namespace: env.namespace.clone(),
            part_key: part_key.clone(),
            offset,
            to_level: working_level,
            since,
            limit_hint: BucketMachine::GET_BUCKET_LIMIT_HINT,
        };
        let listed = match env.client.get_changed_buckets(request).await {
            Ok(Ok(listed)) => listed.buckets,
            Ok(Err(error)) => return lost(&error, Reply::Lost),
            Err(error) => return lost(&error, Reply::Lost),
        };
        match filter_buckets(part_key.clone(), working_level, listed, &*env.local)
            .await
            .expect("the local part store failed a read")
        {
            FilteredBuckets::Done => return Reply::Answer(vec![]),
            FilteredBuckets::Handoff(buckets) => return Reply::Answer(buckets),
            FilteredBuckets::Relist(next) => offset = next,
        }
    }
}
