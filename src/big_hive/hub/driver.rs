//! The Hub driver: one loop that owns the [`Hub`] machine and runs its commands. It follows the
//! skeleton of the other drivers in this crate (the [Document](crate::document::driver) and
//! [Write coordinator](crate::coordinator::driver) drivers, [`big_automata::kit::calls`]): one
//! loop owns the machine, the embedder spawns the loop future, the clock is injected, and the
//! driver adds no queues or concurrency of its own. [`HubHandle::start`] returns the handle and
//! the loop.
//!
//! # What reaches the loop
//!
//! - **Handle inputs**: demand, interest, an epoch move, the peering inputs, a reconcile, a peer's
//!   keyhive notification, a drain. One unbounded channel, as the other drivers have until the windows are measured.
//! - **Document reports**: every Document loop reports its status to the Hub on a channel the
//!   loop owns ([`Reports`](crate::document::driver::Reports)); it is the loop's `extra` arm.
//! - **Call outcomes**: a dial, a round, a step of the change feed.
//! - **`next_due`**: the Hub's timers (interest grace, session backoff).
//!
//! # What each command does
//!
//! | Command | Execution |
//! |---|---|
//! | `StartDocument` | read the document's tree revision, frontier revision and readability from storage, build its `Start`, start the Document loop ([`DocumentHandle::start`]), register it, and hand the loop to the embedder's [`Spawn`] |
//! | `StopDocument` | send the Document its `Stop` input; it answers `Stopped` or `StopRefused` itself, through its reports |
//! | `ToDocument` | send the input to the Document the [`Registry`] holds, checking that its generation is the one the Hub means |
//! | `SaveCursor` | [`Backend::save_cursor`] |
//! | `Dial` | a call on the [`Network`]; its outcome is `Hub::dialed` |
//! | `Close`, `AddRoute`, `RemoveRoute` | [`Network`] |
//! | `StartRound` | a call on [`Rounds`]; its outcome is `Hub::round_done` |
//! | `CancelRound` | drop the call's future; it still reports `Cancelled` |
//! | `RoundResolved` | answer the caller of [`HubHandle::reconcile`] with how its wait ended ([`RoundEnd`]); a caller that dropped its future is forgotten ([`Hub::keyhive_cancelled`], law 9b) |
//! | `Drained` | answer the callers of [`HubHandle::drain`] |
//!
//! `StartDocument` and `SaveCursor` are the two commands executed *inline* (the loop awaits
//! them) rather than as calls. A start must finish before the commands after it run: a notice for
//! the new machine follows it in the same flush, and the machine must exist and be registered for
//! the notice to reach it, so a call would need a queue of held commands to be safe. The reads
//! are a few indexed lookups. A cursor save is inline because [`Command::Drained`] may follow it
//! in the same flush, and a caller told "drained" may close the database. The machine is not
//! borrowed across either await (the commands are an owned batch).
//!
//! # The change feed
//!
//! The feed is a [`RevStream`] over [`Backend::trees`] (one entry per tree at its latest revision;
//! the table is the sedimentree store's `sedimentree_trees`). Each step is one call in the pool,
//! and the next step is issued only when the previous one's rows have been given to the Hub, so
//! there is never more than one and the feed has no queue. A step reads a page, then reads the
//! two things the Hub wants with each row ([`FeedRow`]):
//!
//! - `frontier_rev`: [`Backend::frontiers`], read *after* the page, so it can only be newer
//!   than the row's revision if the tree moved since, in which case a later row follows;
//! - `epoch_behind`: the frontier's epoch against [`Backend::epochs`], read only by the startup
//!   scan (a running Hub is told every epoch move as it happens, which is what a restart lost);
//! - `readable`: [`Catalog::readable`].
//!
//! A row names a tree; [`Directory::doc_of`] says which document it is: one feed row per tree,
//! with the document's readability (some registered individual reads it). A tree that belongs to
//! no document of this hive is skipped, and still counts toward the revision's completeness.
//!
//! **Completeness.** A page is hard-capped, so a revision bigger than a page spans several. A
//! revision is complete when the next row has another revision, or when a page's `through` is
//! past it ([`Hub::feed_complete`]): a page ending inside a revision completes only the ones
//! before it. Only then may the Hub's cursor move.
//!
//! **Startup.** The feed is a stream *after the Hub's saved cursor*, so a restart replays only
//! rows the cursor did not settle. When it has replayed to the revision the hive was at when the
//! loop started, the driver runs the **startup stale query**: the documents whose tree is at or
//! below the cursor and ahead of their frontier (the parked ones, whose marks settled while they
//! waited for keys), read as a scan of `(0, cursor]` that gives the Hub only the readable, stale
//! rows. While it runs the live feed waits (it is one step at a time), which delays a commit
//! made during startup by the scan. Only after both is the feed live.
//!
//! # Stopping
//!
//! A Document answers its own `Stop` (see the Hub's law 2), and its loop ends when it does. The
//! driver removes it from the [`Registry`] on `Stopped`, before the Hub hears it, so a start the
//! Hub then issues registers a loop that is not in the way. A Hub that has been drained has
//! stopped every Document, so [`HubHandle::drain`] is the shutdown: handles dropped before it
//! panic the loop, because Documents still running would report to a Hub that is gone.
//!
//! # Keyhive epoch moves
//!
//! [`HubHandle::epoch_moved`] takes the documents whose keyhive epoch or readers moved, which the
//! keyhive driver reports as [`Notice::EpochMoved`](crate::keyhive_driver::Notice) when a locked
//! operation commits; the composition forwards the list (see the Hub's module docs, "Where epoch
//! moves come from"). The loop handles it inline, between steps: it reads the frontier revisions
//! (before the trees, so a frontier can only be older), the tree revisions and [`Catalog::readable`]
//! for the documents, hands the Hub one [`EpochMove`] each, and only then takes the next input. So
//! moves reach the Hub in the order keyhive committed them, and what is read is at least as new as
//! the commit that moved it.
//!
//! # Not wired
//!
//! - **Sessions and rounds over a real network.** [`Network`] and [`Rounds`] are traits with fakes
//!   in the tests; the peering inputs ([`Peering`]) are the Hub's, and the caller that knows the
//!   peers (Keyline's standing, the connections) sends them.
//! - **Keyhive notifications over a real network.** [`Notice::Notify`](crate::keyhive_driver::Notice)
//!   leaves the keyhive driver and nothing sends it yet: the receiving side is
//!   [`HubHandle::keyhive_changed`], which starts a waiter-less round. Which transport carries the
//!   hint is undecided.
//!
//! # Laws
//!
//! The driver laws of the Document driver, for this machine: every command executes once, every
//! call's outcome is reported once (a cancelled call reports `Cancelled`), and every waiter (a
//! demand, a reconcile, a drain) is answered once.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::kit::Clock;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::RevStream;
use big_automata::sessions::interest::Tier;
use big_automata_rpc_core::Rev;
use futures::channel::oneshot;
use futures::future::Either;
use keyhive_core::principal::individual::id::IndividualId;
use sedimentree_core::id::SedimentreeId;

use super::Availability;
use super::Boot;
use super::Command;
use super::Draining;
use super::EpochMove;
use super::FeedRow;
use super::Hub;
use super::Name;
use super::RoundEnd;
use super::RoundFailure;
use super::RoundResult;
use super::Settled;
use super::Subject;
use super::ToDoc;
use super::Waiter;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::cipher::PlanOp;
use crate::coordinator::Answer;
use crate::coordinator::DocId;
use crate::coordinator::Entry;
use crate::coordinator::PlanError;
use crate::coordinator::driver::CoordinatorHandle;
use crate::coordinator::driver::Documents;
use crate::document::ActorOf;
use crate::document::CallId;
use crate::document::Rejected;
use crate::document::Start;
use crate::document::Work;
use crate::document::Written;
use crate::document::driver::DocumentHandle;
use crate::document::driver::Input as DocumentInput;
use crate::document::driver::Reports;
use crate::executor::Rows;
use crate::translate::Directory;

/// How many feed entries a step reads at most.
const PAGE: Limits = Limits {
    max_entries: NonZeroUsize::new(256).unwrap(),
    max_bytes: None,
};

#[derive(Debug, Clone, Default)]
pub struct Config {
    pub hub: super::Config,
    pub document: crate::document::driver::Config,
    /// Where the loop reports its inputs, commands and outcomes ([`crate::observe`]).
    pub observer: crate::Observer,
}

/// What the node knows about its documents that the hive's storage does not: whether it can read
/// one. Which document a feed row's tree is comes from the [`Directory`] it extends.
/// [`KeylineCatalog`](super::catalog::KeylineCatalog) is the production one.
pub trait Catalog: Directory {
    /// Whether this node can read each document now, in the order asked: some registered
    /// individual stands at `Read` or more over it (Keyline's answer).
    fn readable(&self, docs: &[DocId]) -> impl Future<Output = Vec<bool>>;

    /// Whether each document is in the node's heads scope now ([`crate::scope`]), in the order
    /// asked: whether it owes the node a frontier. Read with the readability, so the two answers
    /// are of the same moment as nearly as the stores allow.
    fn heads(&self, docs: &[DocId]) -> impl Future<Output = Vec<bool>>;

    /// Whether each `(document, writer)` may be written by that individual now, in the order
    /// asked: the writer's **current** effective power over the document is `Edit` or more. This is the standing of
    /// our own write at this moment, not "ever held `Edit`" (the Document's author filter over
    /// what others wrote), so a downgrade or revocation refuses the next write.
    fn writable(&self, asks: &[(DocId, IndividualId)]) -> impl Future<Output = Vec<bool>>;

    /// Whether each `(who, principal)` holds any standing over the principal (a group, say), in
    /// the order asked: the Keyline's effective power of `who` over it is at least `Relay`. It is
    /// what separates a group the node is part of from one it has merely been told the name of.
    fn standing_over(&self, asks: &[(Name, Name)]) -> impl Future<Output = Vec<bool>>;
}

/// The sessions and routes the Hub asks the layer above for (`big_node` implements it).
/// The Hub's commands `Dial`, `Close`, `AddRoute` and `RemoveRoute`, one method each.
pub trait Network<P, L> {
    /// Open a session to `peer` as `principal`; `true` if it opened.
    fn dial(&self, peer: P, principal: L) -> impl Future<Output = bool>;
    fn close(&self, peer: P, principal: L);
    fn add_route(&self, subject: Subject, peer: P, principal: L);
    fn remove_route(&self, subject: Subject, peer: P, principal: L);
    /// Whether the part that serves `subject` from `peer` over the session has reached the
    /// peer's head: a [`Subject::Part`]'s own part, and for a [`Subject::Group`] the `principal`'s
    /// own part, which is where the documents a group governs reach it. Never asked of a
    /// document, whose readiness is the Hub's.
    fn synced(&self, subject: &Subject, peer: &P, principal: &L) -> bool;
    /// Confirm the part of `subject` against `peer`'s head again. [`synced`](Self::synced) is
    /// `false` for it from this call until the confirmation is done, and the network then says so
    /// with [`Peering::NetworkMoved`].
    fn verify(&self, subject: &Subject, peer: &P, principal: &L);
}

/// Keyhive sync rounds with a peer over the connection as one of our principals. A round ends with the admission sequence number it covered
/// (see [`Hub::round_done`]), or failed.
pub trait Rounds<P, L> {
    fn round(&self, peer: P, principal: L) -> impl Future<Output = Result<u64, RoundFailure>>;
}

/// How the embedder runs a loop: `tokio::spawn` natively, `spawn_local` in the browser (where a
/// loop holding JS handles is `Send` through `SendWrapper`, ADR 039 section 1). The loop is `Send`
/// because the type parameter the Hub driver is started with says so, which the concrete
/// call site proves (ADR 062 section 7). The spawned task must surface a panic (bring the process
/// down rather than wait for a join).
pub trait Spawn {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static);
}

/// The running Document loops, as the Write coordinator and the Hub driver reach them. One is
/// made first and shared: the coordinator's loop is started with it (it implements
/// [`Documents`]), and so is the Hub driver, which is the only writer.
pub struct Registry<O> {
    /// Written by the Hub driver's loop (a Document started or stopped) and read by the Write
    /// coordinator's loop (to reach the documents of a plan): two loops, so it is shared, and
    /// each use is a lookup or an insert with no await, so a `std` mutex. (The old runtime's hub
    /// owned this table itself, `doc_workers` at `big_repo/runtime2/hub.rs:141`, because its
    /// writes went through the hub's loop; here the coordinator is a loop of its own.)
    docs: Mutex<BTreeMap<DocId, (u64, DocumentHandle<O>)>>,
}

impl<O> Default for Registry<O> {
    fn default() -> Self {
        Self {
            docs: Mutex::default(),
        }
    }
}

impl<O> Registry<O> {
    fn insert(&self, doc: DocId, generation: u64, handle: DocumentHandle<O>) {
        let previous = self.docs.lock().unwrap().insert(doc, (generation, handle));
        assert!(previous.is_none(), "one loop per document (Hub law 1)");
    }

    fn remove(&self, doc: DocId, generation: u64) {
        let (held, _) = self
            .docs
            .lock()
            .unwrap()
            .remove(&doc)
            .expect("a document that stopped was running");
        assert_eq!(
            held, generation,
            "the machine that stopped is the one that ran"
        );
    }

    /// How many Document loops run now.
    pub(crate) fn running(&self) -> usize {
        self.docs.lock().unwrap().len()
    }

    /// The handle of the loop of `generation`, if that is the one that runs.
    fn handle(&self, doc: DocId, generation: u64) -> Option<DocumentHandle<O>> {
        match self.docs.lock().unwrap().get(&doc) {
            Some((held, handle)) if *held == generation => Some(handle.clone()),
            _ => None,
        }
    }

    /// Send `input` to the loop of `generation`; the Hub never means another one.
    fn send_to(&self, doc: DocId, generation: u64, input: DocumentInput<O>) {
        match self.docs.lock().unwrap().get(&doc) {
            Some((held, handle)) if *held == generation => handle.send(input),
            other => panic!(
                "the Hub sent to generation {generation} of document {doc}, which is {:?}",
                other.map(|(held, _)| held)
            ),
        }
    }
}

impl<O> Documents<O> for Registry<O> {
    fn send(&self, doc: DocId, input: DocumentInput<O>) {
        self.docs
            .lock()
            .unwrap()
            .get(&doc)
            .expect("a plan's document has a running loop (the plan holds its demand)")
            .1
            .send(input);
    }
}

/// What the layer above tells the Hub about peers and who may serve what: the Hub's inputs of
/// the same names ([`Hub::peer_connected`], and so on).
#[derive(Debug, Clone)]
pub enum Peering<P, L> {
    /// A connection of `peer` as our `default_principal` is up, named `connection` by the node.
    /// A peer that is already connected as that principal is **replaced** by it (see
    /// [`Hub::peer_connected`]).
    Connected {
        peer: P,
        default_principal: L,
        connection: super::Connection,
    },
    /// The embedder made one of the peer's standing connections its current one
    /// ([`Hub::peer_promoted`]).
    Promoted {
        peer: P,
        principal: L,
        connection: super::Connection,
    },
    /// A connection of `peer` as our `principal` ended: the peer goes only if it was its last.
    Disconnected {
        peer: P,
        principal: L,
        connection: super::Connection,
    },
    /// The sessions that may serve `subject`, the full replacement.
    Standing {
        subject: Subject,
        eligible: BTreeMap<(P, L), Tier>,
    },
    /// The remote refused `subject` on the session.
    Refused { subject: Subject, session: (P, L) },
    /// An open session was lost, not closed by us.
    SessionLost { peer: P, principal: L },
    /// Something the [`Network`] answers for moved (a part became synced, a route was refused, a
    /// peer's certificates were ingested): the callers that wait on a subject look again ([`HubHandle::moves`]).
    NetworkMoved,
    /// The admitted head of the keyhive moved ([`Hub::admission_advanced`]).
    AdmissionAdvanced(u64),
}

enum Input<O, P, L> {
    Demand {
        doc: DocId,
        reply: Demanded<O>,
    },
    Undemand(DocId),
    Lease {
        subject: Subject,
        reply: oneshot::Sender<Result<(), Draining>>,
    },
    Release(Subject),
    Epoch(Vec<DocId>),
    /// The heads scope changed ([`HubHandle::scope_moved`]).
    Scope,
    /// An individual that stands over these documents was registered
    /// ([`HubHandle::readers_moved`]).
    Readers(Vec<DocId>),
    Availability {
        subject: Subject,
        reply: oneshot::Sender<Availability>,
    },
    /// [`HubHandle::document_availability`].
    DocAvailability {
        doc: DocId,
        reply: oneshot::Sender<Availability>,
    },
    /// Which of the writes the node may make now ([`Catalog::writable`]).
    Writable {
        asks: Vec<(DocId, IndividualId)>,
        reply: oneshot::Sender<Vec<bool>>,
    },
    Ready {
        doc: DocId,
        reply: oneshot::Sender<Result<(), Draining>>,
    },
    Settled {
        doc: DocId,
        reply: oneshot::Sender<Result<Settled, Draining>>,
    },
    Peering(Peering<P, L>),
    Reconcile {
        peer: P,
        principal: L,
        /// Named by the handle, so the caller can cancel it (`CancelReconcile`) without the
        /// loop's answer.
        waiter: Waiter,
        reply: oneshot::Sender<RoundEnd>,
    },
    /// The caller of a [`HubHandle::reconcile`] gave up.
    CancelReconcile(Waiter),
    KeyhiveChanged(P, L),
    CardReceived(P),
    Drain(oneshot::Sender<()>),
}

/// The way into a running Hub loop. Clones share it; the loop ends when the last drops.
pub struct HubHandle<O, P, L> {
    inputs: async_channel::Sender<Input<O, P, L>>,
    plans: CoordinatorHandle<O>,
    /// The source of the waiter ids of [`reconcile`](Self::reconcile), shared by every clone.
    waiters: Arc<AtomicU64>,
    /// See [`HubHandle::moves`].
    moves: tokio::sync::watch::Receiver<u64>,
    /// Test-only routing: a plan of one document goes through the Write coordinator too, which
    /// is how the equivalence suite (`tests::write_equiv`) runs the two implementations of the
    /// write protocol against each other.
    #[cfg(test)]
    through_coordinator: bool,
}

impl<O, P, L> Clone for HubHandle<O, P, L> {
    fn clone(&self) -> Self {
        Self {
            inputs: self.inputs.clone(),
            plans: self.plans.clone(),
            waiters: Arc::clone(&self.waiters),
            moves: self.moves.clone(),
            #[cfg(test)]
            through_coordinator: self.through_coordinator,
        }
    }
}

/// The caller's demand for a document's machine: while it is held the document runs, and
/// [`Held::document`] is a handle on that machine. Dropping it undemands.
pub struct Held<O, P, L> {
    doc: DocId,
    document: DocumentHandle<O>,
    inputs: async_channel::Sender<Input<O, P, L>>,
}

impl<O, P, L> Held<O, P, L> {
    pub fn document(&self) -> &DocumentHandle<O> {
        &self.document
    }
}

impl<O, P, L> Drop for Held<O, P, L> {
    fn drop(&mut self) {
        // A loop that died from a panic has closed its inbox, and this guard may be dropped by
        // that very unwind: a second panic here would abort and lose the first message. Outside
        // an unwind a closed inbox is still a broken shutdown order (drain, then drop guards).
        if std::thread::panicking() {
            return;
        }
        self.inputs
            .try_send(Input::Undemand(self.doc))
            .expect("the Hub loop outlives its handles");
    }
}

/// A caller waiting for a document, and what it waits for.
struct Wait {
    doc: DocId,
    reply: WaitReply,
}

enum WaitReply {
    /// Ends on [`Settled::Applied`] only.
    Ready(oneshot::Sender<Result<(), Draining>>),
    /// Ends on any settled availability.
    Settled(oneshot::Sender<Result<Settled, Draining>>),
}

impl WaitReply {
    fn is_canceled(&self) -> bool {
        match self {
            Self::Ready(reply) => reply.is_canceled(),
            Self::Settled(reply) => reply.is_canceled(),
        }
    }

    /// Whether `settled` ends this wait.
    fn wants(&self, settled: &Settled) -> bool {
        match self {
            Self::Ready(_) => *settled == Settled::Applied,
            Self::Settled(_) => true,
        }
    }

    /// Answer the wait; `Err` if its caller is gone.
    fn answer(self, settled: Settled) -> Result<(), ()> {
        match self {
            Self::Ready(reply) => reply.send(Ok(())).map_err(drop),
            Self::Settled(reply) => reply.send(Ok(settled)).map_err(drop),
        }
    }

    fn draining(self) -> Result<(), ()> {
        match self {
            Self::Ready(reply) => reply.send(Err(Draining)).map_err(drop),
            Self::Settled(reply) => reply.send(Err(Draining)).map_err(drop),
        }
    }
}

/// A caller waiting for a round ([`HubHandle::reconcile`]): dropped before the answer, it tells
/// the loop to forget the waiter, which is the old `KeyhiveSyncWaiterGuard` (`handle.rs:759`).
struct Waiting<'a, O, P, L> {
    inputs: &'a async_channel::Sender<Input<O, P, L>>,
    waiter: Waiter,
    answered: bool,
}

impl<O, P, L> Drop for Waiting<'_, O, P, L> {
    fn drop(&mut self) {
        // see `Held`: no second panic while unwinding from the loop's
        if self.answered || std::thread::panicking() {
            return;
        }
        self.inputs
            .try_send(Input::CancelReconcile(self.waiter))
            .expect("the Hub loop outlives its handles");
    }
}

/// An interest lease on a subject: it routes to the sessions that may serve it, and a document
/// stays alive too. Dropping it releases.
pub struct Lease<O, P, L> {
    subject: Subject,
    inputs: async_channel::Sender<Input<O, P, L>>,
}

impl<O, P, L> Drop for Lease<O, P, L> {
    fn drop(&mut self) {
        // see `Held`: no second panic while unwinding from the loop's
        if std::thread::panicking() {
            return;
        }
        self.inputs
            .try_send(Input::Release(self.subject))
            .expect("the Hub loop outlives its handles");
    }
}

impl<O, P, L> HubHandle<O, P, L> {
    /// Build the Hub from the hive's saved cursor and start its driver: the handle and the loop,
    /// which the embedder spawns. `registry` is the one the Write coordinator was started with,
    /// and `plans` that coordinator's handle (every Document is given it).
    #[expect(
        clippy::too_many_arguments,
        reason = "the pieces of one hive, named once"
    )]
    pub async fn start<B, C, K, N, R, S, M, F>(
        config: Config,
        clock: Clock,
        rng: big_automata::kit::Rng,
        backend: Arc<B>,
        cipher: Arc<C>,
        catalog: Arc<K>,
        network: Arc<N>,
        rounds: Arc<R>,
        spawn: S,
        launch: M,
        plans: CoordinatorHandle<O>,
        registry: Arc<Registry<O>>,
    ) -> (
        Self,
        impl Future<Output = ()> + use<B, C, K, N, R, S, M, F, O, P, L>,
    )
    where
        B: Backend + 'static,
        C: Cipher + 'static,
        K: Catalog,
        N: Network<P, L>,
        R: Rounds<P, L>,
        S: Spawn,
        M: Fn(
            crate::document::driver::Config,
            Clock,
            DocId,
            Start,
            Arc<B>,
            Arc<C>,
            CoordinatorHandle<O>,
            Reports,
        ) -> (DocumentHandle<O>, F),
        F: Future<Output = ()> + Send + 'static,
        O: 'static,
        P: Ord + Clone + std::fmt::Debug,
        L: Ord + Clone + std::fmt::Debug,
    {
        let cursor = backend.load_cursor().await;
        let replay_until = backend
            .trees()
            .latest_rev()
            .await
            .expect("the change feed reports its latest revision");
        let (inputs, receiver) = async_channel::unbounded();
        let (reports, report_inbox) = async_channel::unbounded();
        let (moved, moves) = tokio::sync::watch::channel(0);
        let driver = Driver {
            hub: Hub::new(
                config.hub,
                Boot {
                    cursor,
                    nonce: rng.bytes(),
                },
            ),
            document: config.document,
            observer: config.observer,
            clock,
            cursor,
            phase: if replay_until > cursor {
                Phase::Replay {
                    until: replay_until,
                }
            } else {
                Phase::scan(cursor)
            },
            feed: Some(Feed {
                stream: RevStream::new(backend.trees(), (), cursor),
                page: Page::default(),
            }),
            backend,
            cipher,
            catalog,
            network,
            rounds,
            spawn,
            launch,
            plans: plans.clone(),
            form: std::marker::PhantomData,
            registry,
            reports,
            aborts: Aborts::default(),
            serving: Vec::new(),
            reconciling: BTreeMap::new(),
            drains: Vec::new(),
            draining: false,
            ready: Vec::new(),
            touched: BTreeSet::new(),
            moved,
            dirty: false,
            verified: BTreeSet::new(),
        };
        (
            Self {
                inputs,
                plans,
                waiters: Arc::default(),
                moves,
                #[cfg(test)]
                through_coordinator: false,
            },
            driver.run(receiver, report_inbox),
        )
    }

    /// This handle, with a plan of one document going through the Write coordinator as well.
    #[cfg(test)]
    pub(crate) fn through_coordinator(mut self) -> Self {
        self.through_coordinator = true;
        self
    }

    fn send(&self, input: Input<O, P, L>) {
        self.inputs
            .try_send(input)
            .expect("the Hub loop outlives its handles");
    }

    /// Demand the document's machine and wait until it serves: it runs and is not being asked to
    /// stop. While the result is held, the Hub does not stop it. `Err` once the Hub drains.
    pub async fn open(&self, doc: DocId) -> Result<Held<O, P, L>, Draining> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Demand { doc, reply });
        let document = answer.await.expect("the loop answers every demand")?;
        Ok(Held {
            doc,
            document,
            inputs: self.inputs.clone(),
        })
    }

    /// Hold interest in `subject`. `Err` once the Hub drains.
    pub async fn lease(&self, subject: Subject) -> Result<Lease<O, P, L>, Draining> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Lease { subject, reply });
        answer.await.expect("the loop answers every lease")?;
        Ok(Lease {
            subject,
            inputs: self.inputs.clone(),
        })
    }

    /// A counter that moves whenever something a caller waiting on a subject reads may have
    /// changed: a feed row, a Document's report, an epoch move, a peering input, a part's sync
    /// fact ([`Peering::NetworkMoved`]), a lease. A wake-up, not a state: read the availability
    /// again. It moves for more than the subject a waiter asked about, so a waiter that is woken
    /// for nothing reads and sleeps again.
    pub fn moves(&self) -> tokio::sync::watch::Receiver<u64> {
        self.moves.clone()
    }

    /// The one way a write enters the hive: run `writes` as one plan. Every document of it is
    /// demanded first and served, and stays demanded until the plan answers (Hub law 13).
    ///
    /// A plan of several documents goes to the Write coordinator, which commits them together or
    /// not at all. A plan of one document is delegated to the Document machine, which runs the
    /// same protocol with n = 1 itself: through the coordinator it would cost a prepare, a
    /// prepared answer, an apply and a reply more (four channel hops, and a plan per write where
    /// the Document runs a burst as one batch) for the same commit. It is also safe: a single-document write
    /// is a one-lock transaction that waits on nothing but its own commit, so it cannot be part of
    /// a deadlock cycle, and the coordinator exists only to avoid cycles among several documents
    /// (`docs/scratch/big-hive-runtime.md`, the locking table at line 470; commits serialize in
    /// SQLite regardless). The answer is the same either way
    /// ([`PlanError`] names what the Document's [`Rejected`] meant).
    ///
    /// Before either route runs, every entry is checked for write standing
    /// ([`Catalog::writable`]): one whose writer may not write its document refuses the whole
    /// plan with [`PlanError::Denied`], with nothing prepared or stored.
    pub async fn submit(&self, writes: Vec<Entry<O>>) -> Result<Answer<O>, Draining> {
        self.submit_with(writes, None, None).await
    }

    /// [`submit`](Self::submit) for a plan that also commits a locked keyhive operation in its
    /// transaction ([`PlanOp`]): the operation takes the keyhive lock first and the plan's
    /// documents are held by then (lock order: keyhive, then documents). A plan with an operation
    /// always goes to the coordinator, whatever the number of its documents. The operation's own
    /// documents are not the plan's: they are not demanded, checked for write standing or
    /// answered.
    pub async fn submit_with(
        &self,
        mut writes: Vec<Entry<O>>,
        op: Option<PlanOp>,
        rows: Option<Rows>,
    ) -> Result<Answer<O>, Draining> {
        #[cfg(test)]
        let delegate =
            writes.len() == 1 && op.is_none() && rows.is_none() && !self.through_coordinator;
        #[cfg(not(test))]
        let delegate = writes.len() == 1 && op.is_none() && rows.is_none();
        if delegate {
            let Entry { doc, by, work } = writes.pop().expect("one write");
            let held = self.open(doc).await?;
            if let Some(doc) = self.unwritable(&[(doc, by)]).await {
                return Ok(Err(PlanError::Denied { doc }));
            }
            let document = held.document();
            let handle = document.open().await;
            let outcome = match work {
                Work::Op(op) => {
                    document
                        .write(handle, by, op)
                        .await
                        .map(|Written { out, heads }| Written {
                            out: Some(out),
                            heads,
                        })
                }
                Work::Changes(changes) => document
                    .ingest(by, changes)
                    .await
                    .map(|heads| Written { out: None, heads }),
            };
            document.close(handle);
            return Ok(outcome
                .map(|written| vec![(doc, written)])
                .map_err(|why| match why {
                    Rejected::Stale => PlanError::Stale { doc },
                    Rejected::Failed => PlanError::Failed,
                    Rejected::Denied => PlanError::Denied { doc },
                    why => PlanError::Refused { doc, why },
                }));
        }
        // (not iterating `&writes`: a work closure is `Send` but not `Sync`, and a borrow held
        // across the await would make this future `!Send`)
        let asks: Vec<(DocId, IndividualId)> =
            writes.iter().map(|entry| (entry.doc, entry.by)).collect();
        let mut held = Vec::with_capacity(asks.len());
        for (doc, _) in &asks {
            held.push(self.open(*doc).await?);
        }
        if let Some(doc) = self.unwritable(&asks).await {
            return Ok(Err(PlanError::Denied { doc }));
        }
        let answer = self.plans.submit(writes, op, rows).await;
        drop(held);
        Ok(answer)
    }

    /// The first of the `asks` (a document and its writer) this node may not write now, if any: the write gate of
    /// [`submit`](Self::submit), run once every document of the plan is demanded and before any
    /// of them prepares, encrypts or stores anything, so a refusal leaves no trace. Old
    /// `big_repo` refused the same way on the local commit path (`has_doc_write_access`,
    /// `runtime2/native.rs:740`, gating `doc_worker.rs:1077`: "local access is not writable").
    /// keyhive itself lets a reader encrypt, so nothing below this gate would refuse.
    async fn unwritable(&self, asks: &[(DocId, IndividualId)]) -> Option<DocId> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Writable {
            asks: asks.to_vec(),
            reply,
        });
        let writable = answer.await.expect("the loop answers every write standing");
        asks.iter()
            .zip(writable)
            .find_map(|((doc, _), writable)| (!writable).then_some(*doc))
    }

    /// Whether the subject can be used now. A document: missing (no content this node can read),
    /// pending (being brought up to date), parked (content with no key yet) or ready. A group:
    /// missing until its individual stands in it, then as a part. A part: missing while no
    /// session serves it, pending while any session that does has not reached the peer's head,
    /// ready when all have. A snapshot: it is read from storage, the network and the Hub as the
    /// loop reaches the request.
    pub async fn availability(&self, subject: Subject) -> Availability {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Availability { subject, reply });
        answer.await.expect("the loop answers every availability")
    }

    /// [`availability`](Self::availability) of the hive's document `doc`, which no individual
    /// owns: a document's readiness is the one machine's, whoever asks.
    pub async fn document_availability(&self, doc: DocId) -> Availability {
        let (reply, answer) = oneshot::channel();
        self.send(Input::DocAvailability { doc, reply });
        answer.await.expect("the loop answers every availability")
    }

    /// Wait until the document is [`Availability::Ready`]. It does not hold the document
    /// running, and it does not end for a document that stays missing, pending or parked: a
    /// caller that gives up waits with its own timeout. `Err` once the Hub drains.
    pub async fn ready(&self, doc: DocId) -> Result<(), Draining> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Ready { doc, reply });
        answer.await.expect("the loop answers every ready")
    }

    /// Wait until the Document has applied what the tree holds **now**, or knows it cannot, and
    /// say which ([`Settled`]). The loop first reads where the document stands, as an epoch move
    /// does (frontier before tree, then readability), and gives the Hub that move, so the wait is
    /// registered behind the tree revision a pull has just stored: a status that predates it
    /// cannot answer it (the Hub holds the notice back until the Document consumes it). It is the
    /// wait of `sync_doc_with_peer`, and it ends only for a document that settles: a Document
    /// retries hydration on a backoff, so a caller that gives up drops the future or waits with
    /// its own timeout. Dropping it changes nothing in the Hub. `Err` once the Hub drains.
    pub async fn settled(&self, doc: DocId) -> Result<Settled, Draining> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Settled { doc, reply });
        answer.await.expect("the loop answers every settled")
    }

    /// The keyhive epoch or readers of these documents moved (the keyhive driver's
    /// [`Notice::EpochMoved`](crate::keyhive_driver::Notice), which the composition forwards here).
    /// The loop reads where each stands (readability, tree and frontier revisions) and gives the
    /// Hub an [`EpochMove`] each.
    pub fn epoch_moved(&self, docs: Vec<DocId>) {
        self.send(Input::Epoch(docs));
    }

    /// The node's heads scope changed ([`crate::scope`]); the scope is already the new one where
    /// the catalog and the executor read it. The loop reads where **every** document stands again
    /// and gives the Hub an [`EpochMove`] each, so one that entered the scope and is stale is
    /// caught up and one that left it is let go of, and it retracts the heads the stores hold of
    /// each ([`Backend::align_heads`]). The scope changes rarely, so the cost is the enumeration.
    pub fn scope_moved(&self) {
        self.send(Input::Scope);
    }

    /// The hive registered an individual that stands over `docs`: a document is readable while some
    /// registered individual reads it, and registering one that Keyline already lists as a member
    /// makes documents readable with no epoch move. The loop reads where each stands again and
    /// gives the Hub an [`EpochMove`] each. Unlike a scope move, nothing is retracted from the
    /// stores, and only `docs` can have changed: a key that stands over nothing asks nothing.
    pub fn readers_moved(&self, docs: Vec<DocId>) {
        if !docs.is_empty() {
            self.send(Input::Readers(docs));
        }
    }

    pub fn peering(&self, input: Peering<P, L>) {
        self.send(Input::Peering(input));
    }

    /// A peer told us its keyhive state changed (the receiving half of the Keyhive boundary's
    /// notification): start a round with it, or fold the want into the one in flight. Nobody waits.
    /// A peer that is not connected is ignored, since the notification is stale.
    pub fn keyhive_changed(&self, peer: P, principal: L) {
        self.send(Input::KeyhiveChanged(peer, principal));
    }

    /// The embedder took the contact card of `peer`: every principal's round that waits for it
    /// starts ([`Hub::card_received`]).
    pub fn card_received(&self, peer: P) {
        self.send(Input::CardReceived(peer));
    }

    /// Wait until the peer's keyhive state has been reconciled by a round that began after this
    /// call ([`RoundEnd::Reconciled`]), or say why it was not: the peer is not connected, its
    /// connection was lost, the round failed ([`RoundFailure`]), or the Hub is draining. There is
    /// no deadline (a round may run over a slow network): a caller that gives up drops the
    /// future, which cancels its waiter (Hub law 9b), so a caller that gave up never keeps
    /// another round going.
    pub async fn reconcile(&self, peer: P, principal: L) -> RoundEnd {
        let waiter = self.waiters.fetch_add(1, Ordering::Relaxed) + 1;
        let (reply, answer) = oneshot::channel();
        self.send(Input::Reconcile {
            peer,
            principal,
            waiter,
            reply,
        });
        let mut waiting = Waiting {
            inputs: &self.inputs,
            waiter,
            answered: false,
        };
        let end = answer.await.expect("the loop answers every reconcile");
        waiting.answered = true;
        end
    }

    /// End new work and wait until nothing is in flight: every Document stopped (so every
    /// [`Held`] was dropped), rounds cancelled, sessions closed.
    pub async fn drain(&self) {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Drain(reply));
        answer.await.expect("the loop answers every drain");
    }
}

/// Where a demand's answer goes: the machine's handle once it serves.
type Demanded<O> = oneshot::Sender<Result<DocumentHandle<O>, Draining>>;

/// The change feed's place in its sequence.
#[derive(Debug, Clone)]
enum Phase {
    /// Replaying the rows after the saved cursor, up to the hive's revision at startup.
    Replay {
        until: Rev,
    },
    /// The startup stale query: rows of `(after, until]`, where `until` is the saved cursor.
    Scan {
        after: Cursor<SedimentreeId>,
        until: Rev,
    },
    Live,
}

impl Phase {
    /// The startup query over `(0, cursor]`; nothing to scan when the cursor is 0.
    fn scan(cursor: Rev) -> Self {
        if cursor == 0 {
            Self::Live
        } else {
            Self::Scan {
                after: Cursor::whole(0),
                until: cursor,
            }
        }
    }
}

/// The stream, and the page its steps fill (reused, so a step allocates no page).
struct Feed<T: RevSource<Key = SedimentreeId, Value = ()>> {
    stream: RevStream<T>,
    page: Page<SedimentreeId, ()>,
}

/// One call of the pool.
enum Call<T: RevSource<Key = SedimentreeId, Value = ()>, P, L> {
    Dial {
        call: CallId,
        peer: P,
        principal: L,
    },
    Round {
        call: CallId,
        peer: P,
        principal: L,
    },
    /// Read the next page of the feed, and with it `scan`'s window if the phase is a scan.
    Feed {
        feed: Feed<T>,
        scan: Option<(Cursor<SedimentreeId>, Rev)>,
    },
}

enum Done<T: RevSource<Key = SedimentreeId, Value = ()>> {
    Dialed {
        call: CallId,
        ok: bool,
    },
    Round {
        call: CallId,
        outcome: RoundResult,
    },
    Fed {
        feed: Feed<T>,
        /// The rows of the feed's page, whose `through` is the progress: every row up to it is in
        /// `rows` or an earlier page. It may be inside a revision, which the next page finishes.
        rows: Vec<FeedRow>,
        scanned: bool,
    },
}

/// What the observer is told of an outcome: the call, and what it came back with. The stream a
/// feed page belongs to is the loop's own and is left out.
impl<T: RevSource<Key = SedimentreeId, Value = ()>> std::fmt::Debug for Done<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Done::Dialed { call, ok } => formatter
                .debug_struct("Dialed")
                .field("call", call)
                .field("ok", ok)
                .finish(),
            Done::Round { call, outcome } => formatter
                .debug_struct("Round")
                .field("call", call)
                .field("outcome", outcome)
                .finish(),
            Done::Fed {
                feed,
                rows,
                scanned,
            } => formatter
                .debug_struct("Fed")
                .field("rows", rows)
                .field("through", &feed.page.through)
                .field("scanned", scanned)
                .finish(),
        }
    }
}

/// What the observer is told of an input: its variant and what it names. The reply channels are
/// the caller's and are left out.
impl<O, P: std::fmt::Debug, L: std::fmt::Debug> std::fmt::Debug for Input<O, P, L> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Input::Demand { doc, .. } => write!(formatter, "Demand({doc})"),
            Input::Undemand(doc) => write!(formatter, "Undemand({doc})"),
            Input::Lease { subject, .. } => write!(formatter, "Lease({subject:?})"),
            Input::Release(subject) => write!(formatter, "Release({subject:?})"),
            Input::Epoch(docs) => write!(formatter, "Epoch({docs:?})"),
            Input::Scope => formatter.write_str("Scope"),
            Input::Readers(docs) => write!(formatter, "Readers({docs:?})"),
            Input::Availability { subject, .. } => write!(formatter, "Availability({subject:?})"),
            Input::DocAvailability { doc, .. } => write!(formatter, "DocAvailability({doc})"),
            Input::Writable { asks, .. } => write!(formatter, "Writable({asks:?})"),
            Input::Ready { doc, .. } => write!(formatter, "Ready({doc})"),
            Input::Settled { doc, .. } => write!(formatter, "Settled({doc})"),
            Input::Peering(peering) => write!(formatter, "{peering:?}"),
            Input::Reconcile {
                peer,
                principal,
                waiter,
                ..
            } => write!(formatter, "Reconcile({peer:?}, {principal:?}, {waiter:?})"),
            Input::CancelReconcile(waiter) => write!(formatter, "CancelReconcile({waiter:?})"),
            Input::KeyhiveChanged(peer, principal) => {
                write!(formatter, "KeyhiveChanged({peer:?}, {principal:?})")
            }
            Input::CardReceived(peer) => write!(formatter, "CardReceived({peer:?})"),
            Input::Drain(_) => formatter.write_str("Drain"),
        }
    }
}

/// The one function every call is run by, so the pool holds one future type.
async fn run_call<B: Backend, K: Catalog, N: Network<P, L>, R: Rounds<P, L>, P, L>(
    backend: Arc<B>,
    catalog: Arc<K>,
    network: Arc<N>,
    rounds: Arc<R>,
    call: Call<B::Trees, P, L>,
) -> Done<B::Trees> {
    match call {
        Call::Dial {
            call,
            peer,
            principal,
        } => Done::Dialed {
            call,
            ok: network.dial(peer, principal).await,
        },
        Call::Round {
            call,
            peer,
            principal,
        } => Done::Round {
            call,
            outcome: match rounds.round(peer, principal).await {
                Ok(admitted) => RoundResult::Done(admitted),
                Err(why) => RoundResult::Failed(why),
            },
        },
        Call::Feed { mut feed, scan } => {
            let scanned = scan.is_some();
            match scan {
                None => feed
                    .stream
                    .next_into(&mut feed.page, PAGE)
                    .await
                    .expect("the change feed reads"),
                Some((after, until)) => backend
                    .trees()
                    .read(&(), &after, until, PAGE, &mut feed.page)
                    .await
                    .expect("the change feed reads"),
            }
            let rows = rows_of(&*backend, &*catalog, &feed.page, scanned).await;
            Done::Fed {
                feed,
                rows,
                scanned,
            }
        }
    }
}

/// The Hub's rows for a page: each entry's document, with its frontier revision and readability
/// read alongside (one batch each). A deleted tree is a row that is not readable and costs no
/// read. For the startup scan (`stale_only`) only the readable rows whose frontier is behind
/// their tree are kept, which are the only ones the Hub owes anything, and readability is asked
/// only of those.
async fn rows_of<B: Backend, K: Catalog>(
    backend: &B,
    catalog: &K,
    page: &Page<SedimentreeId, ()>,
    stale_only: bool,
) -> Vec<FeedRow> {
    let mut rows: Vec<(FeedRow, bool)> = page
        .entries
        .iter()
        .filter_map(|entry| {
            // a change of a tree is a change of its document, if the hive has registered it
            catalog.doc_of(entry.key).map(|doc| {
                let row = FeedRow {
                    doc,
                    rev: entry.rev,
                    frontier_rev: 0,
                    readable: false,
                    heads: false,
                    epoch_behind: false,
                };
                (row, entry.value.is_some())
            })
        })
        .collect();
    let live: Vec<DocId> = rows
        .iter()
        .filter(|(_, live)| *live)
        .map(|(row, _)| row.doc)
        .collect();
    if live.is_empty() {
        return rows.into_iter().map(|(row, _)| row).collect();
    }
    let published = backend.frontiers(&live).await;
    assert_eq!(published.len(), live.len(), "one answer per document asked");
    // the epochs after the frontiers: the epoch only grows, so a frontier read first is never
    // ahead of it
    let epochs = if stale_only {
        let epochs = backend.epochs(&live).await;
        assert_eq!(epochs.len(), live.len(), "one answer per document asked");
        epochs
    } else {
        Vec::new()
    };
    let mut published = published.into_iter().enumerate();
    for (row, live) in &mut rows {
        if *live {
            let (at, published) = published.next().expect("counted above");
            row.frontier_rev = published.rev;
            row.epoch_behind = epochs.get(at).is_some_and(|epoch| published.epoch < *epoch);
        }
    }
    // the rows readability is asked of
    let asked: Vec<&mut FeedRow> = rows
        .iter_mut()
        .filter(|(row, live)| {
            *live && (!stale_only || row.frontier_rev < row.rev || row.epoch_behind)
        })
        .map(|(row, _)| row)
        .collect();
    let docs: Vec<DocId> = asked.iter().map(|row| row.doc).collect();
    if !docs.is_empty() {
        let readable = catalog.readable(&docs).await;
        assert_eq!(readable.len(), docs.len(), "one answer per document asked");
        let heads = catalog.heads(&docs).await;
        assert_eq!(heads.len(), docs.len(), "one answer per document asked");
        for ((row, readable), heads) in asked.into_iter().zip(readable).zip(heads) {
            row.readable = readable;
            row.heads = heads;
        }
    }
    rows.into_iter()
        .map(|(row, _)| row)
        .filter(|row| {
            !stale_only
                || (row.readable && row.heads && (row.frontier_rev < row.rev || row.epoch_behind))
        })
        .collect()
}

struct Driver<B: Backend, C, K, N, R, S, M, F, O, P, L> {
    hub: Hub<P, L>,
    document: crate::document::driver::Config,
    observer: crate::Observer,
    clock: Clock,
    /// The cursor the Hub started from: the startup scan's upper bound.
    cursor: Rev,
    phase: Phase,
    /// The feed, while no step of it is in flight.
    feed: Option<Feed<B::Trees>>,
    backend: Arc<B>,
    cipher: Arc<C>,
    catalog: Arc<K>,
    network: Arc<N>,
    rounds: Arc<R>,
    spawn: S,
    launch: M,
    /// The loop type, which only `launch` names.
    form: std::marker::PhantomData<fn() -> F>,
    plans: CoordinatorHandle<O>,
    registry: Arc<Registry<O>>,
    /// Where the Documents report; the loop holds the inbox, so a send never fails.
    reports: Reports,
    aborts: Aborts<CallId>,
    /// Demands waiting for a serving machine.
    serving: Vec<(DocId, Demanded<O>)>,
    reconciling: BTreeMap<Waiter, oneshot::Sender<RoundEnd>>,
    drains: Vec<oneshot::Sender<()>>,
    /// A drain was asked: the feed takes no further step.
    draining: bool,
    /// Callers waiting for a document to be ready ([`HubHandle::ready`]) or settled
    /// ([`HubHandle::settled`]).
    ready: Vec<Wait>,
    /// The documents something happened to since the waiters were last looked at: only those
    /// are asked again, so a waiter on a document that is missing costs no read per event.
    touched: BTreeSet<DocId>,
    /// The counter of [`HubHandle::moves`], and whether something a waiter on `moves()` reads
    /// changed since it last advanced. Kept separate from `touched` (which also re-checks local
    /// `ready`/`settled` waiters on `Demand`/`Ready`/`Settled` and internal Document lifecycle
    /// reports) so a `moves()` follower that opens/closes a handle on a leased document does not
    /// wake itself in a loop.
    moved: tokio::sync::watch::Sender<u64>,
    dirty: bool,
    /// The groups whose part the network was asked to confirm since their individual stood in
    /// them ([`Driver::subject_availability`]).
    verified: BTreeSet<Subject>,
}

impl<B, C, K, N, R, S, M, F, O, P, L> Driver<B, C, K, N, R, S, M, F, O, P, L>
where
    B: Backend + 'static,
    C: Cipher + 'static,
    K: Catalog,
    N: Network<P, L>,
    R: Rounds<P, L>,
    S: Spawn,
    M: Fn(
        crate::document::driver::Config,
        Clock,
        DocId,
        Start,
        Arc<B>,
        Arc<C>,
        CoordinatorHandle<O>,
        Reports,
    ) -> (DocumentHandle<O>, F),
    F: Future<Output = ()> + Send + 'static,
    O: 'static,
    P: Ord + Clone + std::fmt::Debug,
    L: Ord + Clone + std::fmt::Debug,
{
    async fn run(
        mut self,
        inputs: async_channel::Receiver<Input<O, P, L>>,
        report_inbox: async_channel::Receiver<(DocId, u64, super::Report)>,
    ) {
        let mut calls = Pool::default();
        // Outcomes of calls that ended while the loop awaited a read inline, to be fed after its
        // next flush (see `Pool::drive`).
        let mut ended = Vec::new();
        loop {
            // serving a demand can undemand (the caller left), which owes commands again
            loop {
                let (issued, done) = calls.drive(self.flush()).await;
                calls.extend(issued);
                ended.extend(done);
                let fed = !ended.is_empty();
                for done in ended.drain(..) {
                    self.feed_done((self.clock)(), done);
                }
                if !self.serve() && !fed {
                    break;
                }
            }
            if self.dirty {
                self.dirty = false;
                self.moved.send_modify(|moves| *moves += 1);
            }
            let ((), done) = calls.drive(self.settle_ready()).await;
            if !done.is_empty() {
                // the machine owes its flush before it hears of them
                ended = done;
                continue;
            }
            let now = (self.clock)();
            match calls
                .wait(&inputs, report_inbox.recv(), now, self.hub.next_due())
                .await
            {
                Event::Done(done) => self.feed_done(now, done),
                Event::Input(Some(input)) => {
                    self.observer.record("hub.input", &input);
                    let ((), done) = calls.drive(self.input(input)).await;
                    ended = done;
                }
                Event::Input(None) => break,
                Event::Extra(report) => {
                    let (doc, generation, report) = report.expect("the loop holds a sender");
                    self.observer
                        .record("hub.report", &(doc, generation, &report));
                    match &report {
                        super::Report::Stopped => self.registry.remove(doc, generation),
                        super::Report::Status(next) => {
                            // Opening the last handle and dropping it toggles evictability.
                            // The Hub needs both reports for stopping, but publishing them
                            // as moves makes a follower reading an unleased document wake
                            // itself forever. Compare before applying this generation's report.
                            if let Some(run) = self.hub.running_mut(doc, generation) {
                                self.dirty |= run.status.as_ref().is_none_or(|prev| {
                                    prev.consumed != next.consumed
                                        || prev.catching_up != next.catching_up
                                        || prev.blocked != next.blocked
                                });
                            }
                        }
                        super::Report::StopRefused
                        | super::Report::NeedsActor { .. }
                        | super::Report::Evictable => {}
                    }
                    self.touched.insert(doc);
                    self.hub.reported(doc, generation, report);
                }
                Event::Timer => {}
            }
        }
        assert!(
            self.hub.drained(),
            "drain the Hub before dropping its handles: Documents still running would report to it"
        );
    }

    async fn input(&mut self, input: Input<O, P, L>) {
        match input {
            Input::Availability { subject, reply } => {
                let availability = self.subject_availability(subject).await;
                // a caller that gave up needs no answer
                if reply.send(availability).is_err() {
                    tracing::debug!(?subject, "the caller stopped waiting for an availability");
                }
            }
            Input::DocAvailability { doc, reply } => {
                let held = self.held(doc).await;
                let availability = self.hub.availability(doc, held);
                // a caller that gave up needs no answer
                if reply.send(availability).is_err() {
                    tracing::debug!(doc, "the caller stopped waiting for an availability");
                }
            }
            Input::Writable { asks, reply } => {
                let writable = self.catalog.writable(&asks).await;
                // a caller that gave up needs no answer
                if reply.send(writable).is_err() {
                    tracing::debug!("the caller stopped waiting for a write standing");
                }
            }
            Input::Ready { doc, reply } => {
                self.touched.insert(doc);
                self.ready.push(Wait {
                    doc,
                    reply: WaitReply::Ready(reply),
                });
            }
            Input::Settled { doc, reply } => {
                // behind the move: the Hub is told where the tree stands before it is asked
                self.touched.insert(doc);
                for moved in self.epoch_moves(vec![doc]).await {
                    self.hub.epoch_moved(moved);
                }
                self.ready.push(Wait {
                    doc,
                    reply: WaitReply::Settled(reply),
                });
            }
            Input::Demand { doc, reply } => match self.hub.demand(doc) {
                Ok(()) => {
                    self.touched.insert(doc);
                    self.serving.push((doc, reply));
                }
                // a caller that gave up before the answer needs none
                Err(draining) => {
                    reply.send(Err(draining)).ok();
                }
            },
            Input::Undemand(doc) => self.hub.undemand(doc),
            Input::Lease { subject, reply } => {
                if let Subject::Doc { doc, .. } = subject {
                    self.touched.insert(doc);
                }
                self.dirty = true;
                let leased = self.hub.interest_acquired(subject);
                if reply.send(leased).is_err() && leased.is_ok() {
                    // the caller gave up before it held the lease
                    self.hub.interest_released(subject);
                }
            }
            Input::Release(subject) => {
                self.dirty = true;
                self.verified.remove(&subject);
                self.hub.interest_released(subject);
            }
            Input::Epoch(docs) => {
                self.dirty = true;
                self.touched.extend(docs.iter().copied());
                for moved in self.epoch_moves(docs).await {
                    self.hub.epoch_moved(moved);
                }
            }
            Input::Scope => {
                self.dirty = true;
                let docs = self.every_doc().await;
                self.touched.extend(docs.iter().copied());
                // what was published goes first, so a Document told it is out of the scope finds
                // nothing of its heads left to republish into
                self.backend.align_heads(&docs).await;
                for moved in self.moves_of(docs).await {
                    self.hub.epoch_moved(moved);
                }
            }
            Input::Readers(docs) => {
                self.dirty = true;
                self.touched.extend(docs.iter().copied());
                for moved in self.moves_of(docs).await {
                    self.hub.epoch_moved(moved);
                }
            }
            Input::Peering(peering) => {
                // A node says who may serve each of its subjects again on every hint that it might
                // have changed. Mostly it hasn't, and a wake for that has every follower of `moves()`
                // look again, which cost a host of many drawers more than its work did.
                let mut changed = true;
                match peering {
                    Peering::Connected {
                        peer,
                        default_principal,
                        connection,
                    } => self.hub.peer_connected(peer, default_principal, connection),
                    Peering::Promoted {
                        peer,
                        principal,
                        connection,
                    } => self.hub.peer_promoted(&peer, &principal, connection),
                    Peering::Disconnected {
                        peer,
                        principal,
                        connection,
                    } => {
                        self.hub.peer_disconnected(&peer, &principal, connection);
                    }
                    Peering::Standing { subject, eligible } => {
                        changed = self.hub.standing(subject, eligible);
                    }
                    Peering::Refused { subject, session } => self.hub.refused(subject, session),
                    Peering::SessionLost { peer, principal } => {
                        self.hub.session_lost((self.clock)(), peer, principal);
                    }
                    Peering::AdmissionAdvanced(head) => self.hub.admission_advanced(head),
                    Peering::NetworkMoved => {}
                }
                self.dirty |= changed;
            }
            Input::Reconcile {
                peer,
                principal,
                waiter,
                reply,
            } => {
                self.reconciling.insert(waiter, reply);
                self.hub.keyhive_wanted(&peer, &principal, Some(waiter));
            }
            Input::CancelReconcile(waiter) => {
                // (absent if the answer was already on its way when the caller gave up)
                self.reconciling.remove(&waiter);
                self.hub.keyhive_cancelled(waiter);
            }
            Input::KeyhiveChanged(peer, principal) => {
                self.hub.keyhive_wanted(&peer, &principal, None);
            }
            Input::CardReceived(peer) => self.hub.card_received(&peer),
            Input::Drain(reply) => {
                self.draining = true;
                self.hub.drain();
                if self.hub.drained() {
                    // a caller that stopped waiting needs no answer
                    reply.send(()).ok();
                } else {
                    self.drains.push(reply);
                }
            }
        }
    }

    /// Whether the tree holds content of `doc` that this node can read: what the Hub cannot know
    /// of its own, and what separates a document that is missing from one that is ready.
    async fn held(&self, doc: DocId) -> bool {
        self.backend.tree_rev(doc).await > 0 && self.catalog.readable(&[doc]).await[0]
    }

    /// Where `subject` stands now (see [`HubHandle::availability`]).
    ///
    /// A document is the Hub's view of it with what storage holds. A part has no machine: it is
    /// `Missing` while no session routes it, `Pending` while a routed session has not reached
    /// the peer's head, and `Ready` when every routed session has. A group is a part that
    /// is wanted only once its individual stands in it, so it is `Missing` before that.
    ///
    /// **A sync fact older than the standing does not count.** What a group governs reaches the
    /// individual in its own part, which a driver usually reached the head of long before the
    /// individual stood in the group: the peer's head moved with the grant, the driver has not
    /// heard of it yet, and `Synced` is still true of the old head. So the first read that finds
    /// the individual standing, with a session routed, asks the network to confirm the part
    /// against the peer's head again ([`Network::verify`]), and the facts of that session are not
    /// synced until it has. A group is `Ready` only for a fact made after its standing.
    async fn subject_availability(&mut self, subject: Subject) -> Availability {
        let (by, owned) = match subject {
            Subject::Doc { doc, .. } => {
                let held = self.held(doc).await;
                return self.hub.availability(doc, held);
            }
            // the document may have arrived since: the hive's one document of it, if it made one,
            // answers whoever is asking
            Subject::Absent { doc, .. } => {
                return match self.catalog.doc_of(SedimentreeId::new(doc)) {
                    Some(doc) => {
                        let held = self.held(doc).await;
                        self.hub.availability(doc, held)
                    }
                    None => Availability::Missing,
                };
            }
            Subject::Group { by, group } => (by, Some(group)),
            Subject::Part { by, .. } => (by, None),
        };
        if let Some(group) = owned
            && !self.catalog.standing_over(&[(by, group)]).await[0]
        {
            self.verified.remove(&subject);
            return Availability::Missing;
        }
        let routed = self.hub.routed(&subject);
        if routed.is_empty() {
            return Availability::Missing;
        }
        if owned.is_some() && self.verified.insert(subject) {
            for (peer, principal) in &routed {
                self.network.verify(&subject, peer, principal);
            }
        }
        if routed
            .iter()
            .all(|(peer, principal)| self.network.synced(&subject, peer, principal))
        {
            Availability::Ready
        } else {
            Availability::Pending
        }
    }

    /// Answer the callers of [`HubHandle::ready`] whose document is ready now, or all of them once
    /// the Hub drains. Only documents something happened to are asked again, and the Hub's own
    /// view comes first, so storage is read only for a document the Hub owes nothing to.
    ///
    /// The callers of [`HubHandle::settled`] are answered by the same pass, on the first settled
    /// availability instead of only on `Ready`: nothing is owed to the document and this node
    /// reads it ([`Settled::Applied`]), or the Document is parked on keys it lacks
    /// ([`Settled::Pending`]), or this node cannot read it ([`Settled::Stored`]). A wait that is
    /// pending keeps waiting; a caller that dropped its future is skipped, and a drain answers
    /// every wait, so each is answered once.
    async fn settle_ready(&mut self) {
        let touched = std::mem::take(&mut self.touched);
        for wait in std::mem::take(&mut self.ready) {
            if wait.reply.is_canceled() {
                continue;
            }
            if self.draining {
                if wait.reply.draining().is_err() {
                    tracing::debug!("the caller stopped waiting for a draining hub");
                }
                continue;
            }
            let settled = if touched.contains(&wait.doc) {
                match self.hub.availability(wait.doc, true) {
                    Availability::Pending => None,
                    Availability::Parked => Some(Settled::Pending(self.hub.blocked(wait.doc))),
                    Availability::Ready if self.held(wait.doc).await => Some(Settled::Applied),
                    Availability::Ready => Some(Settled::Stored),
                    Availability::Missing => unreachable!("asked as held"),
                }
            } else {
                None
            };
            match settled {
                Some(settled) if wait.reply.wants(&settled) => {
                    if wait.reply.answer(settled).is_err() {
                        tracing::debug!("the caller stopped waiting for a document");
                    }
                }
                _ => self.ready.push(wait),
            }
        }
    }

    /// Where each of `docs` stands now, as the Hub's [`EpochMove`]s. Read inline, in the order the
    /// moves arrived, so a later move never lands before an earlier one.
    async fn epoch_moves(&self, docs: Vec<DocId>) -> Vec<EpochMove> {
        // A move may be a grant that makes the author of a stored fragment a writer: promote and
        // prune before the revisions are read, so the move carries the tree's revision after it.
        self.backend.rejudge_covering(&docs).await;
        self.moves_of(docs).await
    }

    /// Every document whose tree exists, read page by page from the change feed
    /// (the startup scan's read), for a change of the heads scope.
    async fn every_doc(&self) -> Vec<DocId> {
        let trees = self.backend.trees();
        let until = trees.latest_rev().await.expect("the change feed reads");
        let (mut after, mut page, mut docs) = (Cursor::whole(0), Page::default(), Vec::new());
        while !after.is_past(until) {
            trees
                .read(&(), &after, until, PAGE, &mut page)
                .await
                .expect("the change feed reads");
            docs.extend(
                page.entries
                    .iter()
                    .filter(|entry| entry.value.is_some())
                    .filter_map(|entry| self.catalog.doc_of(entry.key)),
            );
            after = page.through.clone();
        }
        docs
    }

    /// Where each of `docs` stands now: [`epoch_moves`](Self::epoch_moves) without the rejudging,
    /// which only a keyhive move calls for.
    async fn moves_of(&self, docs: Vec<DocId>) -> Vec<EpochMove> {
        // nothing to read: each of the batched reads below opens a read snapshot, which a hive
        // that holds no document (a registration into an empty hive) has no use for
        if docs.is_empty() {
            return Vec::new();
        }
        // the frontier before the tree, so it can only be older than the tree
        let published = self.backend.frontiers(&docs).await;
        assert_eq!(published.len(), docs.len(), "one answer per document asked");
        let mut tree_revs = Vec::with_capacity(docs.len());
        for doc in &docs {
            tree_revs.push(self.backend.tree_rev(*doc).await);
        }
        // after the frontier: the epoch only grows, so the frontier is never ahead of it
        let epochs = self.backend.epochs(&docs).await;
        assert_eq!(epochs.len(), docs.len(), "one answer per document asked");
        let readable = self.catalog.readable(&docs).await;
        assert_eq!(readable.len(), docs.len(), "one answer per document asked");
        let heads = self.catalog.heads(&docs).await;
        assert_eq!(heads.len(), docs.len(), "one answer per document asked");
        docs.into_iter()
            .zip(readable.into_iter().zip(heads))
            .zip(tree_revs.into_iter().zip(published.into_iter().zip(epochs)))
            .map(
                |((doc, (readable, heads)), (tree_rev, (published, epoch)))| EpochMove {
                    doc,
                    readable,
                    heads,
                    tree_rev,
                    frontier_rev: published.rev,
                    epoch,
                    frontier_epoch: published.epoch,
                },
            )
            .collect()
    }

    /// Hand each demand a handle once its document has a machine that serves, and release the
    /// demand of a caller that left. Whether anything was released.
    fn serve(&mut self) -> bool {
        let mut released = false;
        for (doc, reply) in std::mem::take(&mut self.serving) {
            if reply.is_canceled() {
                self.hub.undemand(doc);
                released = true;
                continue;
            }
            let handle = self
                .hub
                .doc(doc)
                .serving
                .and_then(|generation| self.registry.handle(doc, generation));
            match handle {
                Some(handle) => {
                    if reply.send(Ok(handle)).is_err() {
                        self.hub.undemand(doc);
                        released = true;
                    }
                }
                None => self.serving.push((doc, reply)),
            }
        }
        released
    }

    /// An outcome goes to the machine once.
    fn feed_done(&mut self, now: big_automata::kit::Instant, done: Done<B::Trees>) {
        self.observer.record("hub.done", &done);
        match done {
            Done::Dialed { call, ok } => self.hub.dialed(now, call, ok),
            Done::Round { call, outcome } => {
                self.aborts.finish(&call);
                self.hub.round_done(now, call, outcome);
            }
            Done::Fed {
                feed,
                rows,
                scanned,
            } => {
                let through = feed.page.through.clone();
                if !rows.is_empty() {
                    self.dirty = true;
                }
                self.touched.extend(rows.iter().map(|row| row.doc));
                let mut rows = rows.into_iter().peekable();
                while let Some(row) = rows.next() {
                    self.hub.feed(row);
                    // a row of a revision followed by another's ends it; the page's last row
                    // ends its revision only if the page's `through` is past it (a revision
                    // bigger than a page continues on the next one)
                    if !scanned && rows.peek().is_some_and(|next| next.rev != row.rev) {
                        self.hub.feed_complete(row.rev);
                    }
                }
                if !scanned {
                    self.hub.feed_complete(through.settled_rev());
                }
                self.phase = match &self.phase {
                    Phase::Replay { until } if through.is_past(*until) => Phase::scan(self.cursor),
                    Phase::Scan { until, .. } if through.is_past(*until) => Phase::Live,
                    Phase::Scan { until, .. } => Phase::Scan {
                        after: through,
                        until: *until,
                    },
                    phase => phase.clone(),
                };
                self.feed = Some(feed);
            }
        }
    }

    fn issue(
        &mut self,
        call: Call<B::Trees, P, L>,
    ) -> impl Future<Output = Done<B::Trees>> + use<B, C, K, N, R, S, M, F, O, P, L> {
        let round = match &call {
            Call::Round { call, .. } => Some(*call),
            _ => None,
        };
        let run = run_call(
            Arc::clone(&self.backend),
            Arc::clone(&self.catalog),
            Arc::clone(&self.network),
            Arc::clone(&self.rounds),
            call,
        );
        match round {
            Some(call) => Either::Left(self.aborts.track(
                call,
                run,
                Done::Round {
                    call,
                    outcome: RoundResult::Cancelled,
                },
            )),
            None => Either::Right(run),
        }
    }

    /// Execute what the Hub owes. The calls it started are returned for the pool.
    async fn flush(
        &mut self,
    ) -> Vec<impl Future<Output = Done<B::Trees>> + use<B, C, K, N, R, S, M, F, O, P, L>> {
        let mut commands = Vec::new();
        self.hub.flush((self.clock)(), &mut commands);
        let mut issued = Vec::new();
        for command in commands {
            self.observer.record("hub.command", &command);
            match command {
                Command::StartDocument {
                    doc,
                    generation,
                    actors,
                } => {
                    // the frontier before the tree, so it can only be older than the tree
                    let published = self.backend.frontiers(&[doc]).await.remove(0);
                    let known_rev = self.backend.tree_rev(doc).await;
                    let epoch = self.backend.epochs(&[doc]).await.remove(0);
                    let readable = self.catalog.readable(&[doc]).await.remove(0);
                    let heads = self.catalog.heads(&[doc]).await.remove(0);
                    let (handle, document_loop) = (self.launch)(
                        self.document.clone(),
                        Arc::clone(&self.clock),
                        doc,
                        Start {
                            generation,
                            actors: ActorOf::new(move |by| actors.of(by)),
                            readable,
                            heads,
                            known_rev,
                            frontier_rev: published.rev,
                            epoch,
                            frontier_epoch: published.epoch,
                        },
                        Arc::clone(&self.backend),
                        Arc::clone(&self.cipher),
                        self.plans.clone(),
                        self.reports.clone(),
                    );
                    self.registry.insert(doc, generation, handle);
                    // The loop is handed to the embedder's executor as it is (it is `Send` by `F`'s bound, so
                    // `tokio::spawn` takes it); a spawned task is boxed by the executor anyway.
                    self.spawn.spawn(document_loop);
                }
                Command::StopDocument { doc, generation } => {
                    self.registry.send_to(doc, generation, DocumentInput::Stop);
                }
                Command::ToDocument {
                    doc,
                    generation,
                    input,
                } => {
                    let input = match input {
                        ToDoc::Notice(notice) => DocumentInput::Notice(notice),
                        ToDoc::ActorAssigned { call, actor } => {
                            DocumentInput::ActorAssigned { call, actor }
                        }
                    };
                    self.registry.send_to(doc, generation, input);
                }
                Command::SaveCursor { rev } => self.backend.save_cursor(rev).await,
                Command::Dial {
                    call,
                    peer,
                    principal,
                } => issued.push(self.issue(Call::Dial {
                    call,
                    peer,
                    principal,
                })),
                Command::Close { peer, principal } => self.network.close(peer, principal),
                Command::AddRoute {
                    subject,
                    peer,
                    principal,
                } => self.network.add_route(subject, peer, principal),
                Command::RemoveRoute {
                    subject,
                    peer,
                    principal,
                } => self.network.remove_route(subject, peer, principal),
                Command::StartRound {
                    call,
                    peer,
                    principal,
                } => {
                    issued.push(self.issue(Call::Round {
                        call,
                        peer,
                        principal,
                    }));
                }
                Command::CancelRound { call } => self.aborts.cancel(&call),
                Command::RoundResolved { waiter, end } => {
                    // a waiter that gave up is forgotten by the Hub too (law 9b), so a resolved
                    // one is still waiting here; its caller may be gone and need no answer
                    self.reconciling
                        .remove(&waiter)
                        .expect("a resolved waiter is waiting")
                        .send(end)
                        .ok();
                }
                Command::RoundSlow {
                    call,
                    age,
                    admitted,
                    waiting,
                    ..
                } => {
                    tracing::warn!(
                        call,
                        age_secs = age.as_secs(),
                        admitted_waiters = admitted,
                        queued_waiters = waiting,
                        "keyhive round unresolved; still waiting"
                    );
                }
                Command::Drained => {
                    for reply in std::mem::take(&mut self.drains) {
                        // a caller that stopped waiting needs no answer
                        reply.send(()).ok();
                    }
                }
            }
        }
        // the next step of the feed, once the last one's rows are in: never while draining, and
        // the stream is never dropped with a step in flight (a step's page is not lost)
        if !self.draining
            && let Some(feed) = self.feed.take()
        {
            let scan = match &self.phase {
                Phase::Scan { after, until } => Some((after.clone(), *until)),
                Phase::Replay { .. } | Phase::Live => None,
            };
            issued.push(self.issue(Call::Feed { feed, scan }));
        }
        issued
    }
}
