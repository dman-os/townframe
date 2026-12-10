//! The partition driver loop: one owner of the machines, running them against the stores and the
//! execution host through [`big_automata::kit::calls`]'s pool. See the crate docs for the
//! durability-before-visibility pipeline and the kit laws this loop follows.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use big_automata::kit::Clock;
use big_automata::kit::Instant;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use futures::channel::oneshot;
use wflow_core::activation::ActivationAction;
use wflow_core::activation::ActivationConfig;
use wflow_core::activation::ActivationEvent;
use wflow_core::activation::ActivationMachine;
use wflow_core::activation::DrainReason;
use wflow_core::activation::SpawnError;
use wflow_core::compactor::CompactorAction;
use wflow_core::compactor::CompactorConfig;
use wflow_core::compactor::CompactorMachine;
use wflow_core::partition::Command;
use wflow_core::partition::Decision;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::partition::JobPhase;
use wflow_core::partition::Lease;
use wflow_core::partition::Lsn;
use wflow_core::partition::NoopReason;
use wflow_core::partition::PartitionMachine;
use wflow_core::partition::PromiseOutcome;
use wflow_core::partition::RejectReason;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::protocol::EntryRetryInfo;
use wflow_core::protocol::Resume;
use wflow_core::protocol::Start;
use wflow_core::protocol::StepIndex;
use wflow_core::protocol::Yield;
use wflow_core::scheduler::DurableDeadline;
use wflow_core::scheduler::LocalEvent;
use wflow_core::scheduler::SchedulerConfig;
use wflow_core::scheduler::SchedulerMachine;
use wflow_core::store::LogError;
use wflow_core::store::LogStore;
use wflow_core::store::MaterializedStore;
use wflow_core::store::RebuildError;
use wflow_core::store::SnapError;
use wflow_core::store::SnapPointer;
use wflow_core::store::SnapStore;
use wflow_core::store::TrimProgress;
use wflow_core::store::rebuild_from_stores;
use wflow_wdk::Json;
use wflow_wdk::port::Wait;

use crate::host::Host;
use crate::host::HostSession;

/// Milliseconds since the Unix epoch: the machines' durable `now_ms`. Injected so a simulation
/// drives it from [`sim_rs::VirtualClock`] and a browser from `Date.now`.
pub type WallClock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Tuning for one partition driver.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub partition_incarnation: u64,
    pub default_policy: InvocationRetryPolicy,
    pub scheduler: SchedulerConfig,
    pub activation: ActivationConfig,
    pub log_page_size: usize,
    pub compactor: CompactorConfig,
}

/// Why the loop ended.
#[derive(Debug)]
pub enum DriverExit {
    /// Every handle dropped and the loop drained cleanly.
    Stopped,
    /// Another writer holds a higher authority epoch; this driver must not write again.
    Fenced {
        expected_epoch: u64,
        actual_epoch: u64,
    },
    /// A commit's outcome is unknown; ground truth must be re-read before writing again.
    Ambiguous { message: String },
    /// Boot could not rebuild ground truth.
    Boot(RebuildError),
}

/// What a caller asks of the partition. Each carries a reply the loop answers once the transition
/// is durable and materialized (or with the idempotent no-op).
pub enum Input {
    Submit(Submission),
    Signal {
        key: String,
        signal: String,
        message_id: String,
        payload_json: Json,
        reply: oneshot::Sender<SignalAck>,
    },
    ResolvePromise {
        key: String,
        name: String,
        outcome: PromiseOutcome,
        reply: oneshot::Sender<PromiseAck>,
    },
    Pause {
        key: String,
        reason: String,
        reply: oneshot::Sender<PauseAck>,
    },
    Resume {
        key: String,
        repin: Option<WflowTarget>,
        reply: oneshot::Sender<ResumeAck>,
    },
    Cancel {
        key: String,
        reason: String,
        reply: oneshot::Sender<CancelAck>,
    },
}

/// A job to admit: what it runs and how long its receipt is kept.
pub struct Submission {
    pub key: String,
    pub target: WflowTarget,
    pub args_json: Json,
    pub priority: i32,
    pub policy: Option<InvocationRetryPolicy>,
    pub retention_ms: u64,
    pub reply: oneshot::Sender<SubmitAck>,
}

/// The durable answer to a submit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitAck {
    Admitted { incarnation: u64 },
    AlreadyExists,
}

/// The durable answer to a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalAck {
    /// The job was parked on this signal; the value resolved its wait.
    Delivered,
    /// The job was not parked on it; the value is queued for a later `recv`.
    Queued,
    /// This `(signal, message_id)` was already seen.
    Duplicate,
    /// The job is unknown or cancelling.
    Rejected(RejectReason),
}

/// The durable answer to a promise resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromiseAck {
    /// The job was parked on this promise; the outcome resolved its wait.
    Delivered,
    /// The job was not parked on it; the outcome is recorded for a later read.
    Recorded,
    /// The promise was already resolved.
    AlreadyResolved,
    /// The job is unknown or cancelling.
    Rejected(RejectReason),
}

/// The durable answer to a pause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseAck {
    Paused,
    AlreadyPaused,
    Rejected(RejectReason),
}

/// The durable answer to a resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeAck {
    Resumed,
    Rejected(RejectReason),
}

/// The durable answer to a cancel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelAck {
    /// The job had no session left to stop (none, or one parked with no call in flight): it
    /// settled to `Cancelled` before this reply.
    Cancelled,
    /// A session was running; it is being stopped and the job settles to `Cancelled` once it is.
    Cancelling,
    /// The job was already settled.
    AlreadySettled,
    /// The job is unknown.
    Rejected(RejectReason),
}

/// The caller's end of the partition: send commands, await their durable acks.
#[derive(Clone)]
pub struct PartitionHandle {
    tx: async_channel::Sender<Input>,
}

impl PartitionHandle {
    pub async fn submit(
        &self,
        key: impl Into<String>,
        target: WflowTarget,
        args_json: Json,
        priority: i32,
        policy: Option<InvocationRetryPolicy>,
        retention_ms: u64,
    ) -> SubmitAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::Submit(Submission {
                key: key.into(),
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                reply,
            }))
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every submit")
    }

    pub async fn signal(
        &self,
        key: impl Into<String>,
        signal: impl Into<String>,
        message_id: impl Into<String>,
        payload_json: Json,
    ) -> SignalAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::Signal {
                key: key.into(),
                signal: signal.into(),
                message_id: message_id.into(),
                payload_json,
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every signal")
    }

    pub async fn resolve_promise(
        &self,
        key: impl Into<String>,
        name: impl Into<String>,
        outcome: PromiseOutcome,
    ) -> PromiseAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::ResolvePromise {
                key: key.into(),
                name: name.into(),
                outcome,
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every promise")
    }

    pub async fn pause(&self, key: impl Into<String>, reason: impl Into<String>) -> PauseAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::Pause {
                key: key.into(),
                reason: reason.into(),
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every pause")
    }

    pub async fn resume(&self, key: impl Into<String>, repin: Option<WflowTarget>) -> ResumeAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::Resume {
                key: key.into(),
                repin,
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every resume")
    }

    pub async fn cancel(&self, key: impl Into<String>, reason: impl Into<String>) -> CancelAck {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Input::Cancel {
                key: key.into(),
                reason: reason.into(),
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every cancel")
    }
}

/// Open the partition, rebuild ground truth, and return the handle beside the loop future the
/// embedder spawns. The loop owns the machines and the stores; it spawns nothing itself.
pub fn start<L, S, M, H>(
    log: L,
    snap: S,
    materialized: M,
    host: H,
    mono: Clock,
    wall: WallClock,
    config: DriverConfig,
) -> (PartitionHandle, impl Future<Output = DriverExit>)
where
    L: LogStore,
    S: SnapStore,
    M: MaterializedStore,
    H: Host,
{
    let (tx, rx) = async_channel::unbounded();
    let handle = PartitionHandle { tx };
    let run = async move {
        let driver = match Driver::boot(log, snap, materialized, host, mono, wall, config).await {
            Ok(driver) => driver,
            Err(exit) => return exit,
        };
        driver.run(rx).await
    };
    (handle, run)
}

/// A call the loop polls: run one attempt, or one step of snapshotting and trimming. The stores
/// are held in `Arc`s because a call owns what it needs: nothing in the pool borrows the loop.
enum Call<H: Host> {
    Spawn {
        key: String,
        lease: Lease,
        start: Start,
    },
    Yield {
        key: String,
        lease: Lease,
        session: H::Session,
    },
    Upload {
        partition_incarnation: u64,
        cut_lsn: Lsn,
        bytes: Vec<u8>,
    },
    CommitPointer {
        partition_incarnation: u64,
        cut_lsn: Lsn,
        snap_ref: String,
    },
    Collect {
        partition_incarnation: u64,
        keep_from_lsn: Lsn,
    },
    Trim {
        partition_incarnation: u64,
        authority_epoch: u64,
        through_lsn: Lsn,
        page_size: usize,
    },
}

impl<H: Host> Call<H> {
    /// The session this call runs, if it runs one. Compaction calls belong to no job and are
    /// never cancelled.
    fn id(&self) -> Option<(String, Lease)> {
        match self {
            Self::Spawn { key, lease, .. } | Self::Yield { key, lease, .. } => {
                Some((key.clone(), *lease))
            }
            Self::Upload { .. }
            | Self::CommitPointer { .. }
            | Self::Collect { .. }
            | Self::Trim { .. } => None,
        }
    }
}

/// What a call came back with. A cancelled call still reports once (kit law 5).
enum Done<H: Host> {
    Spawned {
        key: String,
        lease: Lease,
        result: Result<H::Session, SpawnError>,
    },
    Yielded {
        key: String,
        lease: Lease,
        session: H::Session,
        yielded: Yield,
    },
    Cancelled {
        key: String,
        lease: Lease,
    },
    Uploaded {
        cut_lsn: Lsn,
        result: Result<String, SnapError>,
    },
    PointerCommitted {
        cut_lsn: Lsn,
        result: Result<SnapPointer, SnapError>,
    },
    Collected {
        result: Result<usize, SnapError>,
    },
    Trimmed {
        result: Result<TrimProgress, LogError>,
    },
}

async fn run_call<L, S, H>(host: Arc<H>, log: Arc<L>, snap: Arc<S>, call: Call<H>) -> Done<H>
where
    L: LogStore,
    S: SnapStore,
    H: Host,
{
    match call {
        Call::Spawn { key, lease, start } => {
            let result = host.spawn(start).await;
            Done::Spawned { key, lease, result }
        }
        Call::Yield {
            key,
            lease,
            mut session,
        } => {
            let yielded = session.next_yield().await;
            Done::Yielded {
                key,
                lease,
                session,
                yielded,
            }
        }
        Call::Upload {
            partition_incarnation,
            cut_lsn,
            bytes,
        } => {
            let result = snap
                .put_snapshot(partition_incarnation, cut_lsn, bytes)
                .await;
            Done::Uploaded { cut_lsn, result }
        }
        Call::CommitPointer {
            partition_incarnation,
            cut_lsn,
            snap_ref,
        } => {
            let result = snap
                .commit_pointer(partition_incarnation, cut_lsn, &snap_ref)
                .await;
            Done::PointerCommitted { cut_lsn, result }
        }
        Call::Collect {
            partition_incarnation,
            keep_from_lsn,
        } => {
            let result = snap
                .gc_older_than(partition_incarnation, keep_from_lsn)
                .await;
            Done::Collected { result }
        }
        Call::Trim {
            partition_incarnation,
            authority_epoch,
            through_lsn,
            page_size,
        } => {
            let result = log
                .trim_through(
                    partition_incarnation,
                    authority_epoch,
                    through_lsn,
                    page_size,
                )
                .await;
            Done::Trimmed { result }
        }
    }
}

struct Driver<L, S, M, H: Host> {
    log: Arc<L>,
    snap: Arc<S>,
    materialized: M,
    host: Arc<H>,
    mono: Clock,
    wall: WallClock,
    origin: Instant,
    config: DriverConfig,
    machine: PartitionMachine,
    scheduler: SchedulerMachine,
    activation: ActivationMachine,
    compactor: CompactorMachine,
    /// Sessions parked between yields, keyed by job. An in-flight yield owns its session instead.
    sessions: BTreeMap<String, (Lease, H::Session)>,
    aborts: Aborts<(String, Lease)>,
    /// Calls owed by the machines, issued by `flush` so the pool holds one concrete future type.
    outbox: Vec<Call<H>>,
    /// The ids of calls currently in the pool, so a drain only aborts a call that is in flight.
    in_flight: std::collections::BTreeSet<(String, Lease)>,
    /// Outcomes of calls that ended while an inline store await was driven (kit law 9), fed after
    /// the next flush.
    ended: Vec<Done<H>>,
    /// Compaction calls in the pool. They have no job, so `in_flight` does not count them.
    compacting: usize,
    /// Set once the last handle is gone: sessions are stopped, a final snapshot is asked for, and
    /// the loop ends when nothing is owed or in flight.
    stopping: bool,
}

impl<L, S, M, H> Driver<L, S, M, H>
where
    L: LogStore,
    S: SnapStore,
    M: MaterializedStore,
    H: Host,
{
    async fn boot(
        log: L,
        snap: S,
        materialized: M,
        host: H,
        mono: Clock,
        wall: WallClock,
        config: DriverConfig,
    ) -> Result<Self, DriverExit> {
        let header = log
            .open(config.partition_incarnation)
            .await
            .map_err(|err| match err {
                LogError::Fenced {
                    expected_epoch,
                    actual_epoch,
                } => DriverExit::Fenced {
                    expected_epoch,
                    actual_epoch,
                },
                other => DriverExit::Boot(RebuildError::Log(other)),
            })?;
        let machine = rebuild_from_stores(
            config.partition_incarnation,
            header.authority_epoch,
            config.default_policy,
            &log,
            &snap,
            &materialized,
            config.log_page_size,
        )
        .await
        .map_err(DriverExit::Boot)?;
        let scheduler = SchedulerMachine::new(config.scheduler);
        let activation = ActivationMachine::new(config.activation);
        let compactor = CompactorMachine::new(
            config.compactor,
            header.frontier_lsn,
            header.archived_lsn,
            header.trimmed_lsn,
        );
        let origin = mono();
        Ok(Self {
            compactor,
            log: Arc::new(log),
            snap: Arc::new(snap),
            materialized,
            host: Arc::new(host),
            mono,
            wall,
            origin,
            config,
            machine,
            scheduler,
            activation,
            sessions: BTreeMap::new(),
            aborts: Aborts::default(),
            outbox: Vec::new(),
            in_flight: std::collections::BTreeSet::new(),
            ended: Vec::new(),
            compacting: 0,
            stopping: false,
        })
    }

    /// Milliseconds of monotonic time since this process opened the partition.
    ///
    /// Read through the injected clock, never `Instant::elapsed`: a clock that is driven from
    /// outside (a paused one in simulation, the page's in a browser) may put `origin` ahead of
    /// the process's own now, which `elapsed` would saturate to zero.
    fn mono_ms(&self) -> u64 {
        (self.mono)()
            .checked_duration_since(self.origin)
            .map_or(0, |since| since.as_millis() as u64)
    }

    fn wall_ms(&self) -> u64 {
        (self.wall)()
    }

    async fn run(mut self, inputs: async_channel::Receiver<Input>) -> DriverExit {
        let mut calls = Pool::default();
        if let Err(exit) = self.recover(&mut calls).await {
            return exit;
        }
        // A channel nobody sends to: what the loop waits on once it is only draining.
        let (_silence, silence) = async_channel::unbounded::<Input>();
        loop {
            calls.extend(self.flush());
            for done in std::mem::take(&mut self.ended) {
                if let Err(exit) = self.feed(done, &mut calls).await {
                    return exit;
                }
            }
            calls.extend(self.flush());
            if !self.stopping
                && let Err(exit) = self.grant_runnable(&mut calls).await
            {
                return exit;
            }
            self.compact();
            calls.extend(self.flush());
            if self.stopping {
                // Nothing runs a session any more. Once no call is owed or in flight and the
                // compactor asks for nothing, the partition is put down cleanly.
                if self.outbox.is_empty() && self.in_flight.is_empty() && self.compacting == 0 {
                    return DriverExit::Stopped;
                }
            }
            let now = (self.mono)();
            let due = self.next_due(now);
            let event = if self.stopping {
                calls.wait(&silence, std::future::pending(), now, due).await
            } else {
                calls.wait(&inputs, std::future::pending(), now, due).await
            };
            match event {
                Event::Input(Some(input)) => {
                    if let Err(exit) = self.input(input, &mut calls).await {
                        return exit;
                    }
                }
                Event::Input(None) => self.begin_stop(),
                Event::Done(done) => {
                    if let Err(exit) = self.feed(done, &mut calls).await {
                        return exit;
                    }
                }
                Event::Extra(()) => unreachable!("no extra arm"),
                Event::Timer => {
                    if let Err(exit) = self.tick(&mut calls).await {
                        return exit;
                    }
                }
            }
        }
    }

    /// The last handle is gone. Every session is stopped, so its job gives its lease back to the
    /// log and the next process starts it afresh, and a final snapshot is asked for. The loop then
    /// runs until that is done.
    fn begin_stop(&mut self) {
        self.stopping = true;
        let running: Vec<(String, Lease)> = self.in_flight.iter().cloned().collect();
        for id in running {
            self.aborts.cancel(&id);
        }
        self.compactor.request_final_snapshot();
    }

    /// Ask the compactor what is due and queue it. It answers with work only when a snapshot or
    /// a trim page is due, so this runs every turn.
    fn compact(&mut self) {
        let actions = self.compactor.poll(self.mono_ms());
        self.enqueue(actions, self.config.partition_incarnation);
    }

    fn enqueue(
        &mut self,
        actions: impl IntoIterator<Item = CompactorAction>,
        partition_incarnation: u64,
    ) {
        for action in actions {
            self.outbox.push(match action {
                CompactorAction::UploadSnapshot { cut_lsn } => Call::Upload {
                    partition_incarnation,
                    cut_lsn,
                    // The loop is the only writer, so the machine is exactly at `cut_lsn` here.
                    bytes: serde_json::to_vec(&self.machine.to_snapshot())
                        .expect("a partition snapshot serializes to JSON"),
                },
                CompactorAction::CommitPointer { cut_lsn, snap_ref } => Call::CommitPointer {
                    partition_incarnation,
                    cut_lsn,
                    snap_ref,
                },
                CompactorAction::GcSnapshotsOlderThan { cut_lsn } => Call::Collect {
                    partition_incarnation,
                    keep_from_lsn: cut_lsn,
                },
                CompactorAction::TrimLog {
                    through_lsn,
                    page_size,
                } => Call::Trim {
                    partition_incarnation,
                    authority_epoch: self.machine.authority_epoch(),
                    through_lsn,
                    page_size,
                },
            });
        }
    }

    /// Take up where the log says the partition stopped. A lease belongs only to the process it
    /// was granted to, and opening the log made this a new one: every lease still held in the log
    /// was left behind by a process that died, and is given back here. The deadlines the log
    /// recorded are re-armed from job and receipt state, because the scheduler that held them
    /// died with that process.
    async fn recover(
        &mut self,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let held: Vec<String> = self
            .machine
            .jobs()
            .iter()
            .filter(|(_, job)| job.current_lease().is_some())
            .map(|(key, _)| key.clone())
            .collect();
        for key in held {
            let now_ms = self.wall_ms();
            if let Decision::Commit(transition) = self.machine.prepare(Command::RecoverStaleLease {
                key: key.clone(),
                now_ms,
            }) {
                if let Transition::Settled {
                    retained_until_ms, ..
                } = &transition
                {
                    self.scheduler.set_durable_deadline(
                        DurableDeadline::Prune { key: key.clone() },
                        *retained_until_ms,
                    );
                }
                self.commit(transition, calls).await?;
            }
        }
        for (key, job) in self.machine.jobs() {
            match &job.phase {
                JobPhase::Runnable => {
                    self.scheduler
                        .enqueue_runnable(key.clone(), job.priority, job.admitted_lsn)
                }
                JobPhase::RetryBackoff { fire_at_ms, .. } => {
                    self.scheduler.set_durable_deadline(
                        DurableDeadline::Retry { key: key.clone() },
                        *fire_at_ms,
                    );
                }
                JobPhase::Waiting { wait, .. } => {
                    // A wait with no deadline of its own stays parked until something resolves it.
                    if let Some(fire_at) = wait.deadline_ms {
                        self.scheduler.set_durable_deadline(
                            DurableDeadline::Timer {
                                key: key.clone(),
                                step: wait.step,
                            },
                            fire_at,
                        );
                    }
                }
                _ => {}
            }
        }
        for (key, receipt) in self.machine.receipts() {
            self.scheduler.set_durable_deadline(
                DurableDeadline::Prune { key: key.clone() },
                receipt.retained_until_ms,
            );
        }
        Ok(())
    }

    /// Issue every owed call. One concrete future type flows into the pool (kit law 3). Once the
    /// loop is stopping it issues only compaction calls: no session runs again.
    fn flush(&mut self) -> Vec<impl Future<Output = Done<H>> + use<L, S, M, H>> {
        let mut owed = std::mem::take(&mut self.outbox);
        if self.stopping {
            owed.retain(|call| call.id().is_none());
            self.sessions.clear();
        }
        owed.into_iter().map(|call| self.issue(call)).collect()
    }

    /// A session call is cancellable by its `(job, lease)` and reports `Cancelled` if that
    /// happens before it finishes. A compaction call belongs to no job and is never cancelled.
    /// Either way the pool gets one future type: the `async` block below.
    fn issue(&mut self, call: Call<H>) -> impl Future<Output = Done<H>> + use<L, S, M, H> {
        let id = call.id();
        let run = run_call(
            Arc::clone(&self.host),
            Arc::clone(&self.log),
            Arc::clone(&self.snap),
            call,
        );
        let (tracked, untracked) = match id {
            Some(id) => {
                self.in_flight.insert(id.clone());
                let cancelled = Done::Cancelled {
                    key: id.0.clone(),
                    lease: id.1,
                };
                (Some(self.aborts.track(id, run, cancelled)), None)
            }
            None => {
                self.compacting += 1;
                (None, Some(run))
            }
        };
        async move {
            match (tracked, untracked) {
                (Some(tracked), _) => tracked.await,
                (None, Some(run)) => run.await,
                (None, None) => unreachable!("a call is either tracked or not"),
            }
        }
    }

    /// Grant leases to runnable jobs under the concurrency cap, then activate each.
    async fn grant_runnable(
        &mut self,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        for key in self.scheduler.drain_grants() {
            let now_ms = self.wall_ms();
            match self.machine.prepare(Command::GrantLease {
                key: key.clone(),
                now_ms,
            }) {
                Decision::Commit(Transition::LeaseGranted { lease, .. }) => {
                    self.commit(
                        Transition::LeaseGranted {
                            key: key.clone(),
                            lease,
                            now_ms,
                        },
                        calls,
                    )
                    .await?;
                    let target = self
                        .machine
                        .job(&key)
                        .expect("a granted job is live")
                        .target
                        .clone();
                    let actions = self.activation.handle(ActivationEvent::Granted {
                        key: key.clone(),
                        lease,
                        target,
                    });
                    self.interpret(actions, calls).await?;
                }
                _ => self.scheduler.release_lease(&key),
            }
        }
        Ok(())
    }

    async fn input(
        &mut self,
        input: Input,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        match input {
            Input::Submit(submission) => self.submit(submission, calls).await,
            Input::Signal {
                key,
                signal,
                message_id,
                payload_json,
                reply,
            } => {
                let now_ms = self.wall_ms();
                let ack = match self.machine.prepare(Command::SendSignal {
                    key: key.clone(),
                    signal,
                    message_id,
                    payload_json,
                    now_ms,
                }) {
                    Decision::Commit(transition) => {
                        let resolved = self.resolve_wait(key, transition, calls).await?;
                        if resolved {
                            SignalAck::Delivered
                        } else {
                            SignalAck::Queued
                        }
                    }
                    Decision::Noop(_) => SignalAck::Duplicate,
                    Decision::Reject(reason) => SignalAck::Rejected(reason),
                };
                let _sent = reply.send(ack);
                Ok(())
            }
            Input::ResolvePromise {
                key,
                name,
                outcome,
                reply,
            } => {
                let now_ms = self.wall_ms();
                let ack = match self.machine.prepare(Command::ResolvePromise {
                    key: key.clone(),
                    name,
                    outcome,
                    now_ms,
                }) {
                    Decision::Commit(transition) => {
                        let resolved = self.resolve_wait(key, transition, calls).await?;
                        if resolved {
                            PromiseAck::Delivered
                        } else {
                            PromiseAck::Recorded
                        }
                    }
                    Decision::Noop(_) => PromiseAck::AlreadyResolved,
                    Decision::Reject(reason) => PromiseAck::Rejected(reason),
                };
                let _sent = reply.send(ack);
                Ok(())
            }
            Input::Pause { key, reason, reply } => {
                // Capture the active lease before the pause drops it, so the session can be drained.
                let lease = self.machine.job(&key).and_then(|job| job.current_lease());
                let now_ms = self.wall_ms();
                let ack = match self.machine.prepare(Command::Pause {
                    key: key.clone(),
                    reason,
                    now_ms,
                }) {
                    Decision::Commit(transition) => {
                        self.commit(transition, calls).await?;
                        self.scheduler.release_lease(&key);
                        if let Some(lease) = lease {
                            self.drain(key.clone(), lease, DrainReason::Superseded, calls)
                                .await?;
                        }
                        PauseAck::Paused
                    }
                    Decision::Noop(_) => PauseAck::AlreadyPaused,
                    Decision::Reject(reason) => PauseAck::Rejected(reason),
                };
                let _sent = reply.send(ack);
                Ok(())
            }
            Input::Resume { key, repin, reply } => {
                let now_ms = self.wall_ms();
                let ack = match self.machine.prepare(Command::Resume {
                    key: key.clone(),
                    repin,
                    now_ms,
                }) {
                    Decision::Commit(transition) => {
                        self.commit(transition, calls).await?;
                        let job = self.machine.job(&key).expect("a resumed job is live");
                        self.scheduler.enqueue_runnable(
                            key.clone(),
                            job.priority,
                            job.admitted_lsn,
                        );
                        ResumeAck::Resumed
                    }
                    Decision::Noop(_) => unreachable!("resume is never a noop"),
                    Decision::Reject(reason) => ResumeAck::Rejected(reason),
                };
                let _sent = reply.send(ack);
                Ok(())
            }
            Input::Cancel { key, reason, reply } => {
                let now_ms = self.wall_ms();
                let lease = self.machine.job(&key).and_then(|job| job.current_lease());
                let ack = match self.machine.prepare(Command::Cancel {
                    key: key.clone(),
                    reason,
                    now_ms,
                }) {
                    Decision::Commit(transition) => {
                        let cancelling = matches!(transition, Transition::CancelRequested { .. });
                        if let Transition::Settled {
                            retained_until_ms, ..
                        } = &transition
                        {
                            self.scheduler.set_durable_deadline(
                                DurableDeadline::Prune { key: key.clone() },
                                *retained_until_ms,
                            );
                        }
                        self.commit(transition, calls).await?;
                        self.scheduler.release_lease(&key);
                        if let Some(lease) = lease {
                            // A running session reports `Done::Cancelled` and settles there; a
                            // parked one has no call in flight and is stopped by the drain.
                            self.drain(key.clone(), lease, DrainReason::Cancelled, calls)
                                .await?;
                        }
                        // A session that stopped inside the drain has settled the job already.
                        if cancelling && self.machine.job(&key).is_some() {
                            CancelAck::Cancelling
                        } else {
                            CancelAck::Cancelled
                        }
                    }
                    Decision::Noop(NoopReason::AlreadySettled) => CancelAck::AlreadySettled,
                    Decision::Noop(_) => CancelAck::Cancelling,
                    Decision::Reject(reason) => CancelAck::Rejected(reason),
                };
                let _sent = reply.send(ack);
                Ok(())
            }
        }
    }
    /// Admit a job, and answer once the admission is durable. A duplicate key is a no-op.
    async fn submit(
        &mut self,
        submission: Submission,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let Submission {
            key,
            target,
            args_json,
            priority,
            policy,
            retention_ms,
            reply,
        } = submission;
        let now_ms = self.wall_ms();
        match self.machine.prepare(Command::Submit {
            key: key.clone(),
            target,
            args_json,
            priority,
            policy,
            retention_ms,
            now_ms,
        }) {
            Decision::Commit(transition) => {
                self.commit(transition, calls).await?;
                let job = self.machine.job(&key).expect("an admitted job is live");
                self.scheduler
                    .enqueue_runnable(key, job.priority, job.admitted_lsn);
                let _sent = reply.send(SubmitAck::Admitted {
                    incarnation: job.incarnation,
                });
            }
            Decision::Noop(_) => {
                let _sent = reply.send(SubmitAck::AlreadyExists);
            }
            Decision::Reject(reason) => {
                unreachable!("submit is key-only idempotent, never rejected: {reason:?}")
            }
        }
        Ok(())
    }

    /// Commit a transition that may resolve a wait (a signal or a promise) and resume the session
    /// parked on it. Whether a wait was resolved.
    async fn resolve_wait(
        &mut self,
        key: String,
        transition: Transition,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<bool, DriverExit> {
        let step = match &transition {
            Transition::WaitResolved { step, .. } => Some(*step),
            _ => None,
        };
        self.commit(transition, calls).await?;
        if let Some(step) = step {
            self.resume_resolved_wait(key, step, calls).await?;
        }
        Ok(step.is_some())
    }

    async fn feed(
        &mut self,
        done: Done<H>,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        match done {
            Done::Spawned { key, lease, result } => {
                self.in_flight.remove(&(key.clone(), lease));
                self.aborts.finish(&(key.clone(), lease));
                let (event, session) = match result {
                    Ok(session) => (
                        ActivationEvent::SpawnSucceeded {
                            key: key.clone(),
                            lease,
                        },
                        Some(session),
                    ),
                    Err(error) => (
                        ActivationEvent::SpawnFailed {
                            key: key.clone(),
                            lease,
                            error,
                        },
                        None,
                    ),
                };
                let actions = self.activation.handle(event);
                // A session spawned for a lease nobody waits for any more is dropped on the spot,
                // never parked over the session of a newer lease. Whatever is not parked here
                // has stopped as far as this lease is concerned: a spawn that completed or failed
                // while its slot was draining is the report that ends the drain.
                let unwanted = actions
                    .iter()
                    .any(|action| matches!(action, ActivationAction::DropSession { .. }));
                match session.filter(|_| !unwanted) {
                    Some(session) => {
                        self.sessions.insert(key, (lease, session));
                        self.interpret(actions, calls).await
                    }
                    None => {
                        self.interpret(actions, calls).await?;
                        self.session_stopped(key, lease, calls).await
                    }
                }
            }
            Done::Yielded {
                key,
                lease,
                session,
                yielded,
            } => {
                self.in_flight.remove(&(key.clone(), lease));
                self.aborts.finish(&(key.clone(), lease));
                let ends = yielded.ends_session();
                if !ends {
                    self.sessions.insert(key.clone(), (lease, session));
                }
                self.on_yield(key.clone(), lease, yielded, calls).await?;
                if ends {
                    self.session_stopped(key, lease, calls).await?;
                }
                Ok(())
            }
            Done::Cancelled { key, lease } => {
                self.in_flight.remove(&(key.clone(), lease));
                self.aborts.finish(&(key.clone(), lease));
                self.session_stopped(key, lease, calls).await
            }
            // Compaction results go back to the compactor, which queues the next step or backs
            // off. Only the log can fence or leave this process unsure about a write.
            Done::Uploaded { cut_lsn, result } => {
                self.compacting -= 1;
                match result {
                    Ok(snap_ref) => {
                        let actions = self.compactor.on_snapshot_uploaded(cut_lsn, snap_ref);
                        self.enqueue(actions, self.config.partition_incarnation);
                    }
                    Err(_) => self
                        .compactor
                        .on_snapshot_upload_failed(cut_lsn, self.mono_ms()),
                }
                Ok(())
            }
            Done::PointerCommitted { cut_lsn, result } => {
                self.compacting -= 1;
                match result {
                    Ok(_) => {
                        let actions = self.compactor.on_pointer_committed(cut_lsn, self.mono_ms());
                        self.enqueue(actions, self.config.partition_incarnation);
                    }
                    Err(_) => self
                        .compactor
                        .on_pointer_commit_failed(cut_lsn, self.mono_ms()),
                }
                Ok(())
            }
            Done::Collected { result } => {
                self.compacting -= 1;
                // Superseded snapshots are not what the partition's state depends on: a failed
                // sweep leaves them for the next one.
                match result {
                    Ok(_) | Err(_) => {}
                }
                Ok(())
            }
            Done::Trimmed { result } => {
                self.compacting -= 1;
                match result {
                    Ok(progress) => self.compactor.on_trim_completed(progress.trimmed_lsn),
                    Err(LogError::Fenced {
                        expected_epoch,
                        actual_epoch,
                    }) => {
                        return Err(DriverExit::Fenced {
                            expected_epoch,
                            actual_epoch,
                        });
                    }
                    Err(LogError::Ambiguous { message }) => {
                        return Err(DriverExit::Ambiguous { message });
                    }
                    Err(_) => self.compactor.on_trim_failed(self.mono_ms()),
                }
                Ok(())
            }
        }
    }

    async fn on_yield(
        &mut self,
        key: String,
        lease: Lease,
        yielded: Yield,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let now_ms = self.wall_ms();
        let command = match yielded {
            Yield::Completed {
                step,
                meta,
                outcome,
            } => Command::RecordStep {
                key: key.clone(),
                lease,
                step,
                meta,
                outcome,
                now_ms,
            },
            Yield::Wait { step, meta, wait } => Command::RegisterWait {
                key: key.clone(),
                lease,
                step,
                meta,
                wait,
                now_ms,
            },
            Yield::Failed {
                error,
                retry_after_ms,
                ..
            } => Command::AttemptFailed {
                key: key.clone(),
                lease,
                error,
                retry_after_ms,
                now_ms,
            },
            Yield::Finished { steps, result } => Command::AttemptFinished {
                key: key.clone(),
                lease,
                steps,
                result,
                now_ms,
            },
            Yield::Faulted(fault) => Command::AttemptFaulted {
                key: key.clone(),
                lease,
                fault,
                now_ms,
            },
        };
        let transition = match self.machine.prepare(command) {
            Decision::Commit(transition) => transition,
            // A stale lease (revoked or regranted) or an already-settled job: this session is no
            // longer the current attempt, so its report is dropped, not applied. The session of
            // the current lease, if another one is parked here, is not this report's to end.
            Decision::Reject(_) | Decision::Noop(_) => {
                self.drop_parked(&key, lease);
                return self.session_stopped(key, lease, calls).await;
            }
        };
        // Durable deadlines are armed from the transition before it is committed.
        match &transition {
            Transition::WaitRegistered { wait, .. } => {
                if let (Wait::Timer { .. }, Some(fire_at)) = (&wait.wait, wait.deadline_ms) {
                    self.scheduler.set_durable_deadline(
                        DurableDeadline::Timer {
                            key: key.clone(),
                            step: wait.step,
                        },
                        fire_at,
                    );
                }
            }
            Transition::RetryScheduled { fire_at_ms, .. } => {
                self.scheduler
                    .set_durable_deadline(DurableDeadline::Retry { key: key.clone() }, *fire_at_ms);
            }
            Transition::Settled {
                retained_until_ms, ..
            } => {
                self.scheduler.set_durable_deadline(
                    DurableDeadline::Prune { key: key.clone() },
                    *retained_until_ms,
                );
            }
            _ => {}
        }
        self.commit(transition.clone(), calls).await?;
        match transition {
            Transition::StepRecorded { step, .. } => {
                // The step is durable: answer the session and poll it onward.
                if let Some((held, session)) = self.sessions.get_mut(&key)
                    && *held == lease
                {
                    session.resume(Resume::Committed { step });
                }
                self.poll_session(&key, lease);
                Ok(())
            }
            Transition::WaitResolved { step, outcome, .. } => {
                // The wait resolved immediately on registration (e.g. a buffered signal or
                // pre-resolved promise): deliver the outcome directly without parking.
                if let Some((held, session)) = self.sessions.get_mut(&key)
                    && *held == lease
                {
                    session.resume(Resume::Resolved { step, outcome });
                }
                self.poll_session(&key, lease);
                Ok(())
            }
            Transition::WaitRegistered { wait, .. } => {
                let actions = self.activation.handle(ActivationEvent::ParkedOnWait {
                    key,
                    lease,
                    step: wait.step,
                });
                self.interpret(actions, calls).await
            }
            Transition::RetryScheduled { .. }
            | Transition::Settled { .. }
            | Transition::Paused { .. } => {
                self.scheduler.release_lease(&key);
                self.session_stopped(key, lease, calls).await
            }
            _ => Ok(()),
        }
    }

    /// Forget the session parked for `key` if it is the one held under `lease`.
    fn drop_parked(&mut self, key: &str, lease: Lease) {
        if self
            .sessions
            .get(key)
            .is_some_and(|(held, _)| *held == lease)
        {
            self.sessions.remove(key);
        }
    }

    /// A session of `key` has stopped, or never had a call in flight to report that it would.
    /// The activation machine closes the slot (and starts a newer grant it held waiting), and
    /// the partition is told what that leaves: a cancelling job settles, a job still running
    /// under the stopped lease gives the lease back so it is granted again. Neither burns a
    /// retry: losing a session is the host's doing, not the wflow's.
    async fn session_stopped(
        &mut self,
        key: String,
        lease: Lease,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        self.drop_parked(&key, lease);
        let actions = self.activation.handle(ActivationEvent::SessionStopped {
            key: key.clone(),
            lease,
        });
        self.interpret(actions, calls).await?;
        match self.machine.job(&key).map(|job| &job.phase) {
            Some(wflow_core::partition::JobPhase::Cancelling { .. }) => {
                self.settle_cancelling(key, calls).await
            }
            Some(wflow_core::partition::JobPhase::Running { lease: held })
            | Some(wflow_core::partition::JobPhase::Waiting {
                lease: Some(held), ..
            }) if *held == lease => {
                self.interpret(
                    vec![ActivationAction::RevokeLease {
                        key,
                        lease,
                        reason: "session stopped".to_owned(),
                    }],
                    calls,
                )
                .await
            }
            _ => Ok(()),
        }
    }

    /// Stop the session of `key` under `lease` before anything replaces it: cancel its call in
    /// flight, or, when it is parked and has none, report it stopped here. A newer grant for the
    /// key waits in the activation machine until that report.
    async fn drain(
        &mut self,
        key: String,
        lease: Lease,
        reason: DrainReason,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let actions = self.activation.handle(ActivationEvent::Drain {
            key: key.clone(),
            lease,
            reason,
        });
        self.interpret(actions, calls).await?;
        if !self.in_flight.contains(&(key.clone(), lease)) {
            self.session_stopped(key, lease, calls).await?;
        }
        Ok(())
    }

    fn poll_session(&mut self, key: &str, lease: Lease) {
        if let Some((held, session)) = self.sessions.remove(key) {
            if held == lease {
                self.outbox.push(Call::Yield {
                    key: key.to_owned(),
                    lease,
                    session,
                });
            } else {
                self.sessions.insert(key.to_owned(), (held, session));
            }
        }
    }

    async fn interpret(
        &mut self,
        actions: Vec<ActivationAction>,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        for action in actions {
            match action {
                ActivationAction::Spawn { key, lease, .. } => {
                    let start = self.start_for(&key, lease);
                    self.outbox.push(Call::Spawn { key, lease, start });
                }
                ActivationAction::PollSession { key, lease } => {
                    self.poll_session(&key, lease);
                }
                ActivationAction::ResumeSession { key, lease, step } => {
                    let outcome = self
                        .machine
                        .job(&key)
                        .and_then(|job| job.steps.get(step as usize))
                        .map(|entry| entry.outcome.clone())
                        .expect("a resolved wait is recorded");
                    if let Some((held, session)) = self.sessions.get_mut(&key)
                        && *held == lease
                    {
                        session.resume(Resume::Resolved { step, outcome });
                    }
                    self.poll_session(&key, lease);
                }
                ActivationAction::DropSession { key, lease } => {
                    self.drop_parked(&key, lease);
                }
                ActivationAction::Abort { key, lease } => {
                    if self.in_flight.contains(&(key.clone(), lease)) {
                        self.aborts.cancel(&(key, lease));
                    }
                }
                ActivationAction::ForceDrop { key, lease } => {
                    self.drop_parked(&key, lease);
                    if self.in_flight.contains(&(key.clone(), lease)) {
                        self.aborts.cancel(&(key, lease));
                    }
                }
                ActivationAction::ArmInactivity { key, lease } => {
                    let at = self.mono_ms() + self.config.scheduler.inactivity_timeout_ms;
                    self.scheduler.arm_inactivity(key, lease, at);
                }
                ActivationAction::ClearInactivity { key } => {
                    self.scheduler.clear_inactivity(&key);
                }
                ActivationAction::ArmAbortTimeout { key, lease } => {
                    let at = self.mono_ms() + self.config.scheduler.abort_timeout_ms;
                    self.scheduler.arm_abort(key, lease, at);
                }
                ActivationAction::ClearAbortTimeout { key } => {
                    self.scheduler.clear_abort(&key);
                }
                ActivationAction::ReportHandlerUnavailable {
                    key,
                    lease,
                    message,
                    ..
                } => {
                    let now_ms = self.wall_ms();
                    if let Decision::Commit(t) = self.machine.prepare(Command::HandlerUnavailable {
                        key: key.clone(),
                        lease,
                        message,
                        now_ms,
                    }) {
                        self.commit(t, calls).await?;
                    }
                    self.scheduler.release_lease(&key);
                }
                ActivationAction::RevokeAndBackoff {
                    key,
                    lease,
                    backoff_ms,
                    ..
                } => {
                    let now_ms = self.wall_ms();
                    if let Decision::Commit(t) = self.machine.prepare(Command::RevokeLease {
                        key: key.clone(),
                        lease,
                        now_ms,
                    }) {
                        self.commit(t, calls).await?;
                    }
                    self.scheduler.release_lease(&key);
                    let job = self.machine.job(&key).expect("a revoked job is live");
                    let at = self.mono_ms() + backoff_ms;
                    self.scheduler
                        .schedule_regrant(key, job.priority, job.admitted_lsn, at);
                }
                ActivationAction::RevokeLease { key, lease, .. } => {
                    let now_ms = self.wall_ms();
                    match self.machine.prepare(Command::RevokeLease {
                        key: key.clone(),
                        lease,
                        now_ms,
                    }) {
                        Decision::Commit(t) => {
                            self.commit(t, calls).await?;
                            self.scheduler.release_lease(&key);
                            let job = self.machine.job(&key).expect("a revoked job is live");
                            self.scheduler
                                .enqueue_runnable(key, job.priority, job.admitted_lsn);
                        }
                        // The lease may already be released by a settle/failure; nothing to revoke.
                        Decision::Reject(_) | Decision::Noop(_) => {
                            self.scheduler.release_lease(&key);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn start_for(&self, key: &str, _lease: Lease) -> Start {
        let job = self.machine.job(key).expect("a spawned job is live");
        let now_wall = self.wall_ms();
        Start {
            job_id: format!("{key}#{}", job.incarnation),
            wflow_key: job.target.wflow_key.clone(),
            args_json: job.args_json.clone(),
            journal: job.steps.clone(),
            retry_info: EntryRetryInfo {
                retry_count: job.retry_count,
                retry_loop_ms: job
                    .retry_loop_started_ms
                    .map(|started| now_wall.saturating_sub(started))
                    .unwrap_or(0),
            },
        }
    }

    async fn tick(
        &mut self,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let wall_ms = self.wall_ms();
        for deadline in self.scheduler.poll_durable(wall_ms) {
            let now_ms = wall_ms;
            match deadline {
                DurableDeadline::Timer { key, step } => {
                    if let Decision::Commit(t) = self.machine.prepare(Command::FireDeadline {
                        key: key.clone(),
                        step,
                        now_ms,
                    }) {
                        self.commit(t, calls).await?;
                        self.resume_resolved_wait(key, step, calls).await?;
                    }
                }
                DurableDeadline::Retry { key } => {
                    if let Decision::Commit(t) = self.machine.prepare(Command::FireRetry {
                        key: key.clone(),
                        now_ms,
                    }) {
                        self.commit(t, calls).await?;
                        let job = self.machine.job(&key).expect("a fired retry's job is live");
                        self.scheduler
                            .enqueue_runnable(key, job.priority, job.admitted_lsn);
                    }
                }
                DurableDeadline::Prune { key } => {
                    if let Decision::Commit(t) = self.machine.prepare(Command::Prune {
                        key: key.clone(),
                        now_ms,
                    }) {
                        self.commit(t, calls).await?;
                    }
                    self.scheduler.finish_prune(&key);
                }
            }
        }
        let mono_ms = self.mono_ms();
        for event in self.scheduler.poll_local(mono_ms) {
            match event {
                LocalEvent::InactivityExpired { key, lease } => {
                    self.drain(key, lease, DrainReason::Inactivity, calls)
                        .await?;
                }
                LocalEvent::AbortExpired { key, lease } => {
                    let actions = self.activation.handle(ActivationEvent::AbortTimeout {
                        key: key.clone(),
                        lease,
                    });
                    self.interpret(actions, calls).await?;
                    // The call that ignored its cancellation is dropped; its report never comes,
                    // so the lease is dealt with here. A late `Done::Cancelled` then finds nothing.
                    self.session_stopped(key, lease, calls).await?;
                }
            }
        }
        Ok(())
    }

    /// A cancelling job settles to `Cancelled` once its session is gone: revoking the cancelling
    /// lease is the transition that writes the receipt. A no-op for any other phase.
    async fn settle_cancelling(
        &mut self,
        key: String,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let lease = match self.machine.job(&key).map(|job| &job.phase) {
            Some(wflow_core::partition::JobPhase::Cancelling { lease, .. }) => *lease,
            _ => return Ok(()),
        };
        let now_ms = self.wall_ms();
        if let Decision::Commit(transition) = self.machine.prepare(Command::RevokeLease {
            key: key.clone(),
            lease,
            now_ms,
        }) {
            if let Transition::Settled {
                retained_until_ms, ..
            } = &transition
            {
                self.scheduler.set_durable_deadline(
                    DurableDeadline::Prune { key: key.clone() },
                    *retained_until_ms,
                );
            }
            self.commit(transition, calls).await?;
            self.scheduler.release_lease(&key);
        }
        Ok(())
    }

    /// A wait resolved (timer, signal or promise): resume the parked session if the partition still
    /// holds its lease, else regrant so a fresh attempt replays the resolved step.
    async fn resume_resolved_wait(
        &mut self,
        key: String,
        step: StepIndex,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let lease = self.machine.job(&key).and_then(|job| match &job.phase {
            wflow_core::partition::JobPhase::Running { lease } => Some(*lease),
            _ => None,
        });
        if let Some(lease) = lease {
            let actions =
                self.activation
                    .handle(ActivationEvent::WaitResolved { key, lease, step });
            self.interpret(actions, calls).await
        } else {
            let job = self
                .machine
                .job(&key)
                .expect("a resolved wait's job is live");
            self.scheduler
                .enqueue_runnable(key, job.priority, job.admitted_lsn);
            Ok(())
        }
    }

    fn next_due(&self, now: Instant) -> Option<Instant> {
        let mut due: Option<Instant> = None;
        let mut consider = |at: Instant| {
            due = Some(match due {
                Some(prev) if prev < at => prev,
                _ => at,
            });
        };
        for mono in [
            self.scheduler.next_mono_deadline_ms(),
            self.compactor.next_mono_deadline_ms(),
        ]
        .into_iter()
        .flatten()
        {
            consider(self.origin + Duration::from_millis(mono));
        }
        if let Some(wall) = self.scheduler.next_wall_deadline_ms() {
            let delta = wall.saturating_sub(self.wall_ms());
            consider(now + Duration::from_millis(delta));
        }
        due
    }

    /// Durability before visibility: append, apply to the machine, materialize, and only then let
    /// the caller observe. The inline store awaits are driven beside the pool (kit law 9).
    async fn commit(
        &mut self,
        transition: Transition,
        calls: &mut Pool<impl Future<Output = Done<H>>>,
    ) -> Result<(), DriverExit> {
        let bytes = serde_json::to_vec(&transition).expect("a transition serializes to JSON");
        let expected = self.machine.last_lsn() + 1;
        let (appended, finished) = calls
            .drive(self.log.append(
                self.config.partition_incarnation,
                self.machine.authority_epoch(),
                expected,
                bytes,
            ))
            .await;
        self.ended.extend(finished);
        let lsn = match appended {
            Ok(lsn) => lsn,
            Err(LogError::Fenced {
                expected_epoch,
                actual_epoch,
            }) => {
                return Err(DriverExit::Fenced {
                    expected_epoch,
                    actual_epoch,
                });
            }
            Err(LogError::Ambiguous { message }) => return Err(DriverExit::Ambiguous { message }),
            Err(other) => panic!("the partition log failed an append: {other:?}"),
        };
        self.machine.apply(lsn, transition.clone());
        self.compactor.on_durable_append(lsn, self.mono_ms());
        let (materialized, finished) = calls
            .drive(
                self.materialized
                    .apply(self.config.partition_incarnation, lsn, &transition),
            )
            .await;
        self.ended.extend(finished);
        materialized.expect("the materialized store failed an apply");
        Ok(())
    }
}

#[cfg(test)]
mod tests;
