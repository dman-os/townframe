//! The partition driver loop: one owner of the machines, running them against the stores and the
//! execution host through [`big_automata::kit::calls`]'s pool. See the crate docs for the
//! durability-before-visibility pipeline and the kit laws this loop follows.

use std::future::Future;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::Instant;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use futures::channel::oneshot;
use wflow_core::partition::Command;
use wflow_core::partition::Decision;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::partition::PartitionMachine;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::scheduler::SchedulerConfig;
use wflow_core::scheduler::SchedulerMachine;
use wflow_core::store::LogError;
use wflow_core::store::LogStore;
use wflow_core::store::MaterializedStore;
use wflow_core::store::RebuildError;
use wflow_core::store::SnapStore;
use wflow_core::store::rebuild_from_stores;
use wflow_wdk::Json;

use crate::host::Host;

/// Milliseconds since the Unix epoch: the machines' durable `now_ms`. Injected so a simulation
/// drives it from [`sim_rs::VirtualClock`] and a browser from `Date.now`.
pub type WallClock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Tuning for one partition driver.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub partition_incarnation: u64,
    pub default_policy: InvocationRetryPolicy,
    pub scheduler: SchedulerConfig,
    pub log_page_size: usize,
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
    Submit {
        key: String,
        target: WflowTarget,
        args_json: Json,
        priority: i32,
        policy: Option<InvocationRetryPolicy>,
        retention_ms: u64,
        reply: oneshot::Sender<SubmitAck>,
    },
}

/// The durable answer to a submit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitAck {
    Admitted { incarnation: u64 },
    AlreadyExists,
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
            .send(Input::Submit {
                key: key.into(),
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                reply,
            })
            .await
            .expect("the driver loop outlives its handles");
        rx.await.expect("the driver answers every submit")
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
        let mut driver = match Driver::boot(log, snap, materialized, host, mono, wall, config).await
        {
            Ok(driver) => driver,
            Err(exit) => return exit,
        };
        driver.run(rx).await
    };
    (handle, run)
}

struct Driver<L, S, M, H> {
    log: L,
    snap: S,
    materialized: M,
    host: H,
    mono: Clock,
    wall: WallClock,
    config: DriverConfig,
    machine: PartitionMachine,
    scheduler: SchedulerMachine,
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
            config.default_policy.clone(),
            &log,
            &snap,
            &materialized,
            config.log_page_size,
        )
        .await
        .map_err(DriverExit::Boot)?;
        let scheduler = SchedulerMachine::new(config.scheduler);
        Ok(Self {
            log,
            snap,
            materialized,
            host,
            mono,
            wall,
            config,
            machine,
            scheduler,
        })
    }

    async fn run(mut self, inputs: async_channel::Receiver<Input>) -> DriverExit {
        let mut calls: Pool<std::future::Ready<()>> = Pool::default();
        loop {
            let now = (self.mono)();
            let event = calls.wait(&inputs, std::future::pending(), now, None).await;
            match event {
                Event::Input(Some(input)) => {
                    if let Err(exit) = self.input(input, &mut calls).await {
                        return exit;
                    }
                }
                Event::Input(None) => return DriverExit::Stopped,
                Event::Done(()) => unreachable!("no calls are issued yet"),
                Event::Extra(()) => unreachable!("no extra arm"),
                Event::Timer => {}
            }
        }
    }

    async fn input(
        &mut self,
        input: Input,
        calls: &mut Pool<std::future::Ready<()>>,
    ) -> Result<(), DriverExit> {
        match input {
            Input::Submit {
                key,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                reply,
            } => {
                let now_ms = (self.wall)();
                let decision = self.machine.prepare(Command::Submit {
                    key: key.clone(),
                    target,
                    args_json,
                    priority,
                    policy,
                    retention_ms,
                    now_ms,
                });
                match decision {
                    Decision::Commit(transition) => {
                        self.commit(transition, calls).await?;
                        let incarnation = self
                            .machine
                            .job(&key)
                            .expect("an admitted job is live")
                            .incarnation;
                        let _ = reply.send(SubmitAck::Admitted { incarnation });
                    }
                    Decision::Noop(_) => {
                        let _ = reply.send(SubmitAck::AlreadyExists);
                    }
                    Decision::Reject(reason) => {
                        unreachable!("submit is key-only idempotent, never rejected: {reason:?}")
                    }
                }
                Ok(())
            }
        }
    }

    /// Durability before visibility: append, apply to the machine, materialize, and only then let
    /// the caller observe. The inline store awaits are driven beside the pool (kit law 9).
    async fn commit(
        &mut self,
        transition: Transition,
        calls: &mut Pool<std::future::Ready<()>>,
    ) -> Result<(), DriverExit> {
        let bytes = serde_json::to_vec(&transition).expect("a transition serializes to JSON");
        let expected = self.machine.last_lsn() + 1;
        let (appended, _finished) = calls
            .drive(self.log.append(
                self.config.partition_incarnation,
                self.machine.authority_epoch(),
                expected,
                bytes,
            ))
            .await;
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
        let (materialized, _finished) = calls
            .drive(
                self.materialized
                    .apply(self.config.partition_incarnation, lsn, &transition),
            )
            .await;
        materialized.expect("the materialized store failed an apply");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::NativeHost;
    use std::future::Ready;
    use wflow_core::store::memory::MemoryLogStore;
    use wflow_core::store::memory::MemoryMaterializedStore;
    use wflow_core::store::memory::MemorySnapStore;
    use wflow_wdk::WflowError;

    fn config() -> DriverConfig {
        DriverConfig {
            partition_incarnation: 1,
            default_policy: InvocationRetryPolicy::bounded_default(),
            scheduler: SchedulerConfig::bounded_default(),
            log_page_size: 64,
        }
    }

    fn mono() -> Clock {
        Arc::new(Instant::now)
    }

    fn wall() -> WallClock {
        Arc::new(|| 1_000)
    }

    #[tokio::test]
    async fn submit_acks_only_after_durable_append_and_materialize() {
        let log = MemoryLogStore::new();
        let snap = MemorySnapStore::new();
        let mat = MemoryMaterializedStore::new();
        let host = NativeHost::new(mono(), |_key, _cx, _args| {
            None::<Ready<Result<Json, WflowError>>>
        });
        let (handle, run) = start(
            log.clone(),
            snap.clone(),
            mat.clone(),
            host,
            mono(),
            wall(),
            config(),
        );
        let driver = tokio::spawn(run);

        let ack = handle
            .submit(
                "j1",
                WflowTarget::unpinned("w"),
                "null".into(),
                0,
                None,
                500,
            )
            .await;
        assert_eq!(ack, SubmitAck::Admitted { incarnation: 1 });

        // The ack implies both the log and the read model hold the admission.
        assert_eq!(mat.applied_lsn(1).await.unwrap(), 1);
        let page = log.read_range(1, 1, 10).await.unwrap();
        let transition: Transition = serde_json::from_slice(&page.entries[0].bytes).unwrap();
        assert!(matches!(transition, Transition::Admitted { ref key, .. } if key == "j1"));
        assert!(mat.get_job(1, "j1").await.unwrap().is_some());

        // Key-only idempotency: a second submit of the same key is a durable no-op.
        let again = handle
            .submit(
                "j1",
                WflowTarget::unpinned("w"),
                "null".into(),
                0,
                None,
                500,
            )
            .await;
        assert_eq!(again, SubmitAck::AlreadyExists);
        assert_eq!(mat.applied_lsn(1).await.unwrap(), 1);

        drop(handle);
        assert!(matches!(driver.await.unwrap(), DriverExit::Stopped));
    }
}
