use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::rc::Rc;

use tokio::sync::Notify;
use tokio::sync::watch;

use super::*;

const PRESENTATION: &str = "presentation";

/// What a fake provider hands its consumers: the providing incarnation and the publication's
/// name. The witness records when the last copy of the publication drops.
#[derive(Clone)]
struct Provision {
    owner: Instance,
    _witness: Rc<Witness>,
}

struct Witness {
    name: String,
    host: Host,
    owner: Instance,
    controls: Controls,
}

impl Drop for Witness {
    fn drop(&mut self) {
        let lifecycle = self.host.lifecycle(&self.owner);
        let entry = format!("drop {} while {lifecycle:?}", self.name);
        self.controls.0.borrow_mut().drops.push(entry);
    }
}

/// Shared script for every fake micro of one test: a log of lifecycle calls and the knobs that
/// make a named micro fail, withhold its publication, or park its initialization or close.
#[derive(Clone, Default)]
struct Controls(Rc<RefCell<Script>>);

#[derive(Default)]
struct Script {
    log: Vec<String>,
    /// Wakes a waiter in [`Controls::logged`] once `log` grew.
    recorded: Rc<Notify>,
    /// Publications dropping, with the incarnation lifecycle at that moment.
    drops: Vec<String>,
    fail_init: BTreeSet<String>,
    fail_close: BTreeSet<String>,
    withhold: BTreeSet<String>,
    gates: BTreeMap<String, Rc<Notify>>,
    close_gates: BTreeMap<String, Rc<Notify>>,
    /// Micros an incarnation of the named micro demands, in order, from its `initialize`.
    demands: BTreeMap<String, Vec<String>>,
    /// The activator each micro's latest incarnation was handed.
    activators: BTreeMap<String, Activator<Provision>>,
    /// The leases each micro's latest incarnation holds; its root drops them when it closes,
    /// as a guest's teardown drops what it retained.
    held: BTreeMap<String, Rc<RefCell<Vec<Lease<Provision>>>>>,
    /// The requirement bindings each micro's latest incarnation was handed a publication for.
    bound: BTreeMap<String, Vec<String>>,
}

struct Fake {
    name: String,
    controls: Controls,
}

struct FakeRoot {
    name: String,
    controls: Controls,
    host: Host,
    instance: Instance,
    requirements: BTreeMap<String, Provision>,
    held: Rc<RefCell<Vec<Lease<Provision>>>>,
}

impl Controls {
    fn record(&self, entry: String) {
        let mut script = self.0.borrow_mut();
        script.log.push(entry);
        script.recorded.notify_one();
    }

    /// Wait until at least `count` entries were recorded. Each `record` stores a wake permit,
    /// so an entry made before this call is never missed.
    async fn logged(&self, count: usize) {
        let recorded = Rc::clone(&self.0.borrow().recorded);
        while self.0.borrow().log.len() < count {
            recorded.notified().await;
        }
    }

    fn log(&self) -> Vec<String> {
        self.0.borrow().log.clone()
    }

    fn gate(&self, name: &str) -> Rc<Notify> {
        let gate = Rc::new(Notify::new());
        self.0
            .borrow_mut()
            .gates
            .insert(name.to_owned(), Rc::clone(&gate));
        gate
    }

    fn close_gate(&self, name: &str) -> Rc<Notify> {
        let gate = Rc::new(Notify::new());
        self.0
            .borrow_mut()
            .close_gates
            .insert(name.to_owned(), Rc::clone(&gate));
        gate
    }

    /// Have `holder`'s live incarnation demand `target`'s publication and keep the lease. The
    /// supervisor's driver must be running.
    async fn retain(&self, holder: &str, target: &str) {
        let (activator, held) = {
            let script = self.0.borrow();
            (
                script.activators[holder].clone(),
                Rc::clone(&script.held[holder]),
            )
        };
        let lease = activator.acquire(&id(target), PRESENTATION).await.unwrap();
        held.borrow_mut().push(lease);
    }

    /// Have each incarnation of `micro` demand `targets` while it initializes.
    fn demands(&self, micro: &str, targets: &[&str]) {
        self.0.borrow_mut().demands.insert(
            micro.to_owned(),
            targets.iter().map(|target| (*target).to_owned()).collect(),
        );
    }

    fn drops(&self) -> Vec<String> {
        self.0.borrow().drops.clone()
    }

    fn count(&self, entry: &str) -> usize {
        self.log().iter().filter(|logged| *logged == entry).count()
    }

    fn micro(&self, identity: &str) -> ConfiguredMicro<Provision> {
        ConfiguredMicro {
            identity: id(identity),
            eager: false,
            enabled: true,
            requirements: BTreeMap::new(),
            unresolved_bindings: Vec::new(),
            factory: Rc::new(Fake {
                name: identity.to_owned(),
                controls: self.clone(),
            }),
        }
    }
}

impl Factory<Provision> for Fake {
    fn initialize(
        &self,
        host: Host,
        instance: Instance,
        requirements: BTreeMap<String, Provision>,
        activator: Activator<Provision>,
    ) -> LocalFuture<'static, Result<Initialized<Provision>, String>> {
        let name = self.name.clone();
        let controls = self.controls.clone();
        Box::pin(async move {
            assert_eq!(host.lifecycle(&instance), Lifecycle::Initializing);
            for provision in requirements.values() {
                assert_eq!(host.lifecycle(&provision.owner), Lifecycle::Active);
            }
            controls
                .0
                .borrow_mut()
                .bound
                .insert(name.clone(), requirements.keys().cloned().collect());
            controls.record(format!("init {name}"));
            let held = Rc::<RefCell<Vec<Lease<Provision>>>>::default();
            let demands = {
                let mut script = controls.0.borrow_mut();
                script.held.insert(name.clone(), Rc::clone(&held));
                script.activators.insert(name.clone(), activator.clone());
                script.demands.get(&name).cloned().unwrap_or_default()
            };
            for target in demands {
                let outcome = match activator.acquire(&id(&target), PRESENTATION).await {
                    Ok(lease) => {
                        held.borrow_mut().push(lease);
                        "ok".to_owned()
                    }
                    Err(error) => error.to_string(),
                };
                controls.record(format!("{name} demanded {target}: {outcome}"));
            }
            let gate = controls.0.borrow().gates.get(&name).cloned();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            if controls.0.borrow().fail_init.contains(&name) {
                return Err(format!("{name} refused"));
            }
            let publications = if controls.0.borrow().withhold.contains(&name) {
                BTreeMap::new()
            } else {
                let witness = Rc::new(Witness {
                    name: name.clone(),
                    host: host.clone(),
                    owner: instance.clone(),
                    controls: controls.clone(),
                });
                let provision = Provision {
                    owner: instance.clone(),
                    _witness: witness,
                };
                BTreeMap::from([(PRESENTATION.to_owned(), provision)])
            };
            let root = Box::new(FakeRoot {
                name,
                controls,
                host,
                instance,
                requirements,
                held,
            });
            Ok(Initialized { root, publications })
        })
    }
}

impl Root for FakeRoot {
    fn close(self: Box<Self>) -> LocalFuture<'static, Result<(), String>> {
        Box::pin(async move {
            assert_eq!(self.host.lifecycle(&self.instance), Lifecycle::Closing);
            let gate = self
                .controls
                .0
                .borrow()
                .close_gates
                .get(&self.name)
                .cloned();
            match gate {
                Some(gate) => gate.notified().await,
                None => tokio::task::yield_now().await,
            }
            // A closing incarnation's dependencies are still live and usable.
            for provision in self.requirements.values() {
                assert_eq!(
                    self.host.lifecycle(&provision.owner),
                    Lifecycle::Active,
                    "{} closed before its consumer {}",
                    provision.owner.name,
                    self.name
                );
                self.host.check(&provision.owner).unwrap();
            }
            // What a closing incarnation finds of the peers it retains through leases.
            for lease in self.held.borrow().iter() {
                let peer = &lease.owner;
                let lifecycle = self.host.lifecycle(peer);
                self.controls
                    .record(format!("{} saw {} {lifecycle:?}", self.name, peer.name));
            }
            self.controls.record(format!("close {}", self.name));
            // The script keeps a handle on the leases for `Controls::retain`, so the root's own
            // drop would not release them: do what the guest's teardown does.
            self.held.borrow_mut().clear();
            if self.controls.0.borrow().fail_close.contains(&self.name) {
                return Err(format!("{} close failed", self.name));
            }
            Ok(())
        })
    }
}

fn id(identity: &str) -> MicroId {
    MicroId::new(identity)
}

fn requires(
    mut micro: ConfiguredMicro<Provision>,
    binding: &str,
    provider: &str,
) -> ConfiguredMicro<Provision> {
    micro.requirements.insert(
        binding.to_owned(),
        Requirement {
            provider: Some(id(provider)),
            publication: PRESENTATION.to_owned(),
            necessity: Necessity::Required,
        },
    );
    micro
}

/// As [`requires`], but the consumer starts without the provider when it cannot be had.
fn optionally_requires(
    mut micro: ConfiguredMicro<Provision>,
    binding: &str,
    provider: &str,
) -> ConfiguredMicro<Provision> {
    micro = requires(micro, binding, provider);
    micro.requirements.get_mut(binding).unwrap().necessity = Necessity::Optional;
    micro
}

fn eager(mut micro: ConfiguredMicro<Provision>) -> ConfiguredMicro<Provision> {
    micro.eager = true;
    micro
}

/// Run `scenario` while the supervisor's idle driver runs beside it.
async fn driven<T>(supervisor: &Supervisor<Provision>, scenario: impl Future<Output = T>) -> T {
    tokio::select! {
        never = supervisor.drive() => never,
        out = scenario => out,
    }
}

/// Wait until `done` holds, woken by a change receiver (`Supervisor::changes` or
/// `Activator::changes`): the supervisor ticks it after the recorded state `done` reads was
/// updated, and the receiver is taken before the first check, so no change can be missed.
async fn settle(mut changes: watch::Receiver<u64>, mut done: impl FnMut() -> bool) {
    changes.wait_for(|_| done()).await.unwrap();
}

fn assert_quiescent(host: &Host) {
    let state = host.inner.lock().unwrap();
    assert!(
        state.instances.is_empty(),
        "an incarnation outlived shutdown"
    );
    assert!(state.dependencies.is_empty(), "a binding outlived shutdown");
    assert!(state.tearing_down.is_empty());
}

fn unconfigured(
    mut micro: ConfiguredMicro<Provision>,
    bindings: &[&str],
) -> ConfiguredMicro<Provision> {
    micro.unresolved_bindings = bindings
        .iter()
        .map(|binding| (*binding).to_owned())
        .collect();
    micro
}

#[tokio::test]
async fn an_unconfigured_micro_is_never_started_and_is_not_a_fault() {
    let controls = Controls::default();
    let host = Host::new();
    let solo = id("solo");
    let supervisor = Supervisor::new(
        host.clone(),
        [unconfigured(eager(controls.micro("solo")), &["sections"])],
    );
    assert_eq!(
        supervisor.state(&solo),
        MicroState::Unconfigured(vec!["sections".into()])
    );
    // An eager reconcile skips it without reporting a start failure.
    assert!(supervisor.reconcile().await.is_empty());
    // Demand is refused with the missing bindings, and starts nothing.
    assert_eq!(
        supervisor.acquire(&solo, PRESENTATION).await.err(),
        Some(StartError::Unconfigured(
            solo.clone(),
            vec!["sections".into()]
        ))
    );
    assert!(controls.log().is_empty());
    assert_eq!(
        supervisor.activator().status(&solo),
        Some(MicroState::Unconfigured(vec!["sections".into()]))
    );
}

#[tokio::test]
async fn reconfiguring_closes_the_micro_and_a_resolved_one_starts() {
    let controls = Controls::default();
    let host = Host::new();
    let solo = id("solo");
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let lease = supervisor.acquire(&solo, PRESENTATION).await.unwrap();
    drop(lease);
    // Reconfiguring a running micro closes it; the new resolution applies to its next start.
    supervisor
        .reconfigure(&solo, vec!["sections".into()])
        .await
        .unwrap();
    assert_eq!(controls.log(), ["init solo", "close solo"]);
    assert_eq!(
        supervisor.state(&solo),
        MicroState::Unconfigured(vec!["sections".into()])
    );
    supervisor.reconfigure(&solo, vec![]).await.unwrap();
    assert_eq!(supervisor.state(&solo), MicroState::Idle);
    supervisor.acquire(&solo, PRESENTATION).await.unwrap();
    assert_eq!(controls.count("init solo"), 2);
    supervisor.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_acquires_share_one_initialization() {
    let controls = Controls::default();
    let gate = controls.gate("solo");
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    let (first, second, third, ()) = tokio::join!(
        supervisor.acquire(&solo, PRESENTATION),
        supervisor.acquire(&solo, PRESENTATION),
        supervisor.acquire(&solo, PRESENTATION),
        async {
            controls.logged(1).await;
            gate.notify_one();
        }
    );
    let leases = [first.unwrap(), second.unwrap(), third.unwrap()];
    assert_eq!(controls.log(), ["init solo"]);
    let incarnation = supervisor.instance(&solo).unwrap();
    assert!(leases.iter().all(|lease| lease.owner == incarnation));
}

#[tokio::test]
async fn dropping_the_last_lease_closes_the_micro_exactly_once() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    driven(&supervisor, async {
        let first = supervisor.acquire(&solo, PRESENTATION).await.unwrap();
        let second = supervisor.acquire(&solo, PRESENTATION).await.unwrap();
        let incarnation = first.owner.clone();
        drop(first);
        // One lease still retains it: give the driver every chance to close it wrongly.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(supervisor.state(&solo), MicroState::Active);
        drop(second);
        settle(supervisor.changes(), || {
            supervisor.state(&solo) == MicroState::Idle
        })
        .await;
        assert_eq!(host.lifecycle(&incarnation), Lifecycle::Closed);
    })
    .await;
    assert_eq!(controls.log(), ["init solo", "close solo"]);
    assert_eq!(controls.drops(), ["drop solo while Closing"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn an_eager_root_survives_lease_churn() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [eager(controls.micro("root"))]);
    let root = id("root");
    assert!(supervisor.reconcile().await.is_empty());
    driven(&supervisor, async {
        for _ in 0..3 {
            drop(supervisor.acquire(&root, PRESENTATION).await.unwrap());
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
    })
    .await;
    assert_eq!(supervisor.state(&root), MicroState::Active);
    assert_eq!(controls.log(), ["init root"]);
}

#[tokio::test]
async fn an_eager_micro_configured_disabled_is_never_started_until_enabled() {
    let controls = Controls::default();
    let host = Host::new();
    let mut root = eager(controls.micro("root"));
    root.enabled = false;
    let supervisor = Supervisor::new(host.clone(), [root]);
    let root = id("root");
    assert_eq!(supervisor.state(&root), MicroState::Disabled);
    assert!(supervisor.reconcile().await.is_empty());
    assert_eq!(supervisor.state(&root), MicroState::Disabled);
    assert!(controls.log().is_empty());
    supervisor.enable(&root);
    assert_eq!(supervisor.state(&root), MicroState::Idle);
}

#[tokio::test]
async fn a_lease_keeps_a_provider_a_binding_would_release() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            // Eager, so the consumer is a root: a non-eager micro nothing leases is not retained.
            eager(requires(
                controls.micro("consumer"),
                "presentation",
                "provider",
            )),
        ],
    );
    let (provider, consumer) = (id("provider"), id("consumer"));
    driven(&supervisor, async {
        supervisor.start(&consumer).await.unwrap();
        let lease = supervisor.acquire(&provider, PRESENTATION).await.unwrap();
        // The consumer's binding is gone, but the lease still retains the provider.
        supervisor.disable(&consumer).await.unwrap();
        assert_eq!(supervisor.state(&provider), MicroState::Active);
        drop(lease);
        settle(supervisor.changes(), || {
            supervisor.state(&provider) == MicroState::Idle
        })
        .await;
    })
    .await;
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_lease_dropped_while_a_consumer_binds_does_not_close_the_provider() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            // Eager, so the consumer is a root: a non-eager micro nothing leases is not retained.
            eager(requires(
                controls.micro("consumer"),
                "presentation",
                "provider",
            )),
        ],
    );
    let (provider, consumer) = (id("provider"), id("consumer"));
    driven(&supervisor, async {
        supervisor.start(&consumer).await.unwrap();
        drop(supervisor.acquire(&provider, PRESENTATION).await.unwrap());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(supervisor.state(&provider), MicroState::Active);
    })
    .await;
    supervisor.disable(&consumer).await.unwrap();
    assert_eq!(supervisor.state(&provider), MicroState::Idle);
}

/// The supervisor records a close when it begins (mirror and tick), not only when it ends, so
/// an activator's status and change receiver see the provider leave `Active` while its guest
/// close is still parked.
#[tokio::test]
async fn a_closing_micro_is_recorded_before_its_guest_close_returns() {
    let controls = Controls::default();
    let close_gate = controls.close_gate("solo");
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let (solo, activator) = (id("solo"), supervisor.activator());
    driven(&supervisor, async {
        drop(supervisor.acquire(&solo, PRESENTATION).await.unwrap());
        settle(activator.changes(), || {
            activator.status(&solo) == Some(MicroState::Closing)
        })
        .await;
        close_gate.notify_one();
        settle(activator.changes(), || {
            activator.status(&solo) == Some(MicroState::Idle)
        })
        .await;
    })
    .await;
    assert_eq!(controls.log(), ["init solo", "close solo"]);
}

#[tokio::test]
async fn acquiring_during_closing_waits_for_a_fresh_incarnation() {
    let controls = Controls::default();
    let close_gate = controls.close_gate("solo");
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    driven(&supervisor, async {
        let first = supervisor.acquire(&solo, PRESENTATION).await.unwrap();
        let old = first.owner.clone();
        // The last lease drops; the driver parks inside the guest's close.
        drop(first);
        settle(supervisor.changes(), || {
            supervisor.state(&solo) == MicroState::Closing
        })
        .await;
        let (lease, ()) = tokio::join!(supervisor.acquire(&solo, PRESENTATION), async {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                controls.count("init solo"),
                1,
                "demand entered a closing incarnation"
            );
            close_gate.notify_one();
        });
        let lease = lease.unwrap();
        assert_ne!(lease.owner, old);
        assert_eq!(host.lifecycle(&old), Lifecycle::Closed);
        assert_eq!(controls.count("init solo"), 2);
    })
    .await;
}

#[tokio::test]
async fn demand_does_not_retry_a_faulted_micro() {
    let controls = Controls::default();
    controls.0.borrow_mut().fail_init.insert("solo".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    let fault = StartError::Faulted("solo refused".to_owned());
    assert_eq!(
        supervisor.acquire(&solo, PRESENTATION).await.err(),
        Some(fault.clone())
    );
    assert_eq!(
        supervisor.acquire(&solo, PRESENTATION).await.err(),
        Some(fault)
    );
    assert_eq!(controls.log(), ["init solo"]);
    controls.0.borrow_mut().fail_init.clear();
    supervisor.retry(&solo);
    assert!(supervisor.acquire(&solo, PRESENTATION).await.is_ok());
    assert_eq!(controls.log(), ["init solo", "init solo"]);
}

#[tokio::test]
async fn acquiring_an_unpublished_name_fails_and_leaves_the_incarnation_up() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    let held = supervisor.acquire(&solo, PRESENTATION).await.unwrap();
    let missing = supervisor.acquire(&solo, "nonexistent").await;
    assert_eq!(
        missing.err(),
        Some(StartError::Unpublished {
            provider: solo.clone(),
            publication: "nonexistent".to_owned(),
        })
    );
    assert_eq!(supervisor.state(&solo), MicroState::Active);
    assert_eq!(held.owner, supervisor.instance(&solo).unwrap());
    // The failed demand took no lease: only `held` retains it.
    drop(held);
    driven(
        &supervisor,
        settle(supervisor.changes(), || {
            supervisor.state(&solo) == MicroState::Idle
        }),
    )
    .await;
    assert_eq!(controls.count("init solo"), 1);
}

#[tokio::test]
async fn an_acquire_resolves_only_after_initialization_returns() {
    let controls = Controls::default();
    let gate = controls.gate("solo");
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    let (lease, ()) = tokio::join!(supervisor.acquire(&solo, PRESENTATION), async {
        controls.logged(1).await;
        // Mid-initialization the publication is staged: nothing can lease it.
        assert_eq!(supervisor.state(&solo), MicroState::Initializing);
        assert!(!matches!(
            supervisor.inner.borrow().nodes[&solo].state,
            NodeState::Active { .. }
        ));
        gate.notify_one();
    });
    assert_eq!(lease.unwrap().owner, supervisor.instance(&solo).unwrap());
}

#[tokio::test]
async fn publications_are_dropped_before_the_incarnation_is_torn_down() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    drop(supervisor.acquire(&solo, PRESENTATION).await.unwrap());
    supervisor.shutdown().await.unwrap();
    // Closing, not Closed: revocation precedes removal of the incarnation's scopes.
    assert_eq!(controls.log(), ["init solo", "close solo"]);
    assert_eq!(controls.drops(), ["drop solo while Closing"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_shared_provider_stays_live_while_any_consumer_binds_it() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            // Eager, so each consumer is a root: a non-eager micro nothing leases is not retained.
            eager(requires(
                controls.micro("first"),
                "presentation",
                "provider",
            )),
            eager(requires(
                controls.micro("second"),
                "presentation",
                "provider",
            )),
        ],
    );
    supervisor.start(&id("first")).await.unwrap();
    supervisor.start(&id("second")).await.unwrap();
    let provider = supervisor.instance(&id("provider")).unwrap();
    assert_eq!(
        controls.log(),
        ["init provider", "init first", "init second"]
    );

    supervisor.disable(&id("first")).await.unwrap();
    assert_eq!(supervisor.state(&id("provider")), MicroState::Active);
    assert!(host.is_bound(&provider));

    supervisor.disable(&id("second")).await.unwrap();
    assert_eq!(supervisor.state(&id("provider")), MicroState::Idle);
    assert!(!host.is_bound(&provider));
    assert_eq!(host.lifecycle(&provider), Lifecycle::Closed);
    assert_quiescent(&host);
}

#[tokio::test]
async fn shutdown_closes_dependents_while_their_providers_are_live() {
    let controls = Controls::default();
    let host = Host::new();
    // Names sort providers first, so shutdown must reorder rather than follow map order.
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("a-base"),
            requires(controls.micro("b-middle"), "presentation", "a-base"),
            eager(requires(
                controls.micro("c-top"),
                "presentation",
                "b-middle",
            )),
            eager(controls.micro("d-unrelated")),
        ],
    );
    assert!(supervisor.reconcile().await.is_empty());
    let instances = ["a-base", "b-middle", "c-top", "d-unrelated"]
        .map(|identity| supervisor.instance(&id(identity)).unwrap());
    supervisor.shutdown().await.unwrap();
    assert_eq!(
        controls.log(),
        [
            "init a-base",
            "init b-middle",
            "init c-top",
            "init d-unrelated",
            "close c-top",
            "close b-middle",
            "close a-base",
            "close d-unrelated",
        ]
    );
    for instance in &instances {
        assert_eq!(host.lifecycle(instance), Lifecycle::Closed);
    }
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_close_failure_is_surfaced_after_teardown_completes() {
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .fail_close
        .insert("consumer".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    let consumer = supervisor.instance(&id("consumer")).unwrap();
    let provider = supervisor.instance(&id("provider")).unwrap();

    let error = supervisor.disable(&id("consumer")).await.unwrap_err();
    assert_eq!(
        error,
        CloseError(BTreeMap::from([(
            id("consumer"),
            "consumer close failed".to_owned()
        )]))
    );
    // The failure is recorded, not swallowed, and teardown still ran for both.
    assert_eq!(
        supervisor.state(&id("consumer")),
        MicroState::Faulted("consumer close failed".to_owned())
    );
    assert_eq!(host.lifecycle(&consumer), Lifecycle::Closed);
    assert_eq!(host.lifecycle(&provider), Lifecycle::Closed);
    assert_eq!(supervisor.state(&id("provider")), MicroState::Idle);
    assert_quiescent(&host);

    // A fault is not retried by demand, only by an explicit retry.
    assert_eq!(
        supervisor.start(&id("consumer")).await,
        Err(StartError::Faulted("consumer close failed".to_owned()))
    );
    supervisor.retry(&id("consumer"));
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(supervisor.state(&id("consumer")), MicroState::Active);
}

#[tokio::test]
async fn concurrent_closes_drive_one_root_close() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    supervisor.start(&id("solo")).await.unwrap();
    let solo = id("solo");
    let (first, second) = tokio::join!(supervisor.disable(&solo), supervisor.disable(&solo));
    assert_eq!((first, second), (Ok(()), Ok(())));
    assert_eq!(controls.log(), ["init solo", "close solo"]);
    assert_eq!(supervisor.state(&id("solo")), MicroState::Disabled);
    // Closing an already closed micro is deterministic and does nothing further.
    supervisor.disable(&id("solo")).await.unwrap();
    assert_eq!(controls.log(), ["init solo", "close solo"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_failed_provider_blocks_its_consumer_and_leaves_nothing_live() {
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .fail_init
        .insert("provider".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    let failure = StartError::Unavailable {
        binding: "presentation".to_owned(),
        cause: Box::new(StartError::Faulted("provider refused".to_owned())),
    };
    assert_eq!(
        supervisor.start(&id("consumer")).await,
        Err(failure.clone())
    );
    assert_eq!(
        supervisor.state(&id("consumer")),
        MicroState::Blocked(vec!["presentation".to_owned()])
    );
    assert_eq!(
        supervisor.state(&id("provider")),
        MicroState::Faulted("provider refused".to_owned())
    );
    assert_quiescent(&host);

    // Demand does not re-run a faulted initialization.
    assert_eq!(supervisor.start(&id("consumer")).await, Err(failure));
    assert_eq!(controls.log(), ["init provider"]);

    controls.0.borrow_mut().fail_init.clear();
    supervisor.retry(&id("provider"));
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(
        controls.log(),
        ["init provider", "init provider", "init consumer"]
    );
}

impl Controls {
    fn bound(&self, micro: &str) -> Vec<String> {
        self.0.borrow().bound[micro].clone()
    }
}

#[tokio::test]
async fn an_optional_provider_that_fails_does_not_block_its_consumer() {
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .fail_init
        .insert("provider".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            optionally_requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(supervisor.state(&id("consumer")), MicroState::Active);
    // The faulted supplier is its own business, and the consumer was handed nothing for it.
    assert_eq!(
        supervisor.state(&id("provider")),
        MicroState::Faulted("provider refused".to_owned())
    );
    assert!(controls.bound("consumer").is_empty());
    supervisor.shutdown().await.unwrap();
    assert_quiescent(&host);
}

#[tokio::test]
async fn an_optional_provider_that_is_disabled_does_not_block_its_consumer() {
    let controls = Controls::default();
    let mut provider = controls.micro("provider");
    provider.enabled = false;
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            provider,
            optionally_requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(supervisor.state(&id("provider")), MicroState::Disabled);
    assert!(controls.bound("consumer").is_empty());
    assert_eq!(controls.log(), ["init consumer"]);
}

#[tokio::test]
async fn an_optional_provider_without_the_publication_is_released_and_not_bound() {
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .withhold
        .insert("provider".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            optionally_requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(supervisor.state(&id("consumer")), MicroState::Active);
    // It was started for this consumer and nothing retains it once the consumer is up, so it
    // is closed again.
    assert_eq!(supervisor.state(&id("provider")), MicroState::Idle);
    assert!(controls.bound("consumer").is_empty());
    assert_eq!(
        controls.log(),
        ["init provider", "init consumer", "close provider"]
    );
    supervisor.shutdown().await.unwrap();
    assert_quiescent(&host);
}

#[tokio::test]
async fn an_optional_provider_that_is_live_is_bound_and_a_required_failure_still_blocks() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            optionally_requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(controls.bound("consumer"), ["presentation"]);
    // The consumer retains the provider it bound: closing the consumer is what frees it.
    supervisor.shutdown().await.unwrap();
    assert_eq!(
        controls.log(),
        [
            "init provider",
            "init consumer",
            "close consumer",
            "close provider"
        ]
    );

    // An optional requirement beside a required one does not soften the required one.
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .fail_init
        .insert("needed".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("needed"),
            controls.micro("nice"),
            optionally_requires(
                requires(controls.micro("consumer"), "needed", "needed"),
                "nice",
                "nice",
            ),
        ],
    );
    assert_eq!(
        supervisor.start(&id("consumer")).await,
        Err(StartError::Unavailable {
            binding: "needed".to_owned(),
            cause: Box::new(StartError::Faulted("needed refused".to_owned())),
        })
    );
    assert_eq!(
        supervisor.state(&id("consumer")),
        MicroState::Blocked(vec!["needed".to_owned()])
    );
}

/// `consumer` requires `binding`, which no installed micro supplies.
fn requiring_unsupplied(
    mut micro: ConfiguredMicro<Provision>,
    binding: &str,
    necessity: Necessity,
) -> ConfiguredMicro<Provision> {
    micro.requirements.insert(
        binding.to_owned(),
        Requirement {
            provider: None,
            publication: PRESENTATION.to_owned(),
            necessity,
        },
    );
    micro
}

#[tokio::test]
async fn a_required_requirement_nothing_supplies_blocks_its_consumer_without_a_panic() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("other"),
            requiring_unsupplied(
                requires(controls.micro("consumer"), "other", "other"),
                "shell",
                Necessity::Required,
            ),
        ],
    );
    assert_eq!(
        supervisor.start(&id("consumer")).await,
        Err(StartError::Unavailable {
            binding: "shell".to_owned(),
            cause: Box::new(StartError::Unsupplied),
        })
    );
    assert_eq!(
        supervisor.state(&id("consumer")),
        MicroState::Blocked(vec!["shell".to_owned()])
    );
    // The supplied requirement started its provider first and releases it again.
    assert_eq!(supervisor.state(&id("other")), MicroState::Idle);
    assert_quiescent(&host);
}

#[tokio::test]
async fn an_optional_requirement_nothing_supplies_is_left_unbound() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [requiring_unsupplied(
            controls.micro("consumer"),
            "shell",
            Necessity::Optional,
        )],
    );
    supervisor.start(&id("consumer")).await.unwrap();
    assert_eq!(supervisor.state(&id("consumer")), MicroState::Active);
    assert!(controls.bound("consumer").is_empty());
    supervisor.shutdown().await.unwrap();
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_provider_without_the_required_publication_is_unavailable() {
    let controls = Controls::default();
    controls
        .0
        .borrow_mut()
        .withhold
        .insert("provider".to_owned());
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    assert_eq!(
        supervisor.start(&id("consumer")).await,
        Err(StartError::Unavailable {
            binding: "presentation".to_owned(),
            cause: Box::new(StartError::Unpublished {
                provider: id("provider"),
                publication: PRESENTATION.to_owned(),
            }),
        })
    );
    // The provider was started only for this consumer, so it is released again.
    assert_eq!(supervisor.state(&id("provider")), MicroState::Idle);
    assert_quiescent(&host);
}

#[tokio::test]
async fn disabling_a_pending_initialization_cancels_it_without_exposure() {
    let controls = Controls::default();
    let gate = controls.gate("consumer");
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    let consumer_id = id("consumer");
    let (started, ()) = tokio::join!(supervisor.start(&consumer_id), async {
        controls.logged(2).await;
        // Mid-initialization: nothing the consumer would provide is observable.
        assert_eq!(supervisor.state(&id("consumer")), MicroState::Initializing);
        assert!(!matches!(
            supervisor.inner.borrow().nodes[&id("consumer")].state,
            NodeState::Active { .. }
        ));
        let consumer = supervisor.instance(&id("consumer")).unwrap();
        assert_eq!(host.lifecycle(&consumer), Lifecycle::Initializing);
        supervisor.disable(&id("consumer")).await.unwrap();
        assert_eq!(host.lifecycle(&consumer), Lifecycle::Closed);
    });
    assert_eq!(started, Err(StartError::Access(AccessError::Revoked)));
    assert_eq!(supervisor.state(&id("consumer")), MicroState::Disabled);
    // The cancelled consumer's binding is gone, so its lazy provider is released.
    assert_eq!(supervisor.state(&id("provider")), MicroState::Idle);
    assert_eq!(
        controls.log(),
        ["init provider", "init consumer", "close provider"]
    );
    assert_quiescent(&host);
    drop(gate);
}

#[tokio::test]
async fn requirement_cycles_are_rejected_before_anything_initializes() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            requires(controls.micro("a"), "presentation", "b"),
            requires(controls.micro("b"), "presentation", "a"),
        ],
    );
    assert_eq!(
        supervisor.start(&id("a")).await,
        Err(StartError::Cycle(id("a")))
    );
    assert_eq!(supervisor.state(&id("a")), MicroState::Idle);
    assert_eq!(supervisor.state(&id("b")), MicroState::Idle);
    assert!(controls.log().is_empty());
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_stale_incarnation_cannot_affect_its_replacement() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    supervisor.start(&id("solo")).await.unwrap();
    let stale = supervisor.instance(&id("solo")).unwrap();
    supervisor.disable(&id("solo")).await.unwrap();
    supervisor.enable(&id("solo"));
    supervisor.start(&id("solo")).await.unwrap();
    let replacement = supervisor.instance(&id("solo")).unwrap();
    assert_ne!(stale, replacement);

    host.close_instance(&stale).unwrap();
    assert!(!host.begin_close(&stale).unwrap());
    assert_eq!(host.lifecycle(&replacement), Lifecycle::Active);
    assert_eq!(supervisor.state(&id("solo")), MicroState::Active);
}

#[tokio::test]
async fn an_incarnation_ended_outside_supervision_is_a_fault() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    supervisor.start(&id("solo")).await.unwrap();
    host.close_instance(&supervisor.instance(&id("solo")).unwrap())
        .unwrap();
    let fault = "incarnation ended outside supervision".to_owned();
    assert_eq!(
        supervisor.state(&id("solo")),
        MicroState::Faulted(fault.clone())
    );
    assert_eq!(
        supervisor.start(&id("solo")).await,
        Err(StartError::Faulted(fault))
    );
}

// A runtime that closes its own incarnation (a guest trap) says why first, and the supervisor
// reports that cause as the micro's fault rather than the generic one.
#[tokio::test]
async fn a_runtime_recorded_cause_is_the_fault_of_an_incarnation_it_closed() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    supervisor.start(&id("solo")).await.unwrap();
    let instance = supervisor.instance(&id("solo")).unwrap();
    host.record_fault(
        &instance,
        "guest trapped in presentation.mount: boom".into(),
    );
    // The first cause stands.
    host.record_fault(&instance, "a later, derived failure".into());
    host.close_instance(&instance).unwrap();
    assert_eq!(
        supervisor.state(&id("solo")),
        MicroState::Faulted("guest trapped in presentation.mount: boom".into())
    );
}

// Releasing a micro whose runtime closed it (its section was withdrawn with the surface) closes it
// from the supervisor's side; the recorded cause must survive that, or the fault is only visible
// until the micro is let go.
#[tokio::test]
async fn closing_an_incarnation_its_runtime_closed_keeps_its_cause_as_the_fault() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    supervisor.start(&id("solo")).await.unwrap();
    let instance = supervisor.instance(&id("solo")).unwrap();
    host.record_fault(
        &instance,
        "guest trapped in presentation.dispatch: boom".into(),
    );
    host.close_instance(&instance).unwrap();
    supervisor.close(id("solo")).await.unwrap();
    assert_eq!(
        supervisor.state(&id("solo")),
        MicroState::Faulted("guest trapped in presentation.dispatch: boom".into())
    );
}

#[tokio::test]
async fn a_failed_demand_that_started_the_micro_lets_it_idle_close() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    driven(&supervisor, async {
        assert!(supervisor.acquire(&solo, "absent").await.is_err());
        settle(supervisor.changes(), || {
            supervisor.state(&solo) == MicroState::Idle
        })
        .await;
    })
    .await;
    assert_eq!(controls.log(), ["init solo", "close solo"]);
}

#[tokio::test]
async fn an_activator_is_served_by_the_driver_and_status_never_activates() {
    fn send_and_sync<T: Send + Sync>() {}
    send_and_sync::<Activator<u32>>();
    send_and_sync::<Lease<u32>>();

    let controls = Controls::default();
    let gate = controls.gate("solo");
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let (solo, activator) = (id("solo"), supervisor.activator());
    assert_eq!(activator.status(&solo), Some(MicroState::Idle));
    assert_eq!(activator.status(&id("nobody")), None);
    assert!(controls.log().is_empty());
    driven(&supervisor, async {
        let (lease, ()) = tokio::join!(activator.acquire(&solo, PRESENTATION), async {
            controls.logged(1).await;
            assert_eq!(activator.status(&solo), Some(MicroState::Initializing));
            gate.notify_one();
        });
        let lease = lease.unwrap();
        assert_eq!(activator.status(&solo), Some(MicroState::Active));
        assert_eq!(lease.owner, supervisor.instance(&solo).unwrap());
        drop(lease);
        settle(activator.changes(), || {
            activator.status(&solo) == Some(MicroState::Idle)
        })
        .await;
    })
    .await;
    assert_eq!(controls.log(), ["init solo", "close solo"]);
}

#[tokio::test]
#[should_panic(expected = "driver ended while a request was outstanding")]
async fn dropping_a_driver_with_queued_requests_fails_them_instead_of_hanging() {
    let controls = Controls::default();
    let supervisor = Supervisor::new(Host::new(), [controls.micro("solo")]);
    let (solo, activator) = (id("solo"), supervisor.activator());
    let served = ServedRequests {
        receiver: supervisor.served.borrow_mut().take(),
        home: &supervisor.served,
    };
    let acquire = activator.acquire(&solo, PRESENTATION);
    futures::pin_mut!(acquire);
    // The first poll queues the request; nothing serves it.
    assert!(futures::poll!(acquire.as_mut()).is_pending());
    drop(served);
    // The channel is handed back for a later driver, empty, and the requester is released.
    assert!(supervisor.served.borrow().is_some());
    acquire.await.unwrap();
}

#[tokio::test]
async fn recorded_state_changes_tick_the_change_receiver() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    let solo = id("solo");
    let mut changes = supervisor.changes();
    changes.mark_unchanged();
    supervisor.disable(&solo).await.unwrap();
    assert!(changes.has_changed().unwrap());
    changes.mark_unchanged();
    supervisor.enable(&solo);
    assert!(changes.has_changed().unwrap());
    assert_eq!(supervisor.state(&solo), MicroState::Idle);
}

/// Wait until every micro in `names` is `Idle`.
async fn all_idle(supervisor: &Supervisor<Provision>, names: &[&str]) {
    settle(supervisor.changes(), || {
        names
            .iter()
            .all(|name| supervisor.state(&id(name)) == MicroState::Idle)
    })
    .await;
}

fn assert_no_pending(supervisor: &Supervisor<Provision>, names: &[&str]) {
    for name in names {
        assert!(
            !matches!(
                supervisor.state(&id(name)),
                MicroState::Initializing | MicroState::Closing
            ),
            "{name} is stuck"
        );
    }
    assert!(supervisor.inner.borrow().waits.is_empty());
}

#[tokio::test]
async fn incarnations_retaining_each_other_close_together_once_no_root_reaches_them() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("a"), controls.micro("b")]);
    let (a, b) = (id("a"), id("b"));
    driven(&supervisor, async {
        let from_a = supervisor.acquire(&a, PRESENTATION).await.unwrap();
        let from_b = supervisor.acquire(&b, PRESENTATION).await.unwrap();
        controls.retain("a", "b").await;
        controls.retain("b", "a").await;

        // An external lease on either one reaches both through the cycle.
        drop(from_b);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(supervisor.state(&a), MicroState::Active);
        assert_eq!(supervisor.state(&b), MicroState::Active);
        let again = supervisor.acquire(&b, PRESENTATION).await.unwrap();
        drop(from_a);
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(supervisor.state(&a), MicroState::Active);
        assert_eq!(supervisor.state(&b), MicroState::Active);

        // The last external lease drops: nothing reaches the pair, so it closes as a group.
        drop(again);
        all_idle(&supervisor, &["a", "b"]).await;
    })
    .await;
    assert_eq!(controls.count("close a"), 1);
    assert_eq!(controls.count("close b"), 1);
    assert_no_pending(&supervisor, &["a", "b"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_three_member_cycle_closes_as_a_group_and_a_member_may_find_its_peer_revoked() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("a"),
            controls.micro("b"),
            controls.micro("c"),
        ],
    );
    let (a, b, c) = (id("a"), id("b"), id("c"));
    let hold_a = controls.close_gate("a");
    driven(&supervisor, async {
        let from_a = supervisor.acquire(&a, PRESENTATION).await.unwrap();
        let from_b = supervisor.acquire(&b, PRESENTATION).await.unwrap();
        let from_c = supervisor.acquire(&c, PRESENTATION).await.unwrap();
        controls.retain("a", "b").await;
        controls.retain("b", "c").await;
        controls.retain("c", "a").await;
        let closing = supervisor.changes();
        drop((from_a, from_b, from_c));
        // Every member begins closing while `a`'s guest close is parked...
        settle(closing, || {
            [&a, &b, &c]
                .iter()
                .all(|member| supervisor.state(member) != MicroState::Active)
        })
        .await;
        // ...so `b` and `c` finish first and `a`'s close finds its peer already gone.
        settle(supervisor.changes(), || {
            supervisor.state(&b) == MicroState::Idle && supervisor.state(&c) == MicroState::Idle
        })
        .await;
        assert_eq!(supervisor.state(&a), MicroState::Closing);
        hold_a.notify_one();
        all_idle(&supervisor, &["a", "b", "c"]).await;
    })
    .await;
    for member in ["a", "b", "c"] {
        assert_eq!(controls.count(&format!("close {member}")), 1, "{member}");
    }
    assert!(
        controls.log().contains(&"a saw b Closed".to_owned()),
        "{:?}",
        controls.log()
    );
    assert_no_pending(&supervisor, &["a", "b", "c"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn an_activation_cycle_fails_the_closing_demand_and_leaves_nothing_pending() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("a"), controls.micro("b")]);
    let (a, b) = (id("a"), id("b"));
    controls.demands("a", &["b"]);
    controls.demands("b", &["a"]);
    driven(&supervisor, async {
        // `a`'s initialize demands `b`, whose initialize demands `a` back: that demand would
        // wait on `a`'s own staged outcome, so it fails, and `b` carries on without it.
        drop(supervisor.acquire(&a, PRESENTATION).await.unwrap());
        assert_eq!(
            controls.log()[..4],
            [
                "init a",
                "init b",
                "b demanded a: requirement cycle through a",
                "a demanded b: ok"
            ]
        );
        assert_eq!(supervisor.state(&b), MicroState::Active);
        assert_no_pending(&supervisor, &["a", "b"]);
        // Nothing reaches `a` any more, and its close lets go of `b`.
        all_idle(&supervisor, &["a", "b"]).await;

        // Without the cycle, `b` starts and is demanded like any micro.
        controls.demands("a", &[]);
        controls.demands("b", &[]);
        drop(supervisor.acquire(&b, PRESENTATION).await.unwrap());
        all_idle(&supervisor, &["a", "b"]).await;
    })
    .await;
    assert_eq!(controls.count("init b"), 2);
    assert_no_pending(&supervisor, &["a", "b"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn demanding_itself_while_initializing_fails_with_a_cycle() {
    let controls = Controls::default();
    let host = Host::new();
    let supervisor = Supervisor::new(host.clone(), [controls.micro("solo")]);
    controls.demands("solo", &["solo"]);
    driven(&supervisor, async {
        drop(supervisor.acquire(&id("solo"), PRESENTATION).await.unwrap());
        all_idle(&supervisor, &["solo"]).await;
    })
    .await;
    assert_eq!(
        controls.log()[1],
        "solo demanded solo: requirement cycle through solo"
    );
    assert_no_pending(&supervisor, &["solo"]);
    assert_quiescent(&host);
}

#[tokio::test]
async fn a_provider_demanding_its_starting_consumer_fails_the_demand() {
    let controls = Controls::default();
    let host = Host::new();
    // `consumer` is blocked on its configured provider, whose initialize demands `consumer`.
    let supervisor = Supervisor::new(
        host.clone(),
        [
            controls.micro("provider"),
            requires(controls.micro("consumer"), "presentation", "provider"),
        ],
    );
    controls.demands("provider", &["consumer"]);
    driven(&supervisor, async {
        drop(
            supervisor
                .acquire(&id("consumer"), PRESENTATION)
                .await
                .unwrap(),
        );
        all_idle(&supervisor, &["consumer", "provider"]).await;
    })
    .await;
    assert_eq!(
        controls.log()[..3],
        [
            "init provider",
            "provider demanded consumer: requirement cycle through consumer",
            "init consumer"
        ]
    );
    assert_no_pending(&supervisor, &["consumer", "provider"]);
    assert_quiescent(&host);
}
