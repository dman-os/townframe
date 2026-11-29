//! The simulated network of a world: a table of [`Link`]s, one per pair of nodes, and the fault
//! plan that perturbs them.
//!
//! A link is made on first use and is the same link every time two nodes ask for it, so the byte
//! stream and the RPC between a pair always see one state. The links' draws are streams of the
//! seed named for the pair, so which pairs a scenario happens to connect first shifts nothing.
//!
//! # The fault plan
//!
//! Faults are scheduled, not sprinkled at call sites: [`FaultPlan::draw`] makes the whole list of
//! timed faults from the seed before the run starts, [`SimNet::run`] applies them at their
//! virtual times, and each applied fault is in the trace. A plan is a list, so a failing run's
//! plan can be shrunk by dropping entries. How hostile a seed's network is ([`Hostility`]) is
//! itself drawn from the seed: some seeds run calm, some rough.
//!
//! A scenario that wants to judge liveness calls [`SimNet::quiesce`]: every link is healed and
//! faults that would partition are held back until [`SimNet::resume`]. Latency spikes and
//! duplication stay on, because convergence is meant to hold under them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rand_chacha::rand_core::RngCore as _;
use tokio::task::JoinHandle;

use crate::link::Dir;
use crate::link::Link;
use crate::link::Pipe;
use crate::link::Profile;
use crate::seed::Streams;
use crate::trace::Recorder;

/// How rough a seed's network is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hostility {
    /// Latency only: no spikes, no duplicates, no faults.
    Calm,
    /// Occasional spikes and duplicates, and a few partitions and dropped connections.
    Rough,
    /// Frequent spikes and duplicates, and many partitions and dropped connections.
    Hostile,
}

impl Hostility {
    /// A quarter of seeds are calm, half rough, a quarter hostile.
    pub fn of(streams: &Streams) -> Self {
        match streams.fork("hostility").word() % 4 {
            0 => Self::Calm,
            1 | 2 => Self::Rough,
            _ => Self::Hostile,
        }
    }

    /// The link profile of this hostility over `calm`'s latency.
    pub fn profile(self, calm: Profile) -> Profile {
        match self {
            Self::Calm => calm,
            Self::Rough => Profile {
                spike_per_mille: 20,
                spike: Duration::from_millis(100),
                dup_per_mille: 20,
                ..calm
            },
            Self::Hostile => Profile {
                spike_per_mille: 100,
                spike: Duration::from_millis(500),
                dup_per_mille: 100,
                ..calm
            },
        }
    }

    /// How many fault episodes a pair of nodes has per run, at most.
    fn episodes(self) -> u64 {
        match self {
            Self::Calm => 0,
            Self::Rough => 3,
            Self::Hostile => 8,
        }
    }
}

/// One thing that happens to a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Both directions down; connections over the link are dead for good.
    Cut,
    /// One direction down (that of the first node of the entry to the second, or back): traffic
    /// that way stalls.
    CutDir(Dir),
    /// The link comes back up, both ways.
    Heal,
    /// One live connection ends (the `pick`-th, modulo how many there are); the link stays up.
    Disconnect { pick: u64 },
}

/// A fault applied to the link of `a` and `b` at `at` into the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timed {
    pub at: Duration,
    pub a: Arc<str>,
    pub b: Arc<str>,
    pub fault: Fault,
}

/// The faults of a run, in time order.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FaultPlan(pub Vec<Timed>);

impl FaultPlan {
    /// Every episode of every pair of `nodes` within `horizon`: a cut, an asymmetric cut or a
    /// single dropped connection, each cut healed after its own span (up to `longest`).
    pub fn draw(
        streams: &Streams,
        nodes: &[Arc<str>],
        horizon: Duration,
        longest: Duration,
        hostility: Hostility,
    ) -> Self {
        let mut faults = Vec::new();
        for (index, a) in nodes.iter().enumerate() {
            for b in &nodes[index + 1..] {
                let mut rng = streams
                    .fork("plan")
                    .fork(a.as_bytes())
                    .fork(b.as_bytes())
                    .rng();
                let episodes = rng.next_u64() % (hostility.episodes() + 1);
                for _ in 0..episodes {
                    let at = Duration::from_millis(
                        rng.next_u64()
                            % u64::try_from(horizon.as_millis())
                                .expect("a horizon")
                                .max(1),
                    );
                    let span = Duration::from_millis(
                        50 + rng.next_u64()
                            % u64::try_from(longest.as_millis()).expect("a span").max(1),
                    );
                    let fault = match rng.next_u64() % 4 {
                        0 => Fault::Cut,
                        1 => Fault::CutDir(Dir::Forward),
                        2 => Fault::CutDir(Dir::Back),
                        _ => Fault::Disconnect {
                            pick: rng.next_u64(),
                        },
                    };
                    let timed = |at, fault| Timed {
                        at,
                        a: Arc::clone(a),
                        b: Arc::clone(b),
                        fault,
                    };
                    faults.push(timed(at, fault));
                    if !matches!(fault, Fault::Disconnect { .. }) {
                        faults.push(timed(at + span, Fault::Heal));
                    }
                }
            }
        }
        // stable: two faults at one instant stay in the order they were drawn
        faults.sort_by_key(|timed| timed.at);
        Self(faults)
    }
}

/// A pair of node names, the lesser first: the identity of a link.
pub type Edge = (Arc<str>, Arc<str>);

/// The links of a world.
#[derive(Clone)]
pub struct SimNet {
    shared: Arc<Shared>,
}

struct Shared {
    streams: Streams,
    trace: Recorder,
    links: Mutex<BTreeMap<Edge, Link>>,
    profile: Mutex<Profile>,
    /// While set, faults that partition are skipped (heals still apply).
    held: AtomicBool,
}

/// The path from one node to another: the link they share and which way is "to".
#[derive(Debug, Clone)]
pub struct Route {
    pub link: Link,
    /// The direction the traffic of the node this route is from travels.
    pub dir: Dir,
}

impl Route {
    /// The same path seen from the other node.
    #[must_use]
    pub fn rev(&self) -> Self {
        Self {
            link: self.link.clone(),
            dir: self.dir.rev(),
        }
    }

    /// A call from this route's node to the other's, carried over the link (see
    /// [`Link::cross`]).
    pub async fn cross<T, F: Future<Output = T>>(
        &self,
        call: impl Fn() -> F,
    ) -> Result<T, crate::link::Cut> {
        self.link.cross(self.dir, call).await
    }

    /// A byte stream over the link: the end for this route's node, then the end for the other's.
    pub fn pipe(&self) -> (Pipe, Pipe) {
        let (first, second) = self.link.pipe();
        match self.dir {
            Dir::Forward => (first, second),
            Dir::Back => (second, first),
        }
    }
}

impl SimNet {
    /// An empty network whose links get `profile` and draw from `streams`.
    pub fn new(streams: Streams, trace: Recorder, profile: Profile) -> Self {
        Self {
            shared: Arc::new(Shared {
                streams,
                trace,
                links: Mutex::default(),
                profile: Mutex::new(profile),
                held: AtomicBool::new(false),
            }),
        }
    }

    fn key(a: &str, b: &str) -> Edge {
        if a <= b {
            (a.into(), b.into())
        } else {
            (b.into(), a.into())
        }
    }

    /// The route from `from` to `to`, making their link if it is the first ask.
    pub fn route(&self, from: &str, to: &str) -> Route {
        let key = Self::key(from, to);
        let mut links = self.shared.links.lock().expect("the links lock");
        let link = links.entry(key).or_insert_with(|| {
            Link::new(
                self.shared
                    .streams
                    .fork("link")
                    .fork(from.min(to))
                    .fork(from.max(to)),
                *self.shared.profile.lock().expect("the profile lock"),
            )
        });
        Route {
            link: link.clone(),
            dir: if from <= to { Dir::Forward } else { Dir::Back },
        }
    }

    /// Every link made so far, by pair.
    pub fn links(&self) -> Vec<(Edge, Link)> {
        self.shared
            .links
            .lock()
            .expect("the links lock")
            .iter()
            .map(|(pair, link)| (pair.clone(), link.clone()))
            .collect()
    }

    /// Give every link, present and future, `profile`.
    pub fn set_profile(&self, profile: Profile) {
        *self.shared.profile.lock().expect("the profile lock") = profile;
        for (_, link) in self.links() {
            link.set_profile(profile);
        }
    }

    /// Heal every link and hold back the plan's partitions until [`resume`](Self::resume).
    pub fn quiesce(&self) {
        self.shared.held.store(true, Ordering::Relaxed);
        for (_, link) in self.links() {
            link.heal();
        }
    }

    pub fn resume(&self) {
        self.shared.held.store(false, Ordering::Relaxed);
    }

    /// Apply `plan` at its times (relative to now) on a task of its own, which ends with the
    /// returned handle.
    pub fn run(&self, plan: FaultPlan) -> RunningPlan {
        let net = self.clone();
        let began = tokio::time::Instant::now();
        let node: Arc<str> = "net".into();
        RunningPlan(tokio::spawn(async move {
            for Timed { at, a, b, fault } in plan.0 {
                tokio::time::sleep_until(began + at).await;
                let held = net.shared.held.load(Ordering::Relaxed);
                if held && fault != Fault::Heal {
                    net.shared
                        .trace
                        .record(&node, "net.skipped", &(&a, &b, fault));
                    continue;
                }
                net.shared
                    .trace
                    .record(&node, "net.fault", &(&a, &b, fault));
                let link = net.route(&a, &b).link;
                match fault {
                    Fault::Cut => link.cut(),
                    Fault::CutDir(dir) => link.cut_dir(dir),
                    Fault::Heal => link.heal(),
                    Fault::Disconnect { pick } => {
                        let hit = link.disconnect_one(pick);
                        net.shared.trace.record(&node, "net.disconnected", &hit);
                    }
                }
            }
        }))
    }
}

/// A fault plan being applied. Dropping it stops the plan; links keep the state they are in.
pub struct RunningPlan(JoinHandle<()>);

impl Drop for RunningPlan {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::link::Cut;
    use crate::link::Latency;
    use crate::world::run;

    fn calm() -> Profile {
        Latency {
            base: Duration::from_millis(2),
            jitter: Duration::from_millis(3),
        }
        .into()
    }

    fn net(world: &crate::World) -> SimNet {
        SimNet::new(world.streams.fork("net"), world.trace.clone(), calm())
    }

    /// One link per pair, whichever way it is asked for, and each node's route points its own way.
    #[test]
    fn a_pair_has_one_link_and_each_node_its_own_direction() {
        run(1, |world| async move {
            let net = net(&world);
            let (ab, ba) = (net.route("a", "b"), net.route("b", "a"));
            ab.link.cut_dir(ab.dir);
            assert!(!ba.link.is_up());
            assert_ne!(ab.dir, ba.dir);
            assert_eq!(net.links().len(), 1);
        });
    }

    /// An asymmetric cut stalls the frames that way until it heals and lets the other way flow.
    #[test]
    fn an_asymmetric_cut_stalls_one_way_and_delivers_on_heal() {
        run(2, |world| async move {
            let net = net(&world);
            let route = net.route("a", "b");
            let (a, b) = route.pipe();
            route.link.cut_dir(route.dir);
            a.send(b"to b").expect("the link is not cut outright");
            b.send(b"to a").expect("the other way flows");
            assert_eq!(a.recv().await.expect("flows"), b"to a");
            let stalled = tokio::time::timeout(Duration::from_secs(30), b.recv()).await;
            assert!(stalled.is_err(), "the frame waits for the direction");
            route.link.heal_dir(route.dir);
            assert_eq!(b.recv().await.expect("delivered after the heal"), b"to b");
            // an RPC needs both directions
            route.link.cut_dir(route.dir.rev());
            let waiting =
                tokio::time::timeout(Duration::from_secs(30), route.cross(|| async { 1 })).await;
            assert!(waiting.is_err(), "the response cannot come back");
            route.link.heal();
            assert_eq!(route.cross(|| async { 1 }).await, Ok(1));
        });
    }

    /// A connection that was over a cut link is dead for good, even if the heal comes before
    /// anything noticed.
    #[test]
    fn a_connection_does_not_survive_a_cut_that_is_healed_at_once() {
        run(3, |world| async move {
            let net = net(&world);
            let route = net.route("a", "b");
            let (a, b) = route.pipe();
            let (fresh_a, _fresh_b) = route.pipe();
            let waiting = tokio::spawn({
                let b = b.clone();
                async move { b.recv().await }
            });
            tokio::task::yield_now().await;
            route.link.cut();
            route.link.heal();
            assert_eq!(waiting.await.expect("joined"), Err(Cut));
            assert!(a.send(b"x").is_err());
            assert!(a.is_dead() && fresh_a.is_dead(), "both were over the cut");
            let (later, _) = route.pipe();
            assert!(later.send(b"x").is_ok(), "a connection made after is alive");
        });
    }

    /// With every request duplicated the far side is called twice, the caller is answered once.
    #[test]
    fn a_duplicated_request_reaches_the_far_side_twice() {
        run(4, |world| async move {
            let net = net(&world);
            net.set_profile(Profile {
                dup_per_mille: 1000,
                ..calm()
            });
            let calls = AtomicUsize::new(0);
            let answer = net
                .route("a", "b")
                .cross(|| async { calls.fetch_add(1, Ordering::Relaxed) })
                .await;
            assert_eq!(answer, Ok(0));
            assert_eq!(calls.load(Ordering::Relaxed), 2);
        });
    }

    /// A dropped connection leaves the link and the other connections up. A spike holds back the
    /// frames behind it on its connection and none on another.
    #[test]
    fn a_dropped_connection_is_one_connection_and_a_spike_keeps_order() {
        run(5, |world| async move {
            let net = net(&world);
            let route = net.route("a", "b");
            let (a1, b1) = route.pipe();
            let (a2, b2) = route.pipe();
            assert!(route.link.disconnect_one(0));
            assert!(a1.is_dead() && b1.is_dead());
            assert!(!a2.is_dead() && route.link.is_up());
            assert!(a1.send(b"x").is_err());
            net.set_profile(Profile {
                spike_per_mille: 500,
                spike: Duration::from_millis(300),
                ..calm()
            });
            for frame in 0u8..20 {
                a2.send(&[frame]).expect("up");
            }
            for frame in 0u8..20 {
                assert_eq!(b2.recv().await.expect("delivered"), [frame], "in order");
            }
            assert!(!route.link.disconnect_one(9) || b2.is_dead());
        });
    }

    /// The plan is a function of the seed, and applying it cuts, stalls and heals at its times,
    /// with each applied fault in the trace.
    #[test]
    fn a_plan_is_drawn_from_the_seed_and_applied_at_its_times() {
        let nodes: Vec<Arc<str>> = ["a", "b", "c"].map(Arc::from).to_vec();
        let draw = |seed| {
            FaultPlan::draw(
                &Streams::new(seed),
                &nodes,
                Duration::from_secs(10),
                Duration::from_secs(2),
                Hostility::Hostile,
            )
        };
        assert_eq!(draw(7), draw(7));
        assert_ne!(draw(7), draw(8));
        assert!(draw(7).0.windows(2).all(|pair| pair[0].at <= pair[1].at));
        let (_, trace) = run(6, |world| async move {
            let net = net(&world);
            let route = net.route("a", "b");
            let plan = FaultPlan(vec![
                Timed {
                    at: Duration::from_secs(1),
                    a: "a".into(),
                    b: "b".into(),
                    fault: Fault::Cut,
                },
                Timed {
                    at: Duration::from_secs(3),
                    a: "a".into(),
                    b: "b".into(),
                    fault: Fault::Heal,
                },
            ]);
            let _running = net.run(plan);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(!route.link.is_up());
            net.quiesce();
            assert!(route.link.is_up(), "quiescing heals");
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(route.link.is_up());
        });
        assert!(
            trace.0.iter().any(|event| event.site == "net.fault"),
            "{trace:?}"
        );
    }
}
