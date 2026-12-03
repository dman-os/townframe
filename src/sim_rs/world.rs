//! The world a scenario runs in, and the runtime that makes it replayable.

use std::future::Future;

use rand_chacha::rand_core::RngCore as _;

use crate::clock::VirtualClock;
use crate::seed::Streams;
use crate::trace::Recorder;
use crate::trace::Trace;

/// Everything a scenario draws on: the seed and its streams, the clocks, and the trace.
#[derive(Debug, Clone)]
pub struct World {
    pub seed: u64,
    pub streams: Streams,
    pub clock: VirtualClock,
    pub trace: Recorder,
}

impl World {
    /// The largest a node's wall clock is off by, in seconds either way.
    pub const MAX_SKEW_SECS: i64 = 5;

    /// How many seconds fast (slow, if negative) `node`'s wall clock runs, within
    /// [`MAX_SKEW_SECS`](Self::MAX_SKEW_SECS) and fixed for the run: enough to exercise
    /// timeouts, TTLs and backoff without a drift model.
    pub fn skew(&self, node: &str) -> i64 {
        let span = 2 * Self::MAX_SKEW_SECS.unsigned_abs() + 1;
        let drawn = self.streams.fork("skew").fork(node).rng().next_u64() % span;
        i64::try_from(drawn).expect("a skew is small") - Self::MAX_SKEW_SECS
    }

    /// Write the trace so far to `$SIM_TRACE_DIR/seed-<seed>-<name>.txt`, if that is set. The process
    /// panic hook ends the process, so a run that fails leaves its trace by calling this before it
    /// panics: a failing seed can then be diffed against a run that passed.
    pub fn dump_trace(&self, name: &str) {
        if let Some(dir) = std::env::var_os("SIM_TRACE_DIR") {
            dump(
                std::path::Path::new(&dir),
                self.seed,
                name,
                &self.trace.snapshot(),
            );
        }
    }
}

/// Run `scenario` to completion on a fresh `current_thread` runtime of `seed`: time is paused
/// (it jumps to the next timer whenever every task is idle), `tokio::select!` picks its branches
/// from the seed, and a panic in any spawned task fails the run instead of being left for a join
/// handle nobody awaits. Returns the scenario's value and the trace it recorded.
///
/// The scenario owns the runtime's whole lifetime: tasks it leaves running are dropped when it
/// returns.
pub fn run<T, F>(seed: u64, scenario: impl FnOnce(World) -> F) -> (T, Trace)
where
    F: Future<Output = T>,
{
    let rng_seed =
        tokio::runtime::RngSeed::from_bytes(&Streams::new(seed).fork("tokio").word().to_le_bytes());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(rng_seed)
        // the scenario's own task is polled after every task that ran, not after a batch of 61, so
        // that [`turn`] is one hop of a pipeline and not all of it
        .event_interval(1)
        .unhandled_panic(tokio::runtime::UnhandledPanic::ShutdownRuntime)
        .build()
        .expect("a current-thread runtime builds");
    runtime.block_on(async {
        let clock = VirtualClock::start();
        let world = World {
            seed,
            streams: Streams::new(seed),
            clock,
            trace: Recorder::new(clock),
        };
        let trace = world.trace.clone();
        let value = scenario(world).await;
        (value, trace.snapshot())
    })
}

/// Write `trace`, one event a line, to `<dir>/seed-<seed>-<name>.txt`.
fn dump(dir: &std::path::Path, seed: u64, name: &str, trace: &Trace) {
    let lines: String = trace
        .0
        .iter()
        .enumerate()
        .map(|(index, event)| format!("#{index} {event}\n"))
        .collect();
    std::fs::write(dir.join(format!("seed-{seed}-{name}.txt")), lines)
        .expect("the trace dump is writable");
}

/// Let every other ready task run one step before this one continues: one turn of the runtime's run
/// queue. `tokio::task::yield_now` is not that: it defers this task until the runtime has run
/// everything that could run, so a pipeline that crosses several tasks finishes in one yield. A
/// scenario that must cut an operation at a chosen point inside such a pipeline counts turns.
pub async fn turn() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        // woken at once, so it queues behind the tasks that are ready now and not behind the clock
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await;
}

/// Run `scenario` twice on `seed`, each on a fresh runtime, and panic with the first divergent
/// event (and both runs' neighbours of it) unless the two traces are equal. Returns the trace
/// hash.
pub fn assert_replays<F>(seed: u64, scenario: impl Fn(World) -> F) -> blake3::Hash
where
    F: Future<Output = ()>,
{
    let ((), first) = run(seed, &scenario);
    let ((), second) = run(seed, &scenario);
    // `SIM_TRACE_DIR=<dir>` writes both runs' traces, one event a line, to `<dir>/seed-<seed>-{first,second}.txt`
    // to diff beside a divergence
    if let Some(dir) = std::env::var_os("SIM_TRACE_DIR") {
        for (name, trace) in [("first", &first), ("second", &second)] {
            dump(std::path::Path::new(&dir), seed, name, trace);
        }
    }
    if let Some(divergence) = first.first_divergence(&second) {
        panic!(
            "seed {seed}: two runs of one seed are not one run ({} and {} events)\n{divergence}",
            first.0.len(),
            second.0.len()
        );
    }
    first.hash()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::link::Dir;
    use crate::link::Latency;
    use crate::link::Link;

    /// A scenario with timers, a seeded `select!`, a latency-jittered pipe and a cut: enough that
    /// a nondeterministic runtime, clock or stream would show in the trace.
    async fn scenario(world: World) {
        let node: Arc<str> = "n".into();
        let link = Link::new(
            world.streams.fork("link"),
            Latency {
                base: Duration::from_millis(5),
                jitter: Duration::from_millis(20),
            },
        );
        let (a, b) = link.pipe();
        for frame in 0u8..8 {
            a.send(&[frame]).expect("the link is up");
        }
        for _ in 0..8 {
            let got = b.recv().await.expect("delivered");
            world
                .trace
                .record(&node, "pipe.recv", &(got, world.clock.now()));
        }
        let (left, right) = (
            tokio::time::sleep(Duration::from_millis(1)),
            std::future::ready(()),
        );
        tokio::pin!(left);
        let which = tokio::select! {
            () = &mut left => "left",
            () = right => "right",
        };
        world.trace.record(&node, "select", &which);
        link.cut();
        world
            .trace
            .record(&node, "cut", &(a.send(b"x"), b.recv().await));
        world.trace.record(&node, "skew", &world.skew("n"));
    }

    #[test]
    fn a_seed_replays_and_different_seeds_differ() {
        let one = assert_replays(1, scenario);
        let again = assert_replays(1, scenario);
        let other = assert_replays(2, scenario);
        assert_eq!(one, again);
        assert_ne!(one, other, "the seed changes latencies, so the trace");
    }

    #[test]
    fn instants_are_traced_relative_to_the_world_start() {
        let ((), trace) = run(3, |world| async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            world.trace.record(&"n".into(), "now", &world.clock.now());
        });
        assert_eq!(trace.0[0].detail, "Instant(+2000000000ns)");
        assert_eq!(trace.0[0].at, Duration::from_secs(2));
    }

    #[test]
    fn the_first_divergence_names_both_neighbours() {
        let record = |value: u8| {
            run(4, |world| async move {
                for step in 0..4u8 {
                    world
                        .trace
                        .record(&"n".into(), "step", &if step == 2 { value } else { step });
                }
            })
            .1
        };
        let (a, b) = (record(2), record(9));
        let divergence = a.first_divergence(&b).expect("they differ");
        assert_eq!(divergence.index, 2);
        assert!(divergence.to_string().contains("#2"));
        assert_eq!(a.first_divergence(&a).map(|d| d.index), None);
    }

    #[test]
    fn a_cut_fails_a_waiting_read_and_a_crossing() {
        run(5, |world| async move {
            let link = Link::new(world.streams.fork("l"), Latency::default());
            let (a, b) = link.pipe();
            let waiting = tokio::spawn({
                let b = b.clone();
                async move { b.recv().await }
            });
            tokio::task::yield_now().await;
            link.cut();
            assert!(waiting.await.expect("joined").is_err());
            assert!(a.send(b"x").is_err());
            assert!(link.cross(Dir::Forward, || async { 1 }).await.is_err());
            link.heal();
            assert_eq!(link.cross(Dir::Forward, || async { 1 }).await, Ok(1));
            assert!(
                a.send(b"x").is_err(),
                "the connection that saw the cut stays dead"
            );
            assert!(
                link.pipe().0.send(b"x").is_ok(),
                "a healed link carries a new connection"
            );
        });
    }

    /// A pipeline of tasks handing a value along advances one hop per turn, where a `yield_now`
    /// would let all of it finish: the point of counting turns is to cut inside it.
    #[test]
    fn a_turn_is_one_hop_of_a_pipeline() {
        run(6, |_| async move {
            let (first_tx, mut first_rx) = tokio::sync::mpsc::unbounded_channel::<u32>();
            let (second_tx, mut second_rx) = tokio::sync::mpsc::unbounded_channel::<u32>();
            let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel::<u32>();
            tokio::spawn(async move {
                while let Some(value) = first_rx.recv().await {
                    second_tx.send(value + 1).expect("open");
                }
            });
            tokio::spawn(async move {
                while let Some(value) = second_rx.recv().await {
                    done_tx.send(value + 1).expect("open");
                }
            });
            first_tx.send(0).expect("open");
            turn().await;
            assert!(done_rx.try_recv().is_err(), "one turn is not the pipeline");
            let mut turns = 1;
            while done_rx.try_recv().is_err() {
                turn().await;
                turns += 1;
                assert!(turns < 10, "the pipeline ends in a few turns");
            }
            assert!(turns > 1);
        });
    }
}
