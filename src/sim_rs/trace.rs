//! The semantic trace: what the system under test says at its stable boundaries, in the order it
//! says it, with the virtual time of each. Two runs of a seed are one run exactly when their
//! traces are equal, which is a hash comparison; when they are not, the first event that differs
//! and its neighbours say where the runs parted.

use std::fmt::Debug;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use crate::clock::VirtualClock;

/// One thing a node said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Which node said it.
    pub node: Arc<str>,
    /// Virtual time since the world began.
    pub at: Duration,
    /// The boundary it was said at, e.g. `hub.command`.
    pub site: &'static str,
    /// The thing said, as its `Debug` rendering with instants made relative to the world's start.
    pub detail: String,
}

impl std::fmt::Display for Event {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "[{:>10.3}s] {} {} {}",
            self.at.as_secs_f64(),
            self.node,
            self.site,
            self.detail
        )
    }
}

/// Where the trace is written. Clones share one trace, in the order the (one) thread records.
#[derive(Debug, Clone)]
pub struct Recorder {
    clock: VirtualClock,
    events: Arc<Mutex<Vec<Event>>>,
}

impl Recorder {
    pub(crate) fn new(clock: VirtualClock) -> Self {
        Self {
            clock,
            events: Arc::default(),
        }
    }

    /// Record that `node` said `detail` at `site`. `detail` is rendered with `Debug` here, so a
    /// type whose `Debug` has an unstable part (an address, a hash map's order) shows up as a
    /// divergence between two runs, which is the point.
    pub fn record(&self, node: &Arc<str>, site: &'static str, detail: &dyn Debug) {
        let detail = relative_instants(&format!("{detail:?}"), &self.clock);
        self.events.lock().expect("the trace lock").push(Event {
            node: Arc::clone(node),
            at: self.clock.elapsed(),
            site,
            detail,
        });
    }

    /// The trace so far.
    pub fn snapshot(&self) -> Trace {
        Trace(self.events.lock().expect("the trace lock").clone())
    }
}

/// A recorded run.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Trace(pub Vec<Event>);

/// The first event two traces disagree on, with each trace's neighbours of it.
#[derive(Debug)]
pub struct Divergence {
    pub index: usize,
    /// Events `index - 1 ..= index + 1` of the first trace, each with its index.
    pub first: Vec<(usize, Option<Event>)>,
    /// The same of the second.
    pub second: Vec<(usize, Option<Event>)>,
}

impl Trace {
    /// A digest of the whole trace: equal exactly when the traces are.
    pub fn hash(&self) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new();
        for event in &self.0 {
            // length-prefixed, so no two different traces share an encoding
            for part in [
                event.node.as_bytes(),
                &event.at.as_nanos().to_le_bytes(),
                event.site.as_bytes(),
                event.detail.as_bytes(),
            ] {
                hasher.update(&(part.len() as u64).to_le_bytes());
                hasher.update(part);
            }
        }
        hasher.finalize()
    }

    /// Where `self` and `other` first differ, if they do.
    pub fn first_divergence(&self, other: &Self) -> Option<Divergence> {
        let index = (0..self.0.len().max(other.0.len()))
            .find(|&index| self.0.get(index) != other.0.get(index))?;
        let around = |trace: &Self| {
            (index.saturating_sub(1)..=index + 1)
                .map(|at| (at, trace.0.get(at).cloned()))
                .collect()
        };
        Some(Divergence {
            index,
            first: around(self),
            second: around(other),
        })
    }
}

impl std::fmt::Display for Divergence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(formatter, "the runs part at event {}", self.index)?;
        for (name, side) in [("first run", &self.first), ("second run", &self.second)] {
            writeln!(formatter, "{name}:")?;
            for (index, event) in side {
                let marker = if *index == self.index { ">" } else { " " };
                match event {
                    Some(event) => writeln!(formatter, "{marker} #{index} {event}")?,
                    None => writeln!(formatter, "{marker} #{index} (the trace ends)")?,
                }
            }
        }
        Ok(())
    }
}

/// Rewrite every `Instant { tv_sec: S, tv_nsec: N }` in `rendered` (how std prints an instant on
/// unix) as `Instant(+<nanoseconds since the world began>ns)`. The paused runtime's instants are
/// a fixed offset from a real, per-run base; without this every run's trace would differ in all
/// of them.
fn relative_instants(rendered: &str, clock: &VirtualClock) -> String {
    const OPEN: &str = "Instant { tv_sec: ";
    let origin = parse_instant(&format!("{:?}", clock.origin()), 0).map(|(_, nanos)| nanos);
    let mut out = String::with_capacity(rendered.len());
    let mut rest = rendered;
    while let Some(start) = rest.find(OPEN) {
        out.push_str(&rest[..start]);
        let tail = &rest[start..];
        match (parse_instant(tail, 0), origin) {
            (Some((len, nanos)), Some(origin)) => {
                write!(out, "Instant(+{}ns)", nanos.saturating_sub(origin))
                    .expect("writing to a string");
                rest = &tail[len..];
            }
            _ => {
                out.push_str(OPEN);
                rest = &tail[OPEN.len()..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// The length of the rendered instant at the start of `text[from..]` and its total nanoseconds.
fn parse_instant(text: &str, from: usize) -> Option<(usize, u128)> {
    let text = &text[from..];
    let body = text.strip_prefix("Instant { tv_sec: ")?;
    let (secs, body) = body.split_once(", tv_nsec: ")?;
    let (nanos, _) = body.split_once(" }")?;
    let len =
        "Instant { tv_sec: ".len() + secs.len() + ", tv_nsec: ".len() + nanos.len() + " }".len();
    Some((
        len,
        secs.parse::<u128>().ok()? * 1_000_000_000 + nanos.parse::<u128>().ok()?,
    ))
}
