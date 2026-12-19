//! A simulated link between two nodes. A link is the unit a fault applies to: one state per
//! direction (up or down) that every plane crossing it consults, so a partition takes the byte
//! stream and the typed RPC down together, and one fault [`Profile`] whose samples come from the
//! link's own seed stream.
//!
//! What a link can do to what crosses it:
//!
//! - **Latency**: `base` plus a draw in `0..=jitter`; with `spike_per_mille` chance a crossing
//!   also takes `spike` more. A byte stream stays in order, so a spike holds back the frames
//!   behind it on its connection; connections draw independently, so frames reorder *across*
//!   connections, which is the only reordering a real stream transport shows.
//! - **Duplication** (`dup_per_mille`): the far side is handed a request of an RPC twice. A byte
//!   stream does not duplicate frames (a reliable stream's duplicate is a protocol violation, not
//!   a network fault), so the pipe never does.
//! - **Disconnect**: [`Link::disconnect_one`] ends one live connection and leaves the link up.
//! - **Cut**: both directions down. Every connection over the link at that moment is dead for
//!   good (it stays dead after [`heal`](Link::heal), as a real one does), and every crossing in
//!   flight fails.
//! - **Asymmetric partition**: one direction down ([`cut_dir`](Link::cut_dir)). Traffic that way
//!   stalls (a real transport retransmits into the void), and is delivered when the direction is
//!   healed; the other direction flows. An RPC whose request or response must cross the down
//!   direction waits with it; cutting the other direction too turns the stall into a cut.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::RngCore as _;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::seed::Streams;

/// What crossing a link costs, in virtual time: `base` plus a draw in `0..=jitter`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Latency {
    pub base: Duration,
    pub jitter: Duration,
}

/// What a link does to what crosses it. Changeable while it runs ([`Link::set_profile`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Profile {
    pub latency: Latency,
    /// Chance in a thousand that a crossing takes `spike` longer.
    pub spike_per_mille: u16,
    pub spike: Duration,
    /// Chance in a thousand that an RPC's request reaches the far side twice.
    pub dup_per_mille: u16,
}

impl From<Latency> for Profile {
    /// Latency and no other fault.
    fn from(latency: Latency) -> Self {
        Self {
            latency,
            ..Self::default()
        }
    }
}

/// The two directions of a link. A link joins a first node to a second; [`Dir::Forward`] is first
/// to second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Dir {
    Forward,
    Back,
}

impl Dir {
    #[must_use]
    pub fn rev(self) -> Self {
        match self {
            Self::Forward => Self::Back,
            Self::Back => Self::Forward,
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The link, or the connection on it, is down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cut;

impl std::fmt::Display for Cut {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the link was cut")
    }
}

impl std::error::Error for Cut {}

/// Both planes' view of the path between two nodes. Cheap to clone; clones are the same link.
#[derive(Debug, Clone)]
pub struct Link {
    state: Arc<LinkState>,
}

/// Which directions are up, and how many times the link has been cut outright. A connection or a
/// crossing records the epoch it began in and is dead once the link's epoch is another, so a cut
/// that is healed before a waiter is polled still kills it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Up {
    dirs: [bool; 2],
    epoch: u64,
}

impl Up {
    fn severed_since(&self, epoch: u64) -> bool {
        self.epoch != epoch || !(self.dirs[0] || self.dirs[1])
    }
}

#[derive(Debug)]
struct LinkState {
    up: watch::Sender<Up>,
    profile: Mutex<Profile>,
    rng: Mutex<ChaCha20Rng>,
    pipes: Mutex<Vec<Weak<PipeShared>>>,
    tap: Mutex<Option<Tap>>,
}

/// A listener on every frame sent over a link, with the direction it travels.
#[derive(Clone)]
pub struct Tap(pub Arc<TapFn>);

/// What a [`Tap`] calls with each frame and the direction it travels.
pub type TapFn = dyn Fn(Dir, &[u8]) + Send + Sync;

impl std::fmt::Debug for Tap {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Tap")
    }
}

impl Link {
    /// An up link whose draws come from `streams`.
    pub fn new(streams: Streams, profile: impl Into<Profile>) -> Self {
        Self {
            state: Arc::new(LinkState {
                up: watch::channel(Up {
                    dirs: [true; 2],
                    epoch: 0,
                })
                .0,
                profile: Mutex::new(profile.into()),
                rng: Mutex::new(streams.rng()),
                pipes: Mutex::new(Vec::new()),
                tap: Mutex::new(None),
            }),
        }
    }

    pub fn set_profile(&self, profile: impl Into<Profile>) {
        *self.state.profile.lock().expect("the profile lock") = profile.into();
    }

    /// Hand every frame sent over the link from now on to `tap` (what an observer on the path sees).
    pub fn set_tap(&self, tap: Tap) {
        *self.state.tap.lock().expect("the tap lock") = Some(tap);
    }

    pub fn profile(&self) -> Profile {
        *self.state.profile.lock().expect("the profile lock")
    }

    /// Take the link down both ways: every crossing in flight fails, and so does every later one,
    /// until [`heal`](Self::heal). Connections made over it before are not restored: a connection
    /// that was over it when it was cut stays dead, as a real one does.
    pub fn cut(&self) {
        self.state.up.send_modify(|up| {
            up.dirs = [false; 2];
            up.epoch += 1;
        });
    }

    /// Take one direction down: traffic that way stalls until [`heal_dir`](Self::heal_dir). With
    /// the other direction already down this is a cut.
    pub fn cut_dir(&self, dir: Dir) {
        self.state.up.send_modify(|up| {
            up.dirs[dir.index()] = false;
            if !up.dirs[dir.rev().index()] {
                up.epoch += 1;
            }
        });
    }

    pub fn heal_dir(&self, dir: Dir) {
        self.state.up.send_modify(|up| up.dirs[dir.index()] = true);
    }

    pub fn heal(&self) {
        self.state.up.send_modify(|up| up.dirs = [true; 2]);
    }

    /// Whether both directions are up.
    pub fn is_up(&self) -> bool {
        self.state.up.borrow().dirs == [true; 2]
    }

    /// Whether `dir` is up (the other direction may not be).
    pub fn is_dir_up(&self, dir: Dir) -> bool {
        self.state.up.borrow().dirs[dir.index()]
    }

    fn epoch(&self) -> u64 {
        self.state.up.borrow().epoch
    }

    /// Resolves once the link has been cut outright since `epoch` (at once if it has been, or is).
    async fn severed(&self, epoch: u64) {
        let mut up = self.state.up.subscribe();
        up.wait_for(|up| up.severed_since(epoch))
            .await
            .expect("the link holds its own sender");
    }

    /// Resolves when `dir` is up: a stalled direction's traffic waits here.
    async fn flows(&self, dir: Dir) {
        let mut up = self.state.up.subscribe();
        up.wait_for(|up| up.dirs[dir.index()])
            .await
            .expect("the link holds its own sender");
    }

    /// True with a chance of `per_mille` in a thousand.
    fn chance(&self, per_mille: u16) -> bool {
        per_mille > 0
            && self.state.rng.lock().expect("the link lock").next_u32() % 1000
                < u32::from(per_mille)
    }

    /// One crossing's latency.
    fn sample(&self) -> Duration {
        let Profile {
            latency: Latency { base, jitter },
            spike_per_mille,
            spike,
            ..
        } = self.profile();
        let spike = if self.chance(spike_per_mille) {
            spike
        } else {
            Duration::ZERO
        };
        if jitter.is_zero() {
            return base + spike;
        }
        let draw = self.state.rng.lock().expect("the link lock").next_u64();
        base + spike
            + Duration::from_nanos(
                draw % (u64::try_from(jitter.as_nanos()).expect("jitter is small") + 1),
            )
    }

    /// Carry a request in direction `dir` and its response back: the request's latency, the
    /// answer the far side gives (`call` makes the request's future; it is made twice when the
    /// request is duplicated, and the second answer is dropped), the response's latency. A cut at
    /// any point drops the whole exchange (the call is dropped mid-flight when it is cut during
    /// it), so a caller sees what a real one does: an error, with no word on whether the far side
    /// acted. A down direction stalls the exchange until it heals.
    pub async fn cross<T, F: Future<Output = T>>(
        &self,
        dir: Dir,
        call: impl Fn() -> F,
    ) -> Result<T, Cut> {
        let epoch = self.epoch();
        let exchange = async {
            self.flows(dir).await;
            tokio::time::sleep(self.sample()).await;
            let answer = call().await;
            if self.chance(self.profile().dup_per_mille) {
                // the duplicate reaches the far side after the first was answered; its answer is
                // the one nobody waits for
                drop(call().await);
            }
            self.flows(dir.rev()).await;
            tokio::time::sleep(self.sample()).await;
            answer
        };
        tokio::select! {
            biased;
            () = self.severed(epoch) => Err(Cut),
            answer = exchange => Ok(answer),
        }
    }

    /// End one live connection over the link, the `pick`-th of them in order of making (modulo
    /// how many there are), leaving the link up. Returns whether there was one.
    pub fn disconnect_one(&self, pick: u64) -> bool {
        let mut pipes = self.state.pipes.lock().expect("the pipes lock");
        pipes.retain(|pipe| pipe.strong_count() > 0);
        let live: Vec<_> = pipes
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|shared| !Pipe::shared_is_dead(shared))
            .collect();
        if live.is_empty() {
            return false;
        }
        let at = usize::try_from(pick % live.len() as u64).expect("an index");
        live[at].closed.send_replace(true);
        true
    }

    /// An in-order byte stream over the link, its first end sending [`Dir::Forward`] and its second
    /// [`Dir::Back`]: a frame sent is delivered no earlier than the latency drawn for it and never
    /// before an earlier frame of the same direction.
    pub fn pipe(&self) -> (Pipe, Pipe) {
        let (to_second, second_inbox) = async_channel::unbounded();
        let (to_first, first_inbox) = async_channel::unbounded();
        let shared = Arc::new(PipeShared {
            link: self.clone(),
            epoch: self.epoch(),
            closed: watch::channel(false).0,
            sides: [
                Side::new(first_inbox, to_second),
                Side::new(second_inbox, to_first),
            ],
        });
        self.state
            .pipes
            .lock()
            .expect("the pipes lock")
            .push(Arc::downgrade(&shared));
        (
            Pipe {
                shared: Arc::clone(&shared),
                side: 0,
            },
            Pipe { shared, side: 1 },
        )
    }
}

type Frame = (Instant, Vec<u8>);

#[derive(Debug)]
struct Side {
    /// What the other end sent this one, to be read in order.
    inbox: async_channel::Receiver<Frame>,
    /// Where this end's frames go.
    outbox: async_channel::Sender<Frame>,
    /// When this end's last frame is due, so a later frame is never due earlier.
    last_due: Mutex<Instant>,
    /// The frame a read took off the inbox and has not delivered yet: kept here so a read that is
    /// dropped while it waits (a `select!`, a timeout) does not lose the frame.
    pending: Mutex<Option<Frame>>,
}

impl Side {
    fn new(inbox: async_channel::Receiver<Frame>, outbox: async_channel::Sender<Frame>) -> Self {
        Self {
            inbox,
            outbox,
            last_due: Mutex::new(Instant::now()),
            pending: Mutex::new(None),
        }
    }
}

#[derive(Debug)]
struct PipeShared {
    link: Link,
    /// The link's epoch when the connection was made: a cut since ended it.
    epoch: u64,
    closed: watch::Sender<bool>,
    sides: [Side; 2],
}

/// One end of a connection over a [`Link`]. Clones are the same end, and the connection ends
/// when either end [`close`](Self::close)s or the link is cut.
#[derive(Debug, Clone)]
pub struct Pipe {
    shared: Arc<PipeShared>,
    side: usize,
}

impl PartialEq for Pipe {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared) && self.side == other.side
    }
}

impl Pipe {
    fn shared_is_dead(shared: &PipeShared) -> bool {
        *shared.closed.borrow() || shared.link.state.up.borrow().severed_since(shared.epoch)
    }

    /// The direction this end's frames travel.
    pub fn dir(&self) -> Dir {
        if self.side == 0 {
            Dir::Forward
        } else {
            Dir::Back
        }
    }

    /// Whether the connection is over: closed, or the link under it was cut.
    pub fn is_dead(&self) -> bool {
        Self::shared_is_dead(&self.shared)
    }

    async fn dead(&self) {
        let mut closed = self.shared.closed.subscribe();
        tokio::select! {
            biased;
            () = self.shared.link.severed(self.shared.epoch) => {}
            _ = closed.wait_for(|closed| *closed) => {}
        }
    }

    /// Send `bytes` to the other end. Delivery is in order and takes the link's latency (and waits
    /// out a down direction); there is no loss (a lost frame on a real connection is a lost
    /// connection: cut the link).
    pub fn send(&self, bytes: &[u8]) -> Result<(), Cut> {
        if self.is_dead() {
            return Err(Cut);
        }
        if let Some(tap) = &*self.shared.link.state.tap.lock().expect("the tap lock") {
            (tap.0)(self.dir(), bytes);
        }
        let side = &self.shared.sides[self.side];
        let mut last_due = side.last_due.lock().expect("the pipe lock");
        let due = (Instant::now() + self.shared.link.sample()).max(*last_due);
        *last_due = due;
        side.outbox.try_send((due, bytes.to_vec())).map_err(|_| Cut)
    }

    /// The next frame the other end sent, once it is due and its direction is up. Errors when the
    /// connection is over, including while waiting.
    pub async fn recv(&self) -> Result<Vec<u8>, Cut> {
        let side = &self.shared.sides[self.side];
        let sent_toward = self.dir().rev();
        let wait = async {
            let held = side.pending.lock().expect("the pipe lock").is_some();
            if !held {
                let frame = side.inbox.recv().await.map_err(|_| Cut)?;
                *side.pending.lock().expect("the pipe lock") = Some(frame);
            }
            let due = side
                .pending
                .lock()
                .expect("the pipe lock")
                .as_ref()
                .expect("held")
                .0;
            tokio::time::sleep_until(due).await;
            self.shared.link.flows(sent_toward).await;
            let (_, bytes) = side
                .pending
                .lock()
                .expect("the pipe lock")
                .take()
                .expect("held");
            Ok(bytes)
        };
        tokio::select! {
            biased;
            () = self.dead() => Err(Cut),
            frame = wait => frame,
        }
    }

    /// End the connection for both ends.
    pub fn close(&self) {
        self.shared.closed.send_replace(true);
    }
}
