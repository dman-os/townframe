//! A simulated link between two nodes. A link is the unit a fault applies to: one state (up or
//! cut) that every plane crossing it consults, so a partition takes the byte stream and the
//! typed RPC down together, and one latency model whose samples come from the link's own seed
//! stream.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::RngCore as _;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::seed::Streams;

/// What crossing a link costs, in virtual time: `base` plus a draw in `0..=jitter`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Latency {
    pub base: Duration,
    pub jitter: Duration,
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

#[derive(Debug)]
struct LinkState {
    up: watch::Sender<bool>,
    latency: Latency,
    rng: Mutex<ChaCha20Rng>,
}

impl Link {
    /// An up link whose latency draws come from `streams`.
    pub fn new(streams: Streams, latency: Latency) -> Self {
        Self {
            state: Arc::new(LinkState {
                up: watch::channel(true).0,
                latency,
                rng: Mutex::new(streams.rng()),
            }),
        }
    }

    /// Take the link down: every crossing in flight fails, and so does every later one, until
    /// [`heal`](Self::heal). Connections made over it before are not restored: a connection that
    /// saw the cut stays dead, as a real one does.
    pub fn cut(&self) {
        self.state.up.send_replace(false);
    }

    pub fn heal(&self) {
        self.state.up.send_replace(true);
    }

    pub fn is_up(&self) -> bool {
        *self.state.up.borrow()
    }

    /// Resolves when the link is down (at once if it already is).
    async fn down(&self) {
        let mut up = self.state.up.subscribe();
        up.wait_for(|up| !*up)
            .await
            .expect("the link holds its own sender");
    }

    /// One crossing's latency.
    fn sample(&self) -> Duration {
        let Latency { base, jitter } = self.state.latency;
        if jitter.is_zero() {
            return base;
        }
        let draw = self.state.rng.lock().expect("the latency lock").next_u64();
        base + Duration::from_nanos(
            draw % (u64::try_from(jitter.as_nanos()).expect("jitter is small") + 1),
        )
    }

    /// Carry a request-and-response across: the request's latency, the `call` the far side
    /// answers it with, the response's latency. A cut at any point drops the whole exchange (the
    /// call is dropped mid-flight when it is cut during it), so a caller sees what a real one
    /// does: an error, with no word on whether the far side acted.
    pub async fn cross<T>(&self, call: impl Future<Output = T>) -> Result<T, Cut> {
        let exchange = async {
            tokio::time::sleep(self.sample()).await;
            let answer = call.await;
            tokio::time::sleep(self.sample()).await;
            answer
        };
        tokio::select! {
            biased;
            () = self.down() => Err(Cut),
            answer = exchange => Ok(answer),
        }
    }

    /// An in-order byte stream over the link: a frame sent is delivered no earlier than the
    /// latency drawn for it and never before an earlier frame of the same direction.
    pub fn pipe(&self) -> (Pipe, Pipe) {
        let (to_second, second_inbox) = async_channel::unbounded();
        let (to_first, first_inbox) = async_channel::unbounded();
        let shared = Arc::new(PipeShared {
            link: self.clone(),
            closed: watch::channel(false).0,
            sides: [
                Side::new(first_inbox, to_second),
                Side::new(second_inbox, to_first),
            ],
        });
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
}

impl Side {
    fn new(inbox: async_channel::Receiver<Frame>, outbox: async_channel::Sender<Frame>) -> Self {
        Self {
            inbox,
            outbox,
            last_due: Mutex::new(Instant::now()),
        }
    }
}

#[derive(Debug)]
struct PipeShared {
    link: Link,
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
    /// Whether the connection is over: closed, or the link under it is down.
    pub fn is_dead(&self) -> bool {
        *self.shared.closed.borrow() || !self.shared.link.is_up()
    }

    async fn dead(&self) {
        let mut closed = self.shared.closed.subscribe();
        tokio::select! {
            biased;
            () = self.shared.link.down() => {}
            _ = closed.wait_for(|closed| *closed) => {}
        }
    }

    /// Send `bytes` to the other end. Delivery is in order and takes the link's latency; there
    /// is no loss (a lost frame on a real connection is a lost connection: cut the link).
    pub fn send(&self, bytes: &[u8]) -> Result<(), Cut> {
        if self.is_dead() {
            return Err(Cut);
        }
        let side = &self.shared.sides[self.side];
        let mut last_due = side.last_due.lock().expect("the pipe lock");
        let due = (Instant::now() + self.shared.link.sample()).max(*last_due);
        *last_due = due;
        side.outbox.try_send((due, bytes.to_vec())).map_err(|_| Cut)
    }

    /// The next frame the other end sent, once it is due. Errors when the connection is over,
    /// including while waiting.
    pub async fn recv(&self) -> Result<Vec<u8>, Cut> {
        let inbox = &self.shared.sides[self.side].inbox;
        let wait = async {
            let (due, bytes) = inbox.recv().await.map_err(|_| Cut)?;
            tokio::time::sleep_until(due).await;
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
