# Public API of `sim_rs`

Written by `cargo x guardrails api --package sim_rs --bless`.

External crates in signatures: `blake3`, `rand_chacha`.

## sim_rs

```rust
pub use clock::VirtualClock;
pub use link::Link;
pub use link::Pipe;
pub use net::FaultPlan;
pub use net::Hostility;
pub use net::SimNet;
pub use seed::Streams;
pub use trace::Recorder;
pub use trace::Trace;
pub use world::World;
pub use world::assert_replays;
pub use world::run;
pub use world::turn;
```

## sim_rs::clock

```rust
#[derive(Debug, Clone, Copy)]
pub struct VirtualClock { /* private fields */ }
impl VirtualClock {
    pub const WALL_EPOCH: u64 = 1_800_000_000;
    pub fn now(&self) -> Instant;
    pub fn origin(&self) -> Instant;
    pub fn elapsed(&self) -> Duration;
    pub fn elapsed_at(&self, instant: Instant) -> Duration;
    pub fn wall(&self, skew_secs: i64) -> u64;
}
```

## sim_rs::link

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cut;
impl std::error::Error for Cut;
impl std::fmt::Display for Cut;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Dir {
    Forward,
    Back,
}
impl Dir {
    pub fn rev(self) -> Self;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Latency {
    pub base: Duration,
    pub jitter: Duration,
}

#[derive(Debug, Clone)]
pub struct Link { /* private fields */ }
impl Link {
    pub fn new(streams: Streams, profile: impl Into<Profile>) -> Self;
    pub fn set_profile(&self, profile: impl Into<Profile>);
    pub fn set_tap(&self, tap: Tap);
    pub fn profile(&self) -> Profile;
    pub fn cut(&self);
    pub fn cut_dir(&self, dir: Dir);
    pub fn heal_dir(&self, dir: Dir);
    pub fn heal(&self);
    pub fn is_up(&self) -> bool;
    pub fn is_dir_up(&self, dir: Dir) -> bool;
    pub async fn cross<T, F: Future<Output = T>>(
        &self,
        dir: Dir,
        call: impl Fn() -> F,
    ) -> Result<T, Cut>;
    pub fn disconnect_one(&self, pick: u64) -> bool;
    pub fn pipe(&self) -> (Pipe, Pipe);
}

#[derive(Debug, Clone)]
pub struct Pipe { /* private fields */ }
impl Pipe {
    pub fn dir(&self) -> Dir;
    pub fn is_dead(&self) -> bool;
    pub fn send(&self, bytes: &[u8]) -> Result<(), Cut>;
    pub async fn recv(&self) -> Result<Vec<u8>, Cut>;
    pub fn close(&self);
}
impl PartialEq for Pipe;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Profile {
    pub latency: Latency,
    pub spike_per_mille: u16,
    pub spike: Duration,
    pub dup_per_mille: u16,
}
impl From<Latency> for Profile;

#[derive(Clone)]
pub struct Tap(pub Arc<TapFn>);
impl std::fmt::Debug for Tap;

pub type TapFn = dyn Fn(Dir, &[u8]) + Send + Sync;
```

## sim_rs::net

```rust
pub type Edge = (Arc<str>, Arc<str>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Cut,
    CutDir(Dir),
    Heal,
    Disconnect { pick: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FaultPlan(pub Vec<Timed>);
impl FaultPlan {
    pub fn draw(
        streams: &Streams,
        nodes: &[Arc<str>],
        horizon: Duration,
        longest: Duration,
        hostility: Hostility,
    ) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hostility {
    Calm,
    Rough,
    Hostile,
}
impl Hostility {
    pub fn of(streams: &Streams) -> Self;
    pub fn profile(self, calm: Profile) -> Profile;
}

#[derive(Debug, Clone)]
pub struct Route {
    pub link: Link,
    pub dir: Dir,
}
impl Route {
    pub fn rev(&self) -> Self;
    pub async fn cross<T, F: Future<Output = T>>(
        &self,
        call: impl Fn() -> F,
    ) -> Result<T, crate::link::Cut>;
    pub fn pipe(&self) -> (Pipe, Pipe);
}

pub struct RunningPlan(_);
impl Drop for RunningPlan;

#[derive(Clone)]
pub struct SimNet { /* private fields */ }
impl SimNet {
    pub fn new(streams: Streams, trace: Recorder, profile: Profile) -> Self;
    pub fn route(&self, from: &str, to: &str) -> Route;
    pub fn links(&self) -> Vec<(Edge, Link)>;
    pub fn set_profile(&self, profile: Profile);
    pub fn quiesce(&self);
    pub fn resume(&self);
    pub fn run(&self, plan: FaultPlan) -> RunningPlan;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timed {
    pub at: Duration,
    pub a: Arc<str>,
    pub b: Arc<str>,
    pub fault: Fault,
}
```

## sim_rs::seed

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Streams { /* private fields */ }
impl Streams {
    pub fn new(seed: u64) -> Self;
    pub fn fork(&self, label: impl AsRef<[u8]>) -> Self;
    pub fn rng(&self) -> ChaCha20Rng;
    pub fn word(&self) -> u64;
}
```

## sim_rs::trace

```rust
#[derive(Debug)]
pub struct Divergence {
    pub index: usize,
    pub first: Vec<(usize, Option<Event>)>,
    pub second: Vec<(usize, Option<Event>)>,
}
impl std::fmt::Display for Divergence;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub node: Arc<str>,
    pub at: Duration,
    pub site: &'static str,
    pub detail: String,
}
impl std::fmt::Display for Event;

#[derive(Debug, Clone)]
pub struct Recorder { /* private fields */ }
impl Recorder {
    pub fn record(&self, node: &Arc<str>, site: &'static str, detail: &dyn Debug);
    pub fn snapshot(&self) -> Trace;
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Trace(pub Vec<Event>);
impl Trace {
    pub fn hash(&self) -> blake3::Hash;
    pub fn first_divergence(&self, other: &Self) -> Option<Divergence>;
}
```

## sim_rs::world

```rust
#[derive(Debug, Clone)]
pub struct World {
    pub seed: u64,
    pub streams: Streams,
    pub clock: VirtualClock,
    pub trace: Recorder,
}
impl World {
    pub const MAX_SKEW_SECS: i64 = 5;
    pub fn skew(&self, node: &str) -> i64;
    pub fn dump_trace(&self, name: &str);
}

pub async fn turn();
pub fn assert_replays<F>(seed: u64, scenario: impl Fn(World) -> F) -> blake3::Hash
where
    F: Future<Output = ()>;
pub fn run<T, F>(seed: u64, scenario: impl FnOnce(World) -> F) -> (T, Trace)
where
    F: Future<Output = T>;
```
