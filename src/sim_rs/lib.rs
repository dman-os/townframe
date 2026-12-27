//! Test support for deterministic simulation of an async system: run the whole system on one
//! thread against a paused clock, with every source of entropy a seeded stream, and prove that a
//! seed is a replay by comparing the semantic trace of two runs.
//!
//! The pieces, each in its own module:
//!
//! - [`seed`]: one `u64` seed, forked by label into independent streams ([`Streams`]), so adding
//!   a consumer of randomness never shifts what another consumer draws.
//! - [`world`]: [`run`] builds a `current_thread` tokio runtime with `start_paused` and a seeded
//!   `rng_seed` (which seeds `tokio::select!`'s branch order), and hands the scenario a [`World`]:
//!   the seed's streams, the [`VirtualClock`] and wall clock, and the trace [`Recorder`].
//! - [`clock`]: time passes only when every task is idle, so a backoff of a minute costs
//!   nothing. Each node's wall clock is the world's epoch plus virtual time plus a fixed skew.
//! - [`link`]: a simulated link between two nodes: a latency model, a state (up or cut) shared by
//!   every plane that crosses it, and an in-order byte [`Pipe`] on it. A system with a byte
//!   transport and a typed RPC wraps the pipe in the one and consults the link in the other, so a
//!   cut takes both down together.
//! - [`net`]: the world's table of links (one per pair of nodes, so both planes of a pair share one
//!   state), and a seeded [`FaultPlan`] of timed cuts, asymmetric cuts and dropped connections,
//!   with spikes and duplicates as a per-seed [`Hostility`].
//! - [`trace`]: what the system tells the [`Recorder`] at its stable boundaries, hashed, and
//!   compared across two runs ([`Trace::first_divergence`]) with the divergent event and its
//!   neighbours.
//!
//! What this does not do: it does not choose the order tasks run in. A single-thread tokio
//! runtime runs them in wake order, so interleavings come from the latencies the links sample
//! and from the delays a scenario adds at its seams, not from a scheduler.
//!
//! A crate lists this under `[dev-dependencies]` only.

pub mod clock;
pub use clock::VirtualClock;

pub mod link;
pub use link::Link;
pub use link::Pipe;

pub mod net;
pub use net::FaultPlan;
pub use net::Hostility;
pub use net::SimNet;

pub mod seed;
pub use seed::Streams;

pub mod trace;
pub use trace::Recorder;
pub use trace::Trace;

pub mod world;
pub use world::World;
pub use world::assert_replays;
pub use world::run;
pub use world::turn;
