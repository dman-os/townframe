//! The portable partition driver: one loop that owns [`wflow_core`]'s machines and runs them
//! against real stores and a real execution host, following [`big_automata::kit::calls`]'s laws
//! 1–9 (one owner, no spawns, inferred call futures, no `Send` bounds, every outcome reported
//! once, `Pool::drive` around inline store awaits).
//!
//! Durability before visibility: a transition is appended to the log, applied to the partition
//! machine and materialized, and only then are its side effects issued (scheduler and activation
//! feeds, session resumes, caller acknowledgements). A crash between any two of those steps is
//! recovered by replaying the log suffix, which never reruns a recorded step.
//!
//! [`host`] is the execution-host seam; the driver itself composes the machines over it.

pub mod driver;
pub mod host;

#[cfg(test)]
mod e2e;
#[cfg(test)]
mod support;
