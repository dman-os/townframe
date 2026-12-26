//! intxt's capture adapter (the capture-adapter ADR): turning what an agent harness leaves behind
//! into the work datums of [`intxt_core::work`].
//!
//! Everything here is observation: it reads a transcript, a worktree or a repository and returns
//! values. Writing them to a node is the caller's business. What it writes instead is its own
//! local state, and only in worktrees the operator enabled ([`host::enable`]).
//!
//! The harnesses: [`acp`] follows an Agent Client Protocol connection and needs nothing of the
//! agent but its protocol; [`hook`] and [`transcript`] are Claude Code's hook input and
//! transcripts. Both keep the intent lines an agent wrote ([`intent`]).
//!
//! "The capture-adapter ADR", "the work-capture ADR" and "the November FDR/ledger" in this crate
//! are November's `039-intxt-capture-adapter`, `040-work-capture-datums`, `docs/fdrs` and
//! `docs/scratch/intxt-ledger.md`, kept on `stack/intxt-58-transcript-gaps`. This line reuses
//! their numbers for other decisions.
//!
//! # Open
//!
//! Known gaps, deferred:
//!
//! - The stored state holds the whole index listing, which is large for very large repositories.
//! - jj: no `JjObservation`, `JjOperation` or `JjChange` is observed. In a jj repository every
//!   commit is a git ref move (`export from jj` in the reflog), so amend and rebase are not told
//!   apart.
//! - Tags: only branches (`refs/heads`) are observed as refs.

pub mod acp;
pub mod git;
pub mod git_hooks;
pub mod hook;
pub mod host;
pub mod identity;
pub mod intent;
pub mod observe;
pub mod snapshot;
pub mod transcript;
mod turn;

#[cfg(test)]
mod testing;

/// Why an observation failed. git's own failures carry its stderr; the caller reports them and
/// the next hook retries from the stored state.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("git {args}: {stderr}")]
    Git { args: String, stderr: String },
    /// git printed something this crate cannot read: a path that is not UTF-8 or contains a
    /// newline, or a log line of an unknown shape.
    #[error("{0}")]
    Format(String),
    /// A hook's JSON input lacks a required field or is not JSON.
    #[error("hook input: {0}")]
    Hook(String),
    /// An ACP message a recording cannot follow: not JSON-RPC, a response to a request never
    /// seen, an update outside a prompt turn.
    #[error("acp: {0}")]
    Acp(String),
    #[error(transparent)]
    Transcript(#[from] crate::transcript::ImportError),
    /// A state file is not what this version wrote.
    #[error("state file {path}: {reason}")]
    State { path: String, reason: String },
}
