//! Access as a policy: who may read a part is asked of an [`AccessPolicy`] at read time, not
//! stored in the part store's log.
//!
//! The log is **membership only**. Whether a principal is granted a part is not a fact the store
//! maintains; it is a [`Verdict`] the store asks for, once per `(principal, part)` per read, in
//! the same read snapshot as the page it guards (one lock in memory, one read transaction in
//! SQLite), so no change of policy can commit between deciding and reading. Every serving path
//! asks: [`read_authorized`](super::PartStoreServe::read_authorized),
//! [`part_summaries`](super::PartStoreServe::part_summaries),
//! [`bucket_list`](super::PartStoreServe::bucket_list),
//! [`bucket_leaves`](super::PartStoreServe::bucket_leaves) and
//! [`readable_obj_states`](super::PartStoreServe::readable_obj_states).
//!
//! # Verdicts
//!
//! - [`Verdict::Granted`] reads the part, at whatever level; the finer levels are the policy's and
//!   the embedder's, not interpreted by the store.
//! - [`Verdict::Denied`] and [`Verdict::UnknownPart`] read nothing, and a refusal never confirms
//!   that a part exists: they answer alike (`None`) wherever the answer goes on the wire. Only
//!   [`read_authorized`](super::PartStoreServe::read_authorized)'s [`ReadVerdict`] tells them
//!   apart, and **its route keeps its cursor** (the reader's progress is the permitted routes'
//!   only), so a subscription to a part that is not granted yet resumes from its backlog the
//!   moment it is.
//! - An object route is permitted iff the object is a live member of a part the policy grants,
//!   and carries the object's member rows in the granted parts only.
//!
//! # Changes
//!
//! A parked long-poll must re-judge when a verdict can change from not-served to served. The
//! policy's owner says so with [`PartStoreServe::policy_changed`](super::PartStoreServe::policy_changed)
//! (or, inside a write transaction, the transaction's own `policy_changed`, which tells after
//! the commit is visible). A spurious wake re-judges and parks again: telling too much is
//! harmless, telling too little strands a poll until its hold deadline.
//!
//! # Plugging one in
//!
//! A store is built over its policy. `AccessRows` (one per store, `MemoryAccessRows` and
//! `SqliteAccessRows`) is the stock one: grants stored in a table of its own, written in the
//! store's write transactions. An embedder with another source of truth (certificates, say)
//! implements [`AccessPolicy`] over the store's snapshot type and never writes a row.

use crate::interlude::*;
use crate::part_store::AccessLevel;
use crate::part_store::LogInterest;
use crate::part_store::ReadVerdict;

/// What a policy says of one principal and one part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Granted(AccessLevel),
    Denied,
    /// The policy does not know the part (the store does not, or the embedder has not declared
    /// it yet). Not a denial: a route to it keeps its cursor like a denied one, but the two
    /// are told apart to the reader of [`ReadVerdict`].
    UnknownPart,
}

impl Verdict {
    pub fn is_granted(self) -> bool {
        matches!(self, Self::Granted(_))
    }
}

impl From<Verdict> for ReadVerdict {
    fn from(verdict: Verdict) -> Self {
        match verdict {
            Verdict::Granted(_) => Self::Permitted,
            Verdict::Denied => Self::Denied,
            Verdict::UnknownPart => Self::UnknownPart,
        }
    }
}

/// Who may read a part, judged in the same read snapshot as the page it guards.
///
/// `Tx` is the store's snapshot type: the SQLite read transaction, a view of the state under the
/// lock for the memory store. A policy that reads the store's own tables does so through it;
/// one that reads nothing of the store's (a fixed map) is generic over `Tx`.
///
/// The memory store judges inside its critical section, so a policy of it must answer without
/// suspending: the future it returns is polled once and a pending one panics.
pub trait AccessPolicy<Tx: ?Sized>: Send + Sync {
    fn verdict(
        &self,
        tx: &Tx,
        part: &PartKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send;
}

/// What a policy change may have moved, for the polls it can wake
/// ([`PartStoreServe::policy_changed`](super::PartStoreServe::policy_changed)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyChange {
    /// Anything: every parked poll re-judges.
    Any,
    /// The verdicts of these principals' polls.
    Principals(Vec<PeerKey>),
    /// The verdicts of polls with a route over these parts.
    Parts(Vec<PartKey>),
}

impl PolicyChange {
    /// The interests whose parked polls this change wakes.
    pub fn interests(&self) -> Vec<LogInterest> {
        match self {
            Self::Any => vec![LogInterest::Policy],
            Self::Principals(principals) => principals
                .iter()
                .cloned()
                .map(LogInterest::Principal)
                .collect(),
            Self::Parts(parts) => parts.iter().cloned().map(LogInterest::Part).collect(),
        }
    }
}

/// One principal's verdicts over one read, memoized: the policy is asked once per part per
/// round, however many routes and rows name the part.
pub struct Judge<'a, P: ?Sized, Tx: ?Sized> {
    policy: &'a P,
    tx: &'a Tx,
    principal: &'a PeerKey,
    memo: BTreeMap<PartKey, Verdict>,
}

impl<'a, P: AccessPolicy<Tx> + ?Sized, Tx: ?Sized> Judge<'a, P, Tx> {
    pub fn new(policy: &'a P, tx: &'a Tx, principal: &'a PeerKey) -> Self {
        Self {
            policy,
            tx,
            principal,
            memo: default(),
        }
    }

    pub async fn verdict(&mut self, part: &PartKey) -> Res<Verdict> {
        if let Some(verdict) = self.memo.get(part) {
            return Ok(*verdict);
        }
        let verdict = self.policy.verdict(self.tx, part, self.principal).await?;
        self.memo.insert(part.clone(), verdict);
        Ok(verdict)
    }

    pub async fn grants(&mut self, part: &PartKey) -> Res<bool> {
        Ok(self.verdict(part).await?.is_granted())
    }

    /// [`verdict`](Self::verdict) for a policy that answers without suspending, as the memory
    /// store's must.
    pub fn verdict_now(&mut self, part: &PartKey) -> Res<Verdict> {
        futures::FutureExt::now_or_never(self.verdict(part))
            .expect("the memory store's policy answers without suspending")
    }

    /// Whether the policy granted `part` earlier in this round. A part it was not asked about
    /// was not granted: a caller filters rows by parts it judged first.
    pub fn judged_grant(&self, part: &PartKey) -> bool {
        self.memo
            .get(part)
            .is_some_and(|verdict| verdict.is_granted())
    }

    pub fn grants_now(&mut self, part: &PartKey) -> Res<bool> {
        Ok(self.verdict_now(part)?.is_granted())
    }
}
