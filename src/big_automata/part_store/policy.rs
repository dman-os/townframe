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
//! - An object route is permitted iff the policy grants the **object** itself
//!   ([`AccessPolicy::object_verdict`]) or the object is a live member of a part the policy
//!   grants. A route permitted by a granted part carries the object's member rows in the granted
//!   parts only. A route permitted by the object's own grant carries its member rows in every
//!   part, because an object route's events name no part on the wire (a row is a change of the
//!   object's content and nothing more), so the grant of the object is the only thing a row of
//!   the object is read under. An object the policy grants and no part holds is permitted and
//!   carries no row: there is nothing to stamp a change of it with.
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
//! Each served namespace of a store has a policy of its own, of its own type, held as a
//! [`DynAccessPolicy`] (the object-safe form every [`AccessPolicy`] is). `AccessRows` (one per namespace, `MemoryAccessRows` and
//! `SqliteAccessRows`) is the stock one: grants stored in a table of its own, written in the
//! store's write transactions. An embedder with another source of truth (certificates, say)
//! implements [`AccessPolicy`] over the store's snapshot type and never writes a row.

use std::collections::BTreeMap;

use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use futures::future::BoxFuture;
use utils_rs::default;
use utils_rs::prelude::Res;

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

    /// Whether `principal` may read `obj` through an object route whatever parts hold it:
    /// `Granted` permits the route and carries the object's rows in every part (see the
    /// [module docs](self)). Anything else leaves the route to the parts that hold the object,
    /// as [`verdict`](Self::verdict) judges them. A policy that grants by part only answers
    /// `Denied`.
    fn object_verdict(
        &self,
        tx: &Tx,
        obj: &ObjKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send;

    /// Whether the member rows of `obj` may be shown to `principal` at all, even in a part the
    /// policy grants it: the SQLite store drops the rows of an object the policy does not list
    /// from every page it serves, their payloads with them. A part's membership is the same for
    /// every reader of the store, so a policy whose standing depends on who serves the read (not
    /// only on who reads) says so here. The default lists everything a granted part holds.
    fn lists(
        &self,
        _tx: &Tx,
        _obj: &ObjKey,
        _principal: &PeerKey,
    ) -> impl Future<Output = Res<bool>> + Send {
        async { Ok(true) }
    }
}

/// The object-safe form of [`AccessPolicy`]: what a registry of namespaces holds, one policy per
/// namespace, each of its own type. [`AccessPolicy`] cannot be a trait object (its methods return
/// `impl Future`), so this one boxes the futures, and every [`AccessPolicy`] is one by the blanket
/// impl below. A `dyn DynAccessPolicy<Tx>` is itself an [`AccessPolicy`], so the serving paths
/// ([`Judge`]) take either.
///
/// The methods are named apart from [`AccessPolicy`]'s so a call on a concrete policy never
/// finds both.
pub trait DynAccessPolicy<Tx: ?Sized>: Send + Sync {
    fn verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        part: &'a PartKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>>;

    fn object_verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>>;

    fn lists_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<bool>>;

    /// The policy as `Any`, for an embedder that wrote its own policy and needs the concrete
    /// type back (to write its grants, say): see [`downcast_policy`].
    fn as_any(&self) -> &dyn std::any::Any;
}

impl<Tx: ?Sized, P: AccessPolicy<Tx> + 'static> DynAccessPolicy<Tx> for P {
    fn verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        part: &'a PartKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>> {
        Box::pin(self.verdict(tx, part, principal))
    }

    fn object_verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>> {
        Box::pin(self.object_verdict(tx, obj, principal))
    }

    fn lists_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<bool>> {
        Box::pin(self.lists(tx, obj, principal))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl<'p, Tx: ?Sized + Sync> AccessPolicy<Tx> for dyn DynAccessPolicy<Tx> + 'p {
    async fn verdict(&self, tx: &Tx, part: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        self.verdict_boxed(tx, part, principal).await
    }

    async fn object_verdict(&self, tx: &Tx, obj: &ObjKey, principal: &PeerKey) -> Res<Verdict> {
        self.object_verdict_boxed(tx, obj, principal).await
    }

    async fn lists(&self, tx: &Tx, obj: &ObjKey, principal: &PeerKey) -> Res<bool> {
        self.lists_boxed(tx, obj, principal).await
    }
}

/// The concrete policy `T` behind a registered one, or `None` when it is of another type.
pub fn downcast_policy<Tx: ?Sized, T: 'static>(policy: &dyn DynAccessPolicy<Tx>) -> Option<&T> {
    policy.as_any().downcast_ref()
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
    object_memo: BTreeMap<ObjKey, Verdict>,
    listed_memo: BTreeMap<ObjKey, bool>,
}

impl<'a, P: AccessPolicy<Tx> + ?Sized, Tx: ?Sized> Judge<'a, P, Tx> {
    pub fn new(policy: &'a P, tx: &'a Tx, principal: &'a PeerKey) -> Self {
        Self {
            policy,
            tx,
            principal,
            memo: default(),
            object_memo: default(),
            listed_memo: default(),
        }
    }

    /// Whether the policy lists the rows of `obj` to the principal ([`AccessPolicy::lists`]),
    /// asked once per object per round.
    pub async fn lists(&mut self, obj: &ObjKey) -> Res<bool> {
        if let Some(listed) = self.listed_memo.get(obj) {
            return Ok(*listed);
        }
        let listed = self.policy.lists(self.tx, obj, self.principal).await?;
        self.listed_memo.insert(obj.clone(), listed);
        Ok(listed)
    }

    /// The policy's verdict on the object itself ([`AccessPolicy::object_verdict`]), asked once
    /// per object per round.
    pub async fn object_verdict(&mut self, obj: &ObjKey) -> Res<Verdict> {
        if let Some(verdict) = self.object_memo.get(obj) {
            return Ok(*verdict);
        }
        let verdict = self
            .policy
            .object_verdict(self.tx, obj, self.principal)
            .await?;
        self.object_memo.insert(obj.clone(), verdict);
        Ok(verdict)
    }

    /// [`object_verdict`](Self::object_verdict) for a policy that answers without suspending,
    /// as the memory store's must.
    pub fn object_verdict_now(&mut self, obj: &ObjKey) -> Res<Verdict> {
        futures::FutureExt::now_or_never(self.object_verdict(obj))
            .expect("the memory store's policy answers without suspending")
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
