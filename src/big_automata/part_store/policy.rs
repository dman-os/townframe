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

    /// [`verdict`](Self::verdict) for every one of `parts`, in order. A round asks for all of its
    /// parts at once, so a policy that spends a statement per verdict spends one for the round by
    /// overriding this. The default asks one at a time.
    fn verdicts(
        &self,
        tx: &Tx,
        parts: &[&PartKey],
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Vec<Verdict>>> + Send
    where
        Tx: Sync,
    {
        async move {
            let mut verdicts = Vec::with_capacity(parts.len());
            for part in parts {
                verdicts.push(self.verdict(tx, part, principal).await?);
            }
            Ok(verdicts)
        }
    }

    /// [`object_verdict`](Self::object_verdict) for every one of `objs`, in order (see
    /// [`verdicts`](Self::verdicts)).
    fn object_verdicts(
        &self,
        tx: &Tx,
        objs: &[&ObjKey],
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Vec<Verdict>>> + Send
    where
        Tx: Sync,
    {
        async move {
            let mut verdicts = Vec::with_capacity(objs.len());
            for obj in objs {
                verdicts.push(self.object_verdict(tx, obj, principal).await?);
            }
            Ok(verdicts)
        }
    }

    /// [`lists`](Self::lists) for every one of `objs`, in order (see [`verdicts`](Self::verdicts)).
    fn lists_many(
        &self,
        tx: &Tx,
        objs: &[&ObjKey],
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Vec<bool>>> + Send
    where
        Tx: Sync,
    {
        async move {
            let mut listed = Vec::with_capacity(objs.len());
            for obj in objs {
                listed.push(self.lists(tx, obj, principal).await?);
            }
            Ok(listed)
        }
    }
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

/// Prefetching a round's verdicts in one policy call each, so that the per-key asks that follow
/// are memo hits.
impl<'a, P: AccessPolicy<Tx> + ?Sized, Tx: ?Sized + Sync> Judge<'a, P, Tx> {
    /// Judge every part of `parts` the memo does not hold yet, in one [`AccessPolicy::verdicts`].
    pub async fn prefetch_parts<'k>(
        &mut self,
        parts: impl IntoIterator<Item = &'k PartKey>,
    ) -> Res<()> {
        let mut asked: Vec<&PartKey> = parts
            .into_iter()
            .filter(|part| !self.memo.contains_key(*part))
            .collect();
        asked.sort_unstable();
        asked.dedup();
        if asked.is_empty() {
            return Ok(());
        }
        let verdicts = self
            .policy
            .verdicts(self.tx, &asked, self.principal)
            .await?;
        assert_eq!(verdicts.len(), asked.len(), "one verdict per part asked");
        for (part, verdict) in asked.into_iter().zip(verdicts) {
            self.memo.insert(part.clone(), verdict);
        }
        Ok(())
    }

    /// [`prefetch_parts`](Self::prefetch_parts) for [`AccessPolicy::object_verdicts`].
    pub async fn prefetch_objects<'k>(
        &mut self,
        objs: impl IntoIterator<Item = &'k ObjKey>,
    ) -> Res<()> {
        let mut asked: Vec<&ObjKey> = objs
            .into_iter()
            .filter(|obj| !self.object_memo.contains_key(*obj))
            .collect();
        asked.sort_unstable();
        asked.dedup();
        if asked.is_empty() {
            return Ok(());
        }
        let verdicts = self
            .policy
            .object_verdicts(self.tx, &asked, self.principal)
            .await?;
        assert_eq!(verdicts.len(), asked.len(), "one verdict per object asked");
        for (obj, verdict) in asked.into_iter().zip(verdicts) {
            self.object_memo.insert(obj.clone(), verdict);
        }
        Ok(())
    }

    /// [`prefetch_parts`](Self::prefetch_parts) for [`AccessPolicy::lists_many`].
    pub async fn prefetch_listed<'k>(
        &mut self,
        objs: impl IntoIterator<Item = &'k ObjKey>,
    ) -> Res<()> {
        let mut asked: Vec<&ObjKey> = objs
            .into_iter()
            .filter(|obj| !self.listed_memo.contains_key(*obj))
            .collect();
        asked.sort_unstable();
        asked.dedup();
        if asked.is_empty() {
            return Ok(());
        }
        let listed = self
            .policy
            .lists_many(self.tx, &asked, self.principal)
            .await?;
        assert_eq!(listed.len(), asked.len(), "one answer per object asked");
        for (obj, listed) in asked.into_iter().zip(listed) {
            self.listed_memo.insert(obj.clone(), listed);
        }
        Ok(())
    }
}
