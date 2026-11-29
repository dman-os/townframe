//! In-memory part store.
//!
//! One `surelock` mutex over one relational state: plain `BTreeMap` tables, shaped like the
//! SQLite tables they stand for, and the log as an embedded [`OkvTable`]. Every operation is one
//! synchronous critical section: a read copies its answer out, a commit applies every write of
//! the transaction and stamps the log in one go. Nothing holds the lock across an await.
//!
//! A [`MemoryPartTx`] only stages its batches; it takes no lock and reads nothing, so it cannot
//! conflict. Its commit applies the batches in the order they were staged, to the state as it is
//! at commit, and then (after releasing the lock) moves the log's watch if any row was stamped.
//!
//! The store is built over its [`AccessPolicy`], which it asks inside the critical section of
//! every serving read, with a [`MemoryRead`] of the state it is about to read. A policy's own
//! writes ride the transaction as [staged policy changes](MemoryPartTx::stage_policy): applied
//! when it commits, after the state, and told to parked polls once in place.

use tokio::sync::watch;

use crate::interlude::*;
use crate::kit::Clock;
use crate::long_poll::LongPollHub;
use crate::okv::memory::OkvTable;
use crate::part_store::AccessPolicy;
use crate::part_store::AuthorizedPage;
use crate::part_store::Generation;
use crate::part_store::Incarnation;
use crate::part_store::Judge;
use crate::part_store::LeafPage;
use crate::part_store::LogEntry;
use crate::part_store::LogInterest;
use crate::part_store::LogKey;
use crate::part_store::LogRoutes;
use crate::part_store::LogSelector;
use crate::part_store::ObjPayload;
use crate::part_store::ObjState;
use crate::part_store::PartStoreRead;
use crate::part_store::PartStoreServe;
use crate::part_store::PartStoreWrite;
use crate::part_store::PartSummary;
use crate::part_store::PayloadDigest;
use crate::part_store::PolicyChange;
use crate::part_store::bucket_summary::BucketSummary;
use crate::part_store::bucket_summary::BucketSummaryState;
use crate::part_store::log_row_bytes;
use crate::rev::Limits;
use crate::rev::Page;
use crate::rev::Rev;
use crate::rev::RevSource;
use crate::rev::RevWatch;

mod access;
mod buckets;
mod objects;

pub use access::MemoryAccessRows;

/// The state a policy judges in: what the memory store is about to read, under its lock.
pub struct MemoryRead<'a>(&'a State);

impl MemoryRead<'_> {
    /// Whether the store knows the part: a member row or a grant created it.
    pub fn knows_part(&self, part: &PartKey) -> bool {
        self.0.parts.contains_key(part)
    }
}

strike! {
    /// The state behind the lock. The log is the truth for membership; `members` and `buckets`
    /// are indexes over it, written by the same functions that write the log.
    #[derive(Default, Clone)]
    struct State {
        /// The store's [`Generation`]; every summary carries it.
        generation: Generation,
        /// Where incarnations come from, as the store's generations do (see
        /// [`MemoryPartStore`]'s `mints`).
        mints: Option<Arc<std::sync::atomic::AtomicU64>>,
        /// `Member` rows, stamped with the global cursor.
        log: OkvTable<LogKey, LogEntry>,
        objs: BTreeMap<ObjKey,
            #[derive(Clone)]
            struct ObjRow {
            payload: ObjPayload,
            /// Computed when the payload was written.
            digest: PayloadDigest,
        }>,
        parts: BTreeMap<PartKey,
            #[derive(Clone)]
            struct PartRow {
                /// The life of the part: minted when its row is created, gone with the row.
                incarnation: Incarnation,
                /// The rev of the part's latest member row; 0 for none (see
                /// `PartSummary::latest_cursor`).
                latest_cursor: Rev,
            }
        >,
        /// Every object with a member row in a part, live or removed, keyed by the part and
        /// the object's deepest bucket index so a bucket's members are one range.
        members: BTreeSet<(PartKey, u16, ObjKey)>,
        /// Memberships added before the object had a payload: no log row, no bucket entry.
        pending: BTreeSet<(ObjKey, PartKey)>,
        /// Each part's bucket summaries, every level, maintained per transition.
        buckets: BTreeMap<(PartKey, BuckId), BucketSummaryState>,
        /// Scratch for an object's parts while its rows are rewritten.
        part_buf: Vec<PartKey>,
        /// The log rows the commit in progress has stamped, for the long-poll hub.
        stamped: Vec<LogKey>,
    }
}

/// What a store and its transactions share.
#[derive(Clone)]
struct Shared {
    state: Arc<surelock::mutex::Mutex<State>>,
    /// The log's watch: moved after each stamping commit, outside the lock.
    wakeups: watch::Sender<Rev>,
    /// The long-poll hub: told after each stamping commit, outside the lock.
    polls: LongPollHub<LogInterest>,
}

/// The in-memory part store, over its access policy `P`: [`MemoryAccessRows`] unless the embedder
/// plugs in another. Clones share the store.
#[derive(Clone)]
pub struct MemoryPartStore<P = MemoryAccessRows> {
    shared: Shared,
    policy: P,
    /// Where generations come from. `None` mints random ones, as every real store must: no two
    /// stores may share a generation. `Some` counts up from a counter the caller owns, so a
    /// simulation replays the same generations from the same seed; the counter is shared by the
    /// store's snapshots, so a restored store never mints a generation an earlier one did.
    mints: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl Default for MemoryPartStore {
    /// A new, empty store over [`MemoryAccessRows`] with a freshly minted generation, whose
    /// long-polls run on the wall clock.
    fn default() -> Self {
        Self::build(None, Arc::new(crate::kit::Instant::now), default())
    }
}

/// One staged batch.
enum Staged {
    EnsureParts(Vec<PartKey>),
    /// Each payload with its digest, computed while staging so the hashing stays outside the
    /// lock and a payload with no canonical form is refused before anything is staged.
    SetPayloads(Vec<(ObjKey, ObjPayload, PayloadDigest)>),
    AddMembers(Vec<(ObjKey, PartKey)>),
    RemoveMembers(Vec<(ObjKey, PartKey)>),
    DropPayloads(Vec<ObjKey>),
    DropPart(PartKey),
}

/// A transaction on one [`MemoryPartStore`]: staged batches, applied together at
/// [`commit`](Self::commit). Dropping it rolls it back.
pub struct MemoryPartTx {
    shared: Shared,
    staged: Vec<Staged>,
    /// The policy's writes, applied in order after the state commits; each says whether it moved
    /// any verdict.
    policy_writes: Vec<Box<dyn FnOnce() -> Option<PolicyChange> + Send>>,
    /// Policy changes the embedder told, for the polls once the commit is in place.
    told: Vec<PolicyChange>,
}

impl MemoryPartStore {
    /// A new, empty store whose long-poll hub reads `clock`: for tests that own time.
    pub fn with_clock(clock: Clock) -> Self {
        Self::build(None, clock, default())
    }

    /// A new, empty store whose generations are `1`, `2`, ... drawn from `mints`, which every
    /// store of one simulated peer shares. For deterministic simulations; a real store mints
    /// random generations ([`Default`]).
    pub fn deterministic(mints: Arc<std::sync::atomic::AtomicU64>) -> Self {
        Self::build(Some(mints), Arc::new(crate::kit::Instant::now), default())
    }

    /// A copy of the store that shares nothing with it, the generation and the grants included:
    /// the files of a backup. Restoring one is replacing the store with it; call
    /// [`mint_generation`](PartStoreWrite::mint_generation) on the restored store to tell its
    /// peers that the log went back.
    pub fn snapshot(&self) -> Self {
        let state = self.with_state(State::clone);
        let (wakeups, _) = watch::channel(state.log.rev());
        Self {
            shared: Shared {
                state: Arc::new(surelock::mutex::Mutex::new(state)),
                wakeups,
                polls: LongPollHub::new(self.shared.polls.clock()),
            },
            policy: self.policy.snapshot(),
            mints: self.mints.clone(),
        }
    }
}

impl<P> MemoryPartStore<P> {
    /// A new, empty store over `policy`, whose long-polls run on the wall clock.
    pub fn with_policy(policy: P) -> Self {
        Self::build(None, Arc::new(crate::kit::Instant::now), policy)
    }

    fn build(mints: Option<Arc<std::sync::atomic::AtomicU64>>, clock: Clock, policy: P) -> Self {
        let (wakeups, _) = watch::channel(0);
        let state = State {
            generation: Self::mint_from(mints.as_deref()),
            mints: mints.clone(),
            ..default()
        };
        Self {
            shared: Shared {
                state: Arc::new(surelock::mutex::Mutex::new(state)),
                wakeups,
                polls: LongPollHub::new(clock),
            },
            policy,
            mints,
        }
    }

    /// The access policy the store asks.
    pub fn policy(&self) -> &P {
        &self.policy
    }

    fn mint(&self) -> Generation {
        Self::mint_from(self.mints.as_deref())
    }

    fn mint_from(mints: Option<&std::sync::atomic::AtomicU64>) -> Generation {
        match mints {
            None => Generation::mint(&crate::kit::Rng::os()),
            Some(mints) => Generation(Uuid::from_u128(u128::from(
                mints.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1,
            ))),
        }
    }

    /// Start a transaction. It takes no lock.
    pub fn begin(&self) -> MemoryPartTx {
        MemoryPartTx {
            shared: self.shared.clone(),
            staged: default(),
            policy_writes: default(),
            told: default(),
        }
    }

    fn with_state<R>(&self, inspect: impl FnOnce(&State) -> R) -> R {
        surelock::key::lock_scope(|key| {
            let (state, _key) = key.lock(&self.shared.state);
            inspect(&state)
        })
    }

    fn stage(&self, tx: &mut MemoryPartTx, staged: Staged) {
        assert!(
            Arc::ptr_eq(&tx.shared.state, &self.shared.state),
            "a transaction was used on another part store"
        );
        tx.staged.push(staged);
    }
}

impl MemoryPartTx {
    /// Stage a write of the store's policy: `apply` runs when the transaction commits, after its
    /// state is in place and before any poll is told, in the order staged; it says whether it
    /// moved any verdict, and the change is told to the parked polls. A rolled-back transaction
    /// never runs it.
    pub fn stage_policy(&mut self, apply: impl FnOnce() -> Option<PolicyChange> + Send + 'static) {
        self.policy_writes.push(Box::new(apply));
    }

    /// Tell the parked polls that the policy changed, once this transaction commits: for a
    /// policy whose source is written elsewhere in the same commit.
    pub fn policy_changed(&mut self, change: PolicyChange) {
        self.told.push(change);
    }

    /// Apply every staged batch at once. Returns the rev that stamped the changed log rows, or
    /// `None` when no row changed (and then no rev is consumed and the watch stays put).
    pub fn commit(self) -> Option<Rev> {
        let Self {
            shared: store,
            staged,
            policy_writes,
            mut told,
        } = self;
        let stamped = surelock::key::lock_scope(|key| {
            let (mut state, _key) = key.lock(&store.state);
            let rev = state.log.rev() + 1;
            let mut stamped = false;
            for batch in staged {
                stamped |= state.apply(rev, batch);
            }
            // A part dropped after rows of it were stamped leaves nothing stamped.
            if !stamped || state.stamped.is_empty() {
                assert!(state.stamped.is_empty(), "rows were stamped by no batch");
                return None;
            }
            state.log.publish(rev);
            Some((rev, std::mem::take(&mut state.stamped)))
        });
        // After the lock is released: a woken reader must find the commit in place, the policy's
        // writes included.
        told.extend(policy_writes.into_iter().filter_map(|apply| apply()));
        let rev = stamped.map(|(rev, rows)| {
            store.wakeups.send_replace(rev);
            // A transaction can stamp one key twice (an add then a remove): the log keeps one row.
            let mut rows = rows;
            rows.sort_unstable();
            rows.dedup();
            let mut changes = BTreeMap::<LogInterest, u64>::new();
            for key in &rows {
                for interest in key.interests() {
                    *changes.entry(interest).or_default() += 1;
                }
            }
            store.polls.committed(rev, changes);
            rev
        });
        for change in told {
            store.polls.poked(change.interests());
        }
        rev
    }
}

impl State {
    /// Apply one batch at `rev`. Returns whether it wrote any log row.
    fn apply(&mut self, rev: Rev, batch: Staged) -> bool {
        match batch {
            Staged::EnsureParts(parts) => {
                for part in parts {
                    self.ensure_part(&part);
                }
                false
            }
            Staged::SetPayloads(payloads) => self.set_payloads(rev, payloads),
            Staged::AddMembers(members) => self.add_members(rev, &members),
            Staged::RemoveMembers(members) => self.remove_members(rev, &members),
            Staged::DropPayloads(objs) => {
                self.drop_payloads(&objs);
                false
            }
            Staged::DropPart(part) => {
                self.drop_part(&part);
                false
            }
        }
    }

    /// The part's row, created with a new incarnation if the part was not known.
    fn ensure_part(&mut self, part: &PartKey) {
        if !self.parts.contains_key(part) {
            let incarnation = match &self.mints {
                None => Incarnation::mint(&crate::kit::Rng::os()),
                Some(mints) => Incarnation(Uuid::from_u128(u128::from(
                    mints.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1,
                ))),
            };
            self.parts.insert(
                part.clone(),
                PartRow {
                    incarnation,
                    latest_cursor: 0,
                },
            );
        }
    }

    /// Write one log row at `rev`. A member row moves its part's cursor, and creates the part
    /// row if the part was not known.
    fn stamp(&mut self, rev: Rev, key: LogKey, value: Option<LogEntry>) {
        let LogKey::Member { part, .. } = &key;
        self.ensure_part(part);
        self.parts
            .get_mut(part)
            .expect(ERROR_IMPOSSIBLE)
            .latest_cursor = rev;
        self.stamped.push(key.clone());
        self.log.write(rev, key, value);
    }
}

// Every operation is one synchronous critical section, so the memory store does its work when
// called and hands back a ready future. Staging only records the batch.
impl<P: Send + Sync> PartStoreWrite for MemoryPartStore<P> {
    type Tx = MemoryPartTx;

    fn ensure_parts(
        &self,
        tx: &mut MemoryPartTx,
        parts: &[PartKey],
    ) -> impl Future<Output = Res<()>> + Send {
        self.stage(tx, Staged::EnsureParts(parts.to_vec()));
        std::future::ready(Ok(()))
    }

    fn set_payloads(
        &self,
        tx: &mut MemoryPartTx,
        payloads: Vec<(ObjKey, ObjPayload)>,
    ) -> impl Future<Output = Res<()>> + Send {
        let digested = payloads
            .into_iter()
            .map(|(obj, payload)| {
                let digest = PayloadDigest::of(&payload)?;
                Ok((obj, payload, digest))
            })
            .collect::<Res<Vec<_>>>();
        std::future::ready(digested.map(|payloads| self.stage(tx, Staged::SetPayloads(payloads))))
    }

    fn add_members(
        &self,
        tx: &mut MemoryPartTx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.stage(tx, Staged::AddMembers(members.to_vec()));
        std::future::ready(Ok(()))
    }

    fn remove_members(
        &self,
        tx: &mut MemoryPartTx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.stage(tx, Staged::RemoveMembers(members.to_vec()));
        std::future::ready(Ok(()))
    }

    fn drop_payloads(
        &self,
        tx: &mut MemoryPartTx,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<()>> + Send {
        self.stage(tx, Staged::DropPayloads(objs.to_vec()));
        std::future::ready(Ok(()))
    }

    fn drop_part(
        &self,
        tx: &mut MemoryPartTx,
        part: &PartKey,
    ) -> impl Future<Output = Res<()>> + Send {
        self.stage(tx, Staged::DropPart(part.clone()));
        std::future::ready(Ok(()))
    }

    fn mint_generation(&self) -> impl Future<Output = Res<Generation>> + Send {
        let minted = self.mint();
        surelock::key::lock_scope(|key| {
            let (mut state, _key) = key.lock(&self.shared.state);
            state.generation = minted;
        });
        std::future::ready(Ok(minted))
    }
}

impl<P: Send + Sync> PartStoreRead for MemoryPartStore<P> {
    fn obj_states(
        &self,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send {
        std::future::ready(Ok(
            self.with_state(|state| objs.iter().map(|obj| state.obj_state(obj)).collect())
        ))
    }

    fn bucket_summaries(
        &self,
        part: &PartKey,
        ids: &[BuckId],
    ) -> impl Future<Output = Res<Vec<BucketSummary>>> + Send {
        std::future::ready(Ok(
            self.with_state(|state| state.bucket_summaries(part, ids))
        ))
    }

    fn member_count(&self, part: &PartKey) -> impl Future<Output = Res<u64>> + Send {
        std::future::ready(Ok(self.with_state(|state| state.member_count(part))))
    }

    fn partless_objects(
        &self,
        limit: usize,
        after: Option<&ObjKey>,
    ) -> impl Future<Output = Res<Vec<ObjKey>>> + Send {
        std::future::ready(Ok(
            self.with_state(|state| state.partless_objects(limit, after))
        ))
    }
}

impl<P: Send + Sync> RevSource for MemoryPartStore<P> {
    type Key = LogKey;
    type Value = LogEntry;
    type Selector = LogSelector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        std::future::ready(Ok(self.with_state(|state| state.log.rev())))
    }

    /// Copies one bounded page of the log out under the lock, applying the route rule for
    /// removals with the `added_at` the members table keeps.
    ///
    /// Unauthorized: every selected row, whoever asks. For the store's local consumers; a
    /// responder serves a peer through [`PartStoreServe::read_authorized`].
    fn read(
        &self,
        selector: &LogSelector,
        after: Rev,
        until: Rev,
        limits: Limits,
        page: &mut Page<LogKey, LogEntry>,
    ) -> impl Future<Output = Res<()>> + Send {
        self.with_state(|state| {
            state.log.read_into(
                |key, rev, _value| selector.selects(key, rev),
                log_row_bytes,
                after,
                until,
                limits,
                page,
            );
        });
        std::future::ready(Ok(()))
    }

    fn watch(&self) -> RevWatch {
        RevWatch::new(self.shared.wakeups.subscribe())
    }
}

impl<P: Send + Sync + for<'a> AccessPolicy<MemoryRead<'a>>> PartStoreServe for MemoryPartStore<P> {
    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        std::future::ready(Ok(self.with_state(|state| state.log.rev())))
    }

    /// The log's own watch: the one [`RevSource::watch`] hands out.
    fn watch(&self) -> RevWatch {
        RevWatch::new(self.shared.wakeups.subscribe())
    }

    fn long_poll(&self) -> LongPollHub<LogInterest> {
        self.shared.polls.clone()
    }

    fn generation(&self) -> impl Future<Output = Res<Generation>> + Send {
        std::future::ready(Ok(self.with_state(|state| state.generation)))
    }

    /// Judges every route and copies the rows and their payloads out in one critical section,
    /// so a commit (a revocation included) lands either wholly before the read or wholly after
    /// it.
    fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: Rev,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> impl Future<Output = Res<()>> + Send {
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = Judge::new(&self.policy, &view, principal);
            state.read_authorized(&mut judge, routes, after, until, limits, page)
        }))
    }

    fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> impl Future<Output = Res<Vec<Option<PartSummary>>>> + Send {
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = Judge::new(&self.policy, &view, principal);
            parts
                .iter()
                .map(|(part, since)| {
                    Ok(judge
                        .grants_now(part)?
                        .then(|| state.part_summary(part, *since)))
                })
                .collect()
        }))
    }

    fn readable_obj_states(
        &self,
        principal: &PeerKey,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send {
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = Judge::new(&self.policy, &view, principal);
            objs.iter()
                .map(|obj| state.readable_obj_state(&mut judge, obj))
                .collect()
        }))
    }

    fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> impl Future<Output = Res<Option<Vec<BucketSummary>>>> + Send {
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = Judge::new(&self.policy, &view, principal);
            Ok(judge
                .grants_now(part)?
                .then(|| state.bucket_list(part, from, to_level, since, limit)))
        }))
    }

    fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> impl Future<Output = Res<Option<Vec<LeafPage>>>> + Send {
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = Judge::new(&self.policy, &view, principal);
            Ok(judge.grants_now(part)?.then(|| {
                bucks
                    .iter()
                    .map(|(buck, after)| {
                        state.bucket_leaves(part, *buck, after.as_ref(), since, limit, byte_budget)
                    })
                    .collect()
            }))
        }))
    }
}
