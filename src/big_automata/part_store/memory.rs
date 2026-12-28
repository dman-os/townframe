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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Cursor;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::bucket_summary::BucketSummaryState;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use structstruck::strike;
use tokio::sync::watch;
use utils_rs::default;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::prelude::Res;
use utils_rs::prelude::Uuid;

use crate::kit::Clock;
use crate::long_poll::LongPollHub;
use crate::okv::memory::OkvTable;
use crate::part_store::AuthorizedPage;
use crate::part_store::DynAccessPolicy;
use crate::part_store::Holding;
use crate::part_store::Judge;
use crate::part_store::LeafPage;
use crate::part_store::LogEntry;
use crate::part_store::LogInterest;
use crate::part_store::LogKey;
use crate::part_store::LogRoutes;
use crate::part_store::LogSelector;
use crate::part_store::ObjState;
use crate::part_store::PartStoreHost;
use crate::part_store::PartStoreRead;
use crate::part_store::PartStoreServe;
use crate::part_store::PartStoreWrite;
use crate::part_store::PolicyChange;
use crate::part_store::downcast_policy;
use crate::part_store::log_row_bytes;
use crate::rev::Limits;
use crate::rev::Page;
use crate::rev::RevSource;
use crate::rev::RevWatch;

mod access;
pub use access::MemoryAccessRows;

mod buckets;
mod objects;

/// The state a policy judges in: what the memory store is about to read, under its lock.
pub struct MemoryRead<'a>(&'a State);

/// A namespace's policy as the memory store holds it: of any type that judges in a
/// [`MemoryRead`], shared.
pub type MemoryPolicy = Arc<dyn for<'a> DynAccessPolicy<MemoryRead<'a>>>;

/// A principal's judge of `policy` over `view`: the registered policy judges in a [`MemoryRead`]
/// of any lifetime, and the judge fixes the one of this read.
fn judge<'v, 's>(
    policy: &'v dyn for<'b> DynAccessPolicy<MemoryRead<'b>>,
    view: &'v MemoryRead<'s>,
    principal: &'v PeerKey,
) -> Judge<'v, dyn DynAccessPolicy<MemoryRead<'s>> + 'v, MemoryRead<'s>> {
    Judge::new(policy, view, principal)
}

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
        /// Where generations come from. `None` mints random ones, as every real store must: no
        /// two lives of a part may share one. `Some` counts up from a counter the caller owns, so
        /// a simulation replays the same ones from the same seed; the counter is shared by the
        /// store's snapshots, so a restored store never mints one an earlier one did.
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
                generation: Generation,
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

/// One namespace's parts of the store that every clone, handle and transaction shares.
struct Space {
    name: Namespace,
    /// Whether remote peers may read the namespace at all: fixed when the store is built.
    served: bool,
    /// The namespace's log watch: moved after each commit that stamped one of its rows, outside
    /// the lock, so a write in another namespace never moves it.
    wakeups: watch::Sender<Rev>,
    /// The namespace's long-poll hub: told after each commit that stamped one of its rows,
    /// outside the lock, so a write in another namespace never wakes its polls.
    polls: LongPollHub<LogInterest>,
}

impl Space {
    fn new(name: Namespace, served: bool, clock: Clock, rev: Rev) -> Arc<Self> {
        let (wakeups, _) = watch::channel(rev);
        Arc::new(Self {
            name,
            served,
            wakeups,
            polls: LongPollHub::new(clock),
        })
    }
}

/// The state behind the lock: one [`State`] per namespace, and the one rev they share.
struct Inner {
    /// The rev of the last committed transaction that stamped anything in any namespace. Every
    /// namespace's log is published at it, so a read up to it is valid in all of them.
    rev: Rev,
    states: BTreeMap<Namespace, State>,
}

/// What a store, its handles and its transactions share.
#[derive(Clone)]
struct Shared {
    inner: Arc<surelock::mutex::Mutex<Inner>>,
    spaces: Arc<BTreeMap<Namespace, Arc<Space>>>,
    clock: Clock,
    /// What [`PartStoreHost::serve`] answers for a namespace the store does not hold: it is never
    /// written, and no commit ever moves it.
    refusing: Arc<Space>,
}

/// The in-memory part store: a set of [namespaces](Namespace), each with its policy `P`
/// ([`MemoryAccessRows`] unless the embedder plugs in another). Clones share the store. Its
/// parts are read and written through a [handle](Self::ns) on one namespace.
pub struct MemoryPartStore {
    shared: Shared,
    /// Each namespace's policy; `None` for a local-only namespace.
    policies: Arc<BTreeMap<Namespace, Option<MemoryPolicy>>>,
}

impl Clone for MemoryPartStore {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            policies: Arc::clone(&self.policies),
        }
    }
}

/// A [`MemoryPartStore`] as it holds one namespace: the part store traits over that namespace
/// alone. Clones share the store. Transactions are the store's ([`MemoryPartStore::begin`]), and
/// one transaction can be written through the handles of several namespaces.
///
/// The handle [`MemoryPartStore::serve`] answers for a name the store does not hold serves
/// refusals only and holds no namespace: using its other traits panics.
pub struct NamespacedMemoryStore {
    store: MemoryPartStore,
    space: Arc<Space>,
    /// `None` for a local-only namespace and for a refusing handle: nothing is asked.
    policy: Option<MemoryPolicy>,
}

impl Clone for NamespacedMemoryStore {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            space: Arc::clone(&self.space),
            policy: self.policy.clone(),
        }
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

/// A policy's write, applied once its transaction commits; it says whether it moved any verdict.
type PolicyWrite = Box<dyn FnOnce() -> Option<PolicyChange> + Send>;

/// A transaction on one [`MemoryPartStore`]: staged batches, applied together at
/// [`commit`](Self::commit). Dropping it rolls it back.
pub struct MemoryPartTx {
    shared: Shared,
    staged: Vec<(Namespace, Staged)>,
    /// The policies' writes, applied in order after the state commits; each says whether it moved
    /// any verdict.
    policy_writes: Vec<(Namespace, PolicyWrite)>,
    /// Policy changes the embedder told, for the polls once the commit is in place.
    told: Vec<(Namespace, PolicyChange)>,
}

impl MemoryPartStore {
    /// A store holding `namespaces`, each with its policy or local-only. Its long-poll hubs read
    /// `clock`. `mints` is where generations come from: `None` mints random ones, as every real
    /// store must (no two lives of a part may share one), `Some` counts up from a counter the
    /// caller owns, so a simulation replays the same ones from the same seed; the counter is
    /// shared by the store's snapshots, so a restored store never mints one an earlier one did.
    pub fn new(
        clock: Clock,
        mints: Option<Arc<std::sync::atomic::AtomicU64>>,
        namespaces: impl IntoIterator<Item = (Namespace, Holding<MemoryPolicy>)>,
    ) -> Self {
        let (mut states, mut spaces, mut policies) =
            (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for (name, holding) in namespaces {
            let served = matches!(holding, Holding::Served(_));
            let policy = match holding {
                Holding::Served(policy) => Some(policy),
                Holding::LocalOnly => None,
            };
            assert!(
                states
                    .insert(
                        name.clone(),
                        State {
                            mints: mints.clone(),
                            ..default()
                        }
                    )
                    .is_none(),
                "the namespace {name} is held twice"
            );
            spaces.insert(
                name.clone(),
                Space::new(name.clone(), served, Arc::clone(&clock), 0),
            );
            policies.insert(name, policy);
        }
        Self {
            shared: Shared {
                inner: Arc::new(surelock::mutex::Mutex::new(Inner { rev: 0, states })),
                spaces: Arc::new(spaces),
                refusing: Space::new(
                    Namespace::literal("org.townframe.part.refused"),
                    false,
                    Arc::clone(&clock),
                    0,
                ),
                clock,
            },
            policies: Arc::new(policies),
        }
    }

    /// A store holding `namespaces`, its long-polls running on the wall clock and its generations
    /// random.
    pub fn open(namespaces: impl IntoIterator<Item = (Namespace, Holding<MemoryPolicy>)>) -> Self {
        Self::new(Arc::new(crate::kit::Instant::now), None, namespaces)
    }

    /// The handle on `namespace`. A namespace the store does not hold is a programming error: the
    /// embedder names its own namespaces. A name from a remote request goes through
    /// [`PartStoreHost::serve`] instead.
    pub fn ns(&self, namespace: &Namespace) -> NamespacedMemoryStore {
        let space = self
            .shared
            .spaces
            .get(namespace)
            .unwrap_or_else(|| panic!("the store does not hold the namespace {namespace}"));
        NamespacedMemoryStore {
            store: self.clone(),
            space: Arc::clone(space),
            policy: self.policies[namespace].clone(),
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
}

impl MemoryPartStore {
    /// A store holding `namespaces`, each served under its own [`MemoryAccessRows`].
    pub fn served(namespaces: impl IntoIterator<Item = Namespace>) -> Self {
        Self::open(namespaces.into_iter().map(|name| {
            let rows = MemoryAccessRows::new(name.clone());
            (name, Holding::Served(Arc::new(rows) as MemoryPolicy))
        }))
    }

    /// A copy of the store that shares nothing with it, the generations and the grants
    /// included: the files of a backup. Restoring one is replacing the store with it; call
    /// [`remint_generations`](PartStoreWrite::remint_generations) on each namespace of the restored
    /// store to tell its peers that the log went back.
    pub fn snapshot(&self) -> Self {
        let inner = surelock::key::lock_scope(|key| {
            let (inner, _key) = key.lock(&self.shared.inner);
            Inner {
                rev: inner.rev,
                states: inner.states.clone(),
            }
        });
        let spaces = self
            .shared
            .spaces
            .iter()
            .map(|(name, space)| {
                (
                    name.clone(),
                    Space::new(
                        name.clone(),
                        space.served,
                        Arc::clone(&self.shared.clock),
                        inner.rev,
                    ),
                )
            })
            .collect();
        Self {
            shared: Shared {
                inner: Arc::new(surelock::mutex::Mutex::new(inner)),
                spaces: Arc::new(spaces),
                clock: Arc::clone(&self.shared.clock),
                refusing: Space::new(
                    self.shared.refusing.name.clone(),
                    false,
                    Arc::clone(&self.shared.clock),
                    0,
                ),
            },
            policies: Arc::new(
                self.policies
                    .iter()
                    .map(|(name, policy)| {
                        (
                            name.clone(),
                            policy.as_ref().map(|policy| {
                                // The store owns the stock rows and copies them. Any other policy's source of
                                // truth is the embedder's, so the copy shares it.
                                match downcast_policy::<_, MemoryAccessRows>(&**policy) {
                                    Some(rows) => Arc::new(rows.snapshot()) as MemoryPolicy,
                                    None => Arc::clone(policy),
                                }
                            }),
                        )
                    })
                    .collect(),
            ),
        }
    }
}

impl NamespacedMemoryStore {
    /// The handle on this namespace of a [snapshot](MemoryPartStore::snapshot) of the whole store.
    pub fn snapshot(&self) -> Self {
        self.store.snapshot().ns(&self.space.name)
    }
}

impl NamespacedMemoryStore {
    /// The namespace's access policy; `None` for a local-only namespace, which has none.
    pub fn policy<T: 'static>(&self) -> Option<&T> {
        self.policy
            .as_deref()
            .and_then(|policy| downcast_policy(policy))
    }

    /// The namespace this handle is on.
    pub fn namespace(&self) -> &Namespace {
        &self.space.name
    }

    fn with_state<R>(&self, inspect: impl FnOnce(&State) -> R) -> R {
        surelock::key::lock_scope(|key| {
            let (inner, _key) = key.lock(&self.store.shared.inner);
            inspect(
                inner
                    .states
                    .get(&self.space.name)
                    .expect("a handle that is not the refusing one holds its namespace"),
            )
        })
    }

    fn stage(&self, tx: &mut MemoryPartTx, staged: Staged) {
        assert!(
            Arc::ptr_eq(&tx.shared.inner, &self.store.shared.inner),
            "a transaction was used on another part store"
        );
        tx.staged.push((self.space.name.clone(), staged));
    }

    /// Start a transaction of the store this handle is on. It is the store's, not the namespace's: the
    /// handles of other namespaces of the same store can write through it too.
    pub fn begin(&self) -> MemoryPartTx {
        self.store.begin()
    }

    fn latest(&self) -> Rev {
        surelock::key::lock_scope(|key| key.lock(&self.store.shared.inner).0.rev)
    }

    /// Whether this handle asks `policy` for a serving read: not when it is local-only, which the
    /// store refuses itself.
    fn serving(&self) -> Option<&(dyn for<'a> DynAccessPolicy<MemoryRead<'a>> + 'static)> {
        if self.space.served {
            self.policy.as_deref()
        } else {
            None
        }
    }
}

impl PartStoreHost for MemoryPartStore {
    type Serve = NamespacedMemoryStore;

    fn serve(&self, namespace: &Namespace) -> NamespacedMemoryStore {
        match self.shared.spaces.get(namespace) {
            Some(_) => self.ns(namespace),
            None => NamespacedMemoryStore {
                store: self.clone(),
                space: Arc::clone(&self.shared.refusing),
                policy: None,
            },
        }
    }
}

impl MemoryPartTx {
    /// Stage a write of `namespace`'s policy: `apply` runs when the transaction commits, after
    /// its state is in place and before any poll is told, in the order staged; it says whether it
    /// moved any verdict, and the change is told to the namespace's parked polls. A rolled-back
    /// transaction never runs it.
    pub fn stage_policy(
        &mut self,
        namespace: &Namespace,
        apply: impl FnOnce() -> Option<PolicyChange> + Send + 'static,
    ) {
        self.policy_writes
            .push((namespace.clone(), Box::new(apply)));
    }

    /// Tell `namespace`'s parked polls that the policy changed, once this transaction commits: for
    /// a policy whose source is written elsewhere in the same commit.
    pub fn policy_changed(&mut self, namespace: &Namespace, change: PolicyChange) {
        self.told.push((namespace.clone(), change));
    }

    /// Apply every staged batch at once, in every namespace it touched, at one rev. Returns the rev
    /// that stamped the changed log rows, or `None` when no row changed (and then no rev is
    /// consumed and no watch moves).
    pub fn commit(self) -> Option<Rev> {
        let Self {
            shared,
            staged,
            policy_writes,
            mut told,
        } = self;
        let stamped = surelock::key::lock_scope(|key| {
            let (mut inner, _key) = key.lock(&shared.inner);
            let rev = inner.rev + 1;
            let mut wrote = false;
            for (namespace, batch) in staged {
                wrote |= inner
                    .states
                    .get_mut(&namespace)
                    .expect("a staged batch names a namespace the store holds")
                    .apply(rev, batch);
            }
            // A part dropped after rows of it were stamped leaves nothing stamped.
            let stamped = inner
                .states
                .iter_mut()
                .map(|(namespace, state)| (namespace.clone(), std::mem::take(&mut state.stamped)))
                .filter(|(_, rows)| !rows.is_empty())
                .collect::<Vec<_>>();
            if !wrote || stamped.is_empty() {
                assert!(stamped.is_empty(), "rows were stamped by no batch");
                return None;
            }
            // Every namespace's log moves to the new rev, the ones that wrote nothing too: the
            // rev is the store's, and a read of any namespace up to it is valid.
            for state in inner.states.values_mut() {
                state.log.publish(rev);
            }
            inner.rev = rev;
            Some((rev, stamped))
        });
        // After the lock is released: a woken reader must find the commit in place, the policies'
        // writes included.
        told.extend(
            policy_writes
                .into_iter()
                .filter_map(|(namespace, apply)| Some((namespace, apply()?))),
        );
        let rev = stamped.map(|(rev, namespaces)| {
            for (namespace, mut rows) in namespaces {
                let space = &shared.spaces[&namespace];
                space.wakeups.send_replace(rev);
                // A transaction can stamp one key twice (an add then a remove): the log keeps
                // one row.
                rows.sort_unstable();
                rows.dedup();
                let mut changes = BTreeMap::<LogInterest, u64>::new();
                for key in &rows {
                    for interest in LogInterest::of_row(key) {
                        *changes.entry(interest).or_default() += 1;
                    }
                }
                space.polls.committed(rev, changes);
            }
            rev
        });
        for (namespace, change) in told {
            shared.spaces[&namespace].polls.poked(change.interests());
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

    /// The part's row, created with a new generation if the part was not known.
    fn ensure_part(&mut self, part: &PartKey) {
        if !self.parts.contains_key(part) {
            let generation = self.mint_generation();
            self.parts.insert(
                part.clone(),
                PartRow {
                    generation,
                    latest_cursor: 0,
                },
            );
        }
    }

    fn mint_generation(&self) -> Generation {
        match &self.mints {
            None => Generation::from_random_bytes(crate::kit::Rng::os().bytes()),
            Some(mints) => Generation(Uuid::from_u128(u128::from(
                mints.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1,
            ))),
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
impl PartStoreWrite for NamespacedMemoryStore {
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

    fn remint_generations(&self) -> impl Future<Output = Res<()>> + Send {
        surelock::key::lock_scope(|key| {
            let (mut inner, _key) = key.lock(&self.store.shared.inner);
            let state = inner
                .states
                .get_mut(&self.space.name)
                .expect("a handle that is not the refusing one holds its namespace");
            let parts = state.parts.keys().cloned().collect::<Vec<_>>();
            for part in parts {
                let minted = state.mint_generation();
                state
                    .parts
                    .get_mut(&part)
                    .expect(ERROR_IMPOSSIBLE)
                    .generation = minted;
            }
        });
        std::future::ready(Ok(()))
    }
}

impl PartStoreRead for NamespacedMemoryStore {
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

impl RevSource for NamespacedMemoryStore {
    type Key = LogKey;
    type Value = LogEntry;
    type Selector = LogSelector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        std::future::ready(Ok(self.latest()))
    }

    /// Copies one bounded page of the log out under the lock, applying the route rule for
    /// removals with the `added_at` the members table keeps.
    ///
    /// Unauthorized: every selected row, whoever asks. For the store's local consumers; a
    /// responder serves a peer through [`PartStoreServe::read_authorized`].
    fn read(
        &self,
        selector: &LogSelector,
        after: &Cursor<LogKey>,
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
        RevWatch::new(self.space.wakeups.subscribe())
    }
}

impl PartStoreServe for NamespacedMemoryStore {
    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        std::future::ready(Ok(self.latest()))
    }

    /// The namespace's log watch: the one [`RevSource::watch`] hands out.
    fn watch(&self) -> RevWatch {
        RevWatch::new(self.space.wakeups.subscribe())
    }

    fn long_poll(&self) -> LongPollHub<LogInterest> {
        self.space.polls.clone()
    }

    /// Judges every route and copies the rows and their payloads out in one critical section,
    /// so a commit (a revocation included) lands either wholly before the read or wholly after
    /// it. A namespace that is not served refuses every route without asking a policy.
    fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> impl Future<Output = Res<()>> + Send {
        let Some(policy) = self.serving() else {
            page.refuse(routes, until);
            return std::future::ready(Ok(()));
        };
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = judge(policy, &view, principal);
            state.read_authorized(&mut judge, routes, after, until, limits, page)
        }))
    }

    fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> impl Future<Output = Res<Vec<Option<PartSummary>>>> + Send {
        let Some(policy) = self.serving() else {
            return std::future::ready(Ok(vec![None; parts.len()]));
        };
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = judge(policy, &view, principal);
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
        let Some(policy) = self.serving() else {
            return std::future::ready(Ok(vec![None; objs.len()]));
        };
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = judge(policy, &view, principal);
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
        let Some(policy) = self.serving() else {
            return std::future::ready(Ok(None));
        };
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = judge(policy, &view, principal);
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
        let Some(policy) = self.serving() else {
            return std::future::ready(Ok(None));
        };
        std::future::ready(self.with_state(|state| {
            let view = MemoryRead(state);
            let mut judge = judge(policy, &view, principal);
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
