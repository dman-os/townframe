//! The store, its namespace handles and its write transaction, and the trait impls that delegate
//! to `write.rs`, `read.rs`, `serve.rs` and `log.rs`.
//!
//! A [`SqlitePartStore`] holds the database's namespaces, each served or local-only and each with
//! its policy; it owns no part. Every part is read and written through a [`NamespacedStore`], the
//! store as it holds one namespace, which implements the part store traits for that namespace
//! alone and puts its `namespace_id` on every statement. Transactions are the store's: one
//! [`SqlitePartTx`] is passed to the handles of any number of namespaces and commits them at one
//! rev.
//!
//! The namespaces are a registry the store reads at request time: [`SqlitePartStore::add_namespace`]
//! holds one after the store is open (an embedder that builds a namespace's policy from something it
//! can only make once the store exists), and a service that resolves a remote's namespace name through
//! [`PartStoreHost::serve`] serves it from the next request with no restart. A serving view that
//! must judge one namespace differently per reader ([`SqlitePartStore::with_policy_for`]) replaces that
//! namespace's policy alone.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::Rng;
use big_automata::long_poll::LongPollHub;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
use big_automata::part_store::DynAccessPolicy;
use big_automata::part_store::Holding;
use big_automata::part_store::LeafPage;
use big_automata::part_store::LogEntry;
use big_automata::part_store::LogInterest;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::ObjState;
use big_automata::part_store::PartStoreHost;
use big_automata::part_store::PartStoreRead;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::PolicyChange;
use big_automata::part_store::SharedPolicy;
use big_automata::part_store::downcast_policy;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::RevWatch;
use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use sqlite_rs::SqliteDb;
use tokio::sync::watch;
use utils_rs::default;
use utils_rs::prelude::Res;

use crate::buckets;
use crate::cursors::SqlitePeerCursors;
use crate::log;
use crate::okv::Staged;
use crate::read;
use crate::serve;
use crate::serve::Scope;
use crate::sql;
use crate::sqlite::queries;
use crate::write;

/// One namespace of the store, as every clone, handle and transaction shares it.
pub(crate) struct Space {
    /// The `namespace_id` every row of the namespace carries. It never leaves the database's own
    /// tables and this process: a namespace is named on the wire by its [`Namespace`].
    pub(crate) id: i64,
    pub(crate) name: Namespace,
    /// Whether remote peers may read the namespace at all: fixed when the store was opened.
    served: bool,
    /// The namespace's log watch, moved after each commit that stamped one of its rows is visible
    /// to readers, so a write in another namespace never moves it.
    wakeups: watch::Sender<Rev>,
    /// The namespace's long-poll hub, told after each commit that stamped one of its rows is
    /// visible, with what the commit stamped there, and after a change of its policy: a write in
    /// another namespace never wakes its polls.
    polls: LongPollHub<LogInterest>,
}

/// A namespace's policy as the store holds it: of any type, over the store's read snapshot.
type Policy<D> = SharedPolicy<<D as SqliteDb>::Read>;

/// What a registered namespace is: its shared state and its policy (`None` for a local-only one).
struct Entry<D: SqliteDb> {
    space: Arc<Space>,
    policy: Option<Policy<D>>,
}

/// The namespaces a store holds, which its transactions resolve names in. A namespace can be
/// added after the store opened ([`SqlitePartStore::add_namespace`]), so the registry is read at
/// request time, never captured: a serving path that resolves a remote's namespace name here sees
/// one added after it started.
pub(crate) struct Spaces<D: SqliteDb> {
    /// Held across no await: a lookup clones the entry's two `Arc`s out.
    by_name: std::sync::RwLock<BTreeMap<Namespace, Entry<D>>>,
    /// What [`PartStoreHost::serve`] answers for a name the store does not hold: it is never
    /// written, and no commit ever moves it.
    refusing: Arc<Space>,
    /// The clock a namespace's long-poll hub reads, for namespaces added late.
    clock: Clock,
}

impl<D: SqliteDb> Spaces<D> {
    fn lookup(&self, namespace: &Namespace) -> Option<(Arc<Space>, Option<Policy<D>>)> {
        self.by_name
            .read()
            .expect("the namespace registry is never poisoned: nothing panics holding it")
            .get(namespace)
            .map(|entry| (Arc::clone(&entry.space), entry.policy.clone()))
    }

    pub(crate) fn get(&self, namespace: &Namespace) -> Arc<Space> {
        self.lookup(namespace)
            .unwrap_or_else(|| panic!("the store does not hold the namespace {namespace}"))
            .0
    }
}

/// The SQLite part store: a set of [namespaces](Namespace), each with a policy of its own (of
/// any type: [`SqliteAccessRows`] is the stock one) or local-only, over one database. Clones
/// share the database handle, the registry, the watches and the long-poll hubs. Its parts are
/// read and written through a [handle](Self::ns) on one namespace.
///
/// Open one store per database: the watches and hubs are the store's own, moved by the commits
/// made through it, so two stores over one file would not wake each other's readers.
pub struct SqlitePartStore<D: SqliteDb> {
    pub(crate) db: D,
    spaces: Arc<Spaces<D>>,
    /// Policies this view of the store asks instead of the registered ones, by namespace
    /// ([`with_policy_for`](Self::with_policy_for)).
    overrides: Arc<BTreeMap<Namespace, Policy<D>>>,
    /// Where the generations of new parts, and of every part at a re-mint, are drawn.
    rng: Rng,
}

impl<D: SqliteDb> Clone for SqlitePartStore<D> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            spaces: Arc::clone(&self.spaces),
            overrides: Arc::clone(&self.overrides),
            rng: self.rng.clone(),
        }
    }
}

/// A [`SqlitePartStore`] as it holds one namespace: the part store traits over that namespace
/// alone. Clones share the store. Its transactions are the store's, so one transaction can be
/// written through the handles of several namespaces.
///
/// The handle [`PartStoreHost::serve`] answers for a name the store does not hold serves
/// refusals only and holds no namespace: using its other traits panics.
pub struct NamespacedStore<D: SqliteDb> {
    store: SqlitePartStore<D>,
    space: Arc<Space>,
    /// `None` for a local-only namespace and for a refusing handle: nothing is asked.
    policy: Option<Policy<D>>,
}

impl<D: SqliteDb> Clone for NamespacedStore<D> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            space: Arc::clone(&self.space),
            policy: self.policy.clone(),
        }
    }
}

/// A write transaction: the database's writer, held from [`SqlitePartStore::begin`] until
/// [`commit`](Self::commit) or [`rollback`](Self::rollback); dropping it rolls it back.
pub struct SqlitePartTx<D: SqliteDb> {
    spaces: Arc<Spaces<D>>,
    pub(crate) tx: D::Write,
    /// The rev every row this transaction stamps gets, in every namespace: the log's rev at
    /// `begin`, plus one.
    rev: Rev,
    /// Where the generations of the parts this transaction makes come from.
    rng: Rng,
    /// The log rows this transaction has stamped, by namespace, which each namespace's hub is told
    /// of at commit. A transaction can stamp one key twice (an add then a remove): the log keeps
    /// one row.
    stamped: BTreeMap<i64, (Arc<Space>, BTreeSet<LogKey>)>,
    /// Changes of a namespace's access policy this transaction made, which its hub is told of at
    /// commit ([`policy_changed`](Self::policy_changed)).
    told: Vec<(Arc<Space>, PolicyChange)>,
    /// The okv tables this transaction has written, by namespace: their watches move after the
    /// commit, and never for a rollback (the map is dropped with the transaction).
    pub(crate) okv: BTreeMap<i64, Staged>,
}

impl<D: SqliteDb> SqlitePartStore<D> {
    /// Attach to `db`, applying its migrations if it has not run them, and hold `namespaces`, each
    /// with its policy or local-only: a namespace the database has not seen is registered (and
    /// whether it is served is set to what it is held as here, which is the store's, not the
    /// database's, to decide). `db` must have been registered with
    /// [`MIGRATIONS`](crate::MIGRATIONS) under [`MIGRATION_TABLE`](crate::MIGRATION_TABLE). The
    /// long-poll hubs read `clock`, the embedder's injected time, and a generation draws on its
    /// injected `rng`. Serving reads ask the namespace's policy. Policies are of any type
    /// ([`Holding::served`]); more namespaces can be held later ([`add_namespace`](Self::add_namespace)).
    ///
    /// Opening writes the namespace table, so it takes the database's writer for the length of
    /// the registration.
    pub async fn open(
        db: D,
        clock: Clock,
        rng: Rng,
        namespaces: impl IntoIterator<Item = (Namespace, Holding<Policy<D>>)>,
    ) -> Res<Self> {
        let namespaces = namespaces.into_iter().collect::<Vec<_>>();
        let tx = db.begin_write().await?;
        let mut ids = Vec::with_capacity(namespaces.len());
        for (name, holding) in &namespaces {
            ids.push(register::<D>(&tx, name, holding).await?);
        }
        let rev = sql::rev_from_sql(queries::meta_rev(&tx).await?);
        D::commit(tx).await?;
        let mut by_name = BTreeMap::new();
        for ((name, holding), id) in namespaces.into_iter().zip(ids) {
            let entry = Entry::new(id, &name, holding, &clock, rev);
            assert!(
                by_name.insert(name.clone(), entry).is_none(),
                "the namespace {name} is held twice"
            );
        }
        Ok(Self {
            db,
            spaces: Arc::new(Spaces {
                by_name: std::sync::RwLock::new(by_name),
                refusing: Space::new(
                    -1,
                    Namespace::literal("org.townframe.part.refused"),
                    false,
                    &clock,
                    rev,
                ),
                clock,
            }),
            overrides: default(),
            rng,
        })
    }

    /// Hold `namespace` from now on and return its handle: registered in the database, and in
    /// the registry every clone and view of the store, and every serving path built over it,
    /// reads at request time, so a remote's request for it is answered from the next one, with no
    /// restart. For an embedder that builds the policy from something it can only make after the
    /// store is open (a policy that reads another namespace of this store, say).
    ///
    /// Holding a name again as it is already held (served or local-only alike) returns its handle
    /// and keeps the policy it was first registered with. Holding it as the other kind is a
    /// programming error and panics: whether a namespace is served is fixed for the life of the
    /// store.
    pub async fn add_namespace(
        &self,
        namespace: Namespace,
        holding: Holding<Policy<D>>,
    ) -> Res<NamespacedStore<D>> {
        if let Some(held) = self.spaces.lookup(&namespace) {
            return Ok(self.same_holding(&namespace, &holding, held));
        }
        let tx = self.db.begin_write().await?;
        let id = register::<D>(&tx, &namespace, &holding).await?;
        let rev = sql::rev_from_sql(queries::meta_rev(&tx).await?);
        D::commit(tx).await?;
        let mut by_name = self
            .spaces
            .by_name
            .write()
            .expect("the namespace registry is never poisoned: nothing panics holding it");
        // Another caller can have added it while this one was in the database.
        if let Some(entry) = by_name.get(&namespace) {
            let held = (Arc::clone(&entry.space), entry.policy.clone());
            drop(by_name);
            return Ok(self.same_holding(&namespace, &holding, held));
        }
        let entry = Entry::new(id, &namespace, holding, &self.spaces.clock, rev);
        let held = (Arc::clone(&entry.space), entry.policy.clone());
        by_name.insert(namespace, entry);
        drop(by_name);
        Ok(self.handle(held))
    }

    /// The handle on an already-held namespace, asserting it is held as `holding` says.
    fn same_holding(
        &self,
        namespace: &Namespace,
        holding: &Holding<Policy<D>>,
        held: (Arc<Space>, Option<Policy<D>>),
    ) -> NamespacedStore<D> {
        assert_eq!(
            held.0.served,
            matches!(holding, Holding::Served(_)),
            "the namespace {namespace} is already held as the other kind (served or local-only)"
        );
        self.handle(held)
    }

    /// The handle on `namespace`. A namespace the store does not hold is a programming error: the
    /// embedder names its own namespaces. A name from a remote request goes through
    /// [`PartStoreHost::serve`] instead.
    pub fn ns(&self, namespace: &Namespace) -> NamespacedStore<D> {
        let held = self
            .spaces
            .lookup(namespace)
            .unwrap_or_else(|| panic!("the store does not hold the namespace {namespace}"));
        self.handle(held)
    }

    /// A handle on a held namespace, asking this view's override of its policy if it has one.
    fn handle(&self, (space, policy): (Arc<Space>, Option<Policy<D>>)) -> NamespacedStore<D> {
        let policy = self.overrides.get(&space.name).cloned().or(policy);
        NamespacedStore {
            store: self.clone(),
            space,
            policy,
        }
    }

    /// This store with `namespace` asking `policy` instead of the one it was registered with,
    /// over the same database, registry, watches and long-poll hubs (a commit through either
    /// wakes the polls of both, and a namespace added to either is held by both). Every other
    /// namespace keeps the policy it has. For a serving view of the store as one individual reads
    /// it, where one namespace's policy depends on who serves.
    ///
    /// `namespace` must be held served: a local-only one has no policy to replace.
    pub fn with_policy_for(
        &self,
        namespace: &Namespace,
        policy: impl AccessPolicy<D::Read> + 'static,
    ) -> Self {
        let (space, _) = self
            .spaces
            .lookup(namespace)
            .unwrap_or_else(|| panic!("the store does not hold the namespace {namespace}"));
        assert!(
            space.served,
            "the namespace {namespace} is local-only: it has no policy to replace"
        );
        let mut overrides = (*self.overrides).clone();
        overrides.insert(namespace.clone(), Arc::new(policy));
        Self {
            overrides: Arc::new(overrides),
            ..self.clone()
        }
    }

    /// Start a write transaction. It holds the database's writer until it ends.
    pub async fn begin(&self) -> Res<SqlitePartTx<D>> {
        let tx = self.db.begin_write().await?;
        self.adopt(tx).await
    }

    /// Make a write transaction that someone else began, and may have written through (a routed
    /// keyhive operation does), the part store's. It holds the writer as [`begin`](Self::begin)'s
    /// does. `tx` must be a writer transaction of this store's database.
    pub async fn adopt(&self, tx: D::Write) -> Res<SqlitePartTx<D>> {
        let rev = sql::rev_from_sql(queries::meta_rev(&tx).await?) + 1;
        Ok(SqlitePartTx {
            spaces: Arc::clone(&self.spaces),
            tx,
            rng: self.rng.clone(),
            rev,
            stamped: BTreeMap::new(),
            told: Vec::new(),
            okv: BTreeMap::new(),
        })
    }
}

impl Space {
    fn new(id: i64, name: Namespace, served: bool, clock: &Clock, rev: Rev) -> Arc<Self> {
        let (wakeups, _) = watch::channel(rev);
        Arc::new(Self {
            id,
            name,
            served,
            wakeups,
            polls: LongPollHub::new(Arc::clone(clock)),
        })
    }
}

impl<D: SqliteDb> Entry<D> {
    fn new(
        id: i64,
        name: &Namespace,
        holding: Holding<Policy<D>>,
        clock: &Clock,
        rev: Rev,
    ) -> Self {
        let (served, policy) = match holding {
            Holding::Served(policy) => (true, Some(policy)),
            Holding::LocalOnly => (false, None),
        };
        Self {
            space: Space::new(id, name.clone(), served, clock, rev),
            policy,
        }
    }
}

/// Record `name` in the database as held as `holding` says, and return its `namespace_id`.
async fn register<D: SqliteDb>(
    tx: &D::Write,
    name: &Namespace,
    holding: &Holding<Policy<D>>,
) -> Res<i64> {
    let served = matches!(holding, Holding::Served(_));
    queries::namespace_register(tx, name.to_string(), i64::from(served)).await?;
    Ok(queries::namespace_id(tx, name.to_string()).await?)
}

impl<D: SqliteDb> NamespacedStore<D> {
    /// The namespace this handle is on.
    pub fn namespace(&self) -> &Namespace {
        &self.space.name
    }

    /// The `namespace_id` the namespace's rows carry in this database: for an embedder's own
    /// statements over the part store's tables, which must name the namespace they read. It is
    /// local to the database and never goes on a wire.
    pub fn namespace_id(&self) -> i64 {
        self.space.id
    }

    /// The namespace's access policy; `None` for a local-only namespace, which has none.
    /// The namespace's policy as the concrete `T` it was registered as; `None` for a
    /// local-only namespace, which has none, and when the policy is of another type. For the
    /// embedder that owns the policy and writes through it (the stock one's grants).
    pub fn policy<T: 'static>(&self) -> Option<&T> {
        self.policy.as_deref().and_then(downcast_policy)
    }

    /// The store this handle is on.
    pub fn store(&self) -> &SqlitePartStore<D> {
        &self.store
    }

    /// Start a write transaction of the store this handle is on ([`SqlitePartStore::begin`]).
    pub async fn begin(&self) -> Res<SqlitePartTx<D>> {
        self.store.begin().await
    }

    /// Make a write transaction someone else began the part store.s ([`SqlitePartStore::adopt`]).
    pub async fn adopt(&self, tx: D::Write) -> Res<SqlitePartTx<D>> {
        self.store.adopt(tx).await
    }

    /// The driver's peer cursors of this namespace's peers' parts, in the same database.
    pub fn peer_cursors(&self) -> SqlitePeerCursors<D> {
        SqlitePeerCursors::new(self.store.db.clone(), self.space.id)
    }

    /// The objects' states as `tx` sees them: its own earlier writes included, the writer held. For
    /// a decision that must be made against what this transaction commits, such as which parts an
    /// object joins because another object is in them.
    pub async fn obj_states_in(
        &self,
        tx: &SqlitePartTx<D>,
        objs: &[ObjKey],
    ) -> Res<Vec<Option<ObjState>>> {
        read::obj_states(&tx.tx, self.space.id, objs).await
    }

    /// The member count of `part` as `tx` sees it: its own earlier writes included, the writer held.
    /// A caller that holds the writer must read through it: a snapshot of its own (the trait's
    /// `member_count`) waits for the writer, and on a database with one connection that wait never
    /// ends.
    pub async fn member_count_in(&self, tx: &SqlitePartTx<D>, part: &PartKey) -> Res<u64> {
        read::member_count(&tx.tx, self.space.id, part).await
    }

    /// One read snapshot for the duration of `D::end_read`.
    async fn snapshot(&self) -> Res<D::Read> {
        Ok(self.store.db.begin_read().await?)
    }

    /// The policy a serving read asks, or `None` where the store refuses itself: a local-only
    /// namespace, and the refusing handle.
    fn serving(&self) -> Option<&dyn DynAccessPolicy<D::Read>> {
        if self.space.served {
            self.policy.as_deref()
        } else {
            None
        }
    }
}

impl<D: SqliteDb> SqlitePartTx<D> {
    /// The namespace `namespace` of the store this transaction is of.
    pub(crate) fn space(&self, namespace: &Namespace) -> Arc<Space> {
        self.spaces.get(namespace)
    }

    /// Commit every staged batch, in every namespace, at once. Returns the rev that stamped the
    /// changed log rows, or `None` when no row changed (then no rev is consumed and no watch
    /// moves).
    pub async fn commit(self) -> Res<Option<Rev>> {
        let Self {
            spaces: _,
            tx,
            rng: _,
            rev,
            stamped,
            told,
            okv,
        } = self;
        let stamped = stamped
            .into_values()
            .filter(|(_, rows)| !rows.is_empty())
            .collect::<Vec<_>>();
        if !stamped.is_empty() {
            queries::set_meta_rev(&tx, sql::rev_to_sql(rev)).await?;
        }
        D::commit(tx).await?;
        // After the commit is visible: a woken reader must find it in place.
        for (space, rows) in &stamped {
            space.wakeups.send_replace(rev);
            let mut changes = BTreeMap::<LogInterest, u64>::new();
            for key in rows {
                for interest in LogInterest::of_row(key) {
                    *changes.entry(interest).or_default() += 1;
                }
            }
            space.polls.committed(rev, changes);
        }
        // After the commit is visible, like the rows' own wake: a woken poll re-judges against
        // the policy as committed.
        for (space, change) in told {
            space.polls.poked(change.interests());
        }
        for staged in okv.into_values() {
            staged.publish();
        }
        Ok((!stamped.is_empty()).then_some(rev))
    }

    /// `namespace`'s access policy changed in this transaction in a way that may move verdicts of
    /// `change`'s polls: they wake when it commits, never when it rolls back. A policy whose
    /// source is written in this transaction tells it here (the stock one does so on every grant
    /// and revocation that changes a row); so does a driver that adds the certificates a policy
    /// reads.
    pub fn policy_changed(&mut self, namespace: &Namespace, change: PolicyChange) {
        let space = self.spaces.get(namespace);
        self.told.push((space, change));
    }

    /// Where the generations of the parts this transaction makes are drawn.
    pub(crate) fn rng(&self) -> &Rng {
        &self.rng
    }

    /// The write transaction itself, so the other stores of the database can write through it
    /// (their `_in` entry points take a transaction the caller owns) and everything commits
    /// with this transaction's [`commit`](Self::commit) or goes with its rollback.
    pub fn executor(&self) -> &D::Write {
        &self.tx
    }

    pub async fn rollback(self) -> Res<()> {
        D::rollback(self.tx).await?;
        Ok(())
    }

    /// Record what a batch of `space` stamped.
    fn stamp(&mut self, space: &Arc<Space>, rows: Vec<LogKey>) {
        self.stamped
            .entry(space.id)
            .or_insert_with(|| (Arc::clone(space), BTreeSet::new()))
            .1
            .extend(rows);
    }
}

impl<D: SqliteDb> PartStoreWrite for NamespacedStore<D> {
    type Tx = SqlitePartTx<D>;

    async fn ensure_parts(&self, tx: &mut SqlitePartTx<D>, parts: &[PartKey]) -> Res<()> {
        write::ensure_parts(&tx.tx, self.space.id, &tx.rng, parts).await
    }

    async fn set_payloads(
        &self,
        tx: &mut SqlitePartTx<D>,
        payloads: Vec<(ObjKey, ObjPayload)>,
    ) -> Res<()> {
        // Digests first: a payload with no canonical form refuses the whole batch before a
        // row is written.
        let digested = payloads
            .into_iter()
            .map(|(obj, payload)| {
                let digest = PayloadDigest::of(&payload)?;
                Ok((obj, payload, digest))
            })
            .collect::<Res<Vec<_>>>()?;
        let stamped = write::set_payloads(&tx.tx, self.space.id, tx.rev, digested).await?;
        tx.stamp(&self.space, stamped);
        Ok(())
    }

    async fn add_members(
        &self,
        tx: &mut SqlitePartTx<D>,
        members: &[(ObjKey, PartKey)],
    ) -> Res<()> {
        let stamped = write::add_members(&tx.tx, self.space.id, &tx.rng, tx.rev, members).await?;
        tx.stamp(&self.space, stamped);
        Ok(())
    }

    async fn remove_members(
        &self,
        tx: &mut SqlitePartTx<D>,
        members: &[(ObjKey, PartKey)],
    ) -> Res<()> {
        let stamped = write::remove_members(&tx.tx, self.space.id, tx.rev, members).await?;
        tx.stamp(&self.space, stamped);
        Ok(())
    }

    async fn drop_payloads(&self, tx: &mut SqlitePartTx<D>, objs: &[ObjKey]) -> Res<()> {
        write::drop_payloads(&tx.tx, self.space.id, objs).await
    }

    async fn drop_part(&self, tx: &mut SqlitePartTx<D>, part: &PartKey) -> Res<()> {
        write::drop_part(&tx.tx, self.space.id, part).await?;
        // Rows this transaction stamped and now erased were never a change for anyone: no rev
        // for them, and no poll woken by them.
        if let Some((_, rows)) = tx.stamped.get_mut(&self.space.id) {
            rows.retain(|LogKey::Member { part: row_part, .. }| row_part != part);
        }
        Ok(())
    }

    /// Its own write transaction, taken and committed here: the store's one writer, so it waits
    /// for an open [`SqlitePartTx`] and must not be called while holding one. It sets the
    /// namespace's part rows' generations and nothing else, so no rev is consumed and no watch
    /// stays put; another namespace's parts keep theirs.
    async fn remint_generations(&self) -> Res<()> {
        let tx = self.store.db.begin_write().await?;
        write::remint_generations(&tx, self.space.id, &self.store.rng).await?;
        D::commit(tx).await?;
        Ok(())
    }
}

/// Run `$body` against a fresh read snapshot named `$reader`, then end the snapshot. An error
/// drops it, which rolls it back.
macro_rules! snapshot {
    ($self:ident, $reader:ident => $body:expr) => {{
        let $reader = $self.snapshot().await?;
        let answer = $body;
        D::end_read($reader).await?;
        answer
    }};
}

impl<D: SqliteDb> PartStoreRead for NamespacedStore<D> {
    async fn obj_states(&self, objs: &[ObjKey]) -> Res<Vec<Option<ObjState>>> {
        Ok(snapshot!(self, reader => read::obj_states(&reader, self.space.id, objs).await?))
    }

    async fn bucket_summaries(&self, part: &PartKey, ids: &[BuckId]) -> Res<Vec<BucketSummary>> {
        Ok(snapshot!(self, reader => buckets::summaries(&reader, self.space.id, part, ids).await?))
    }

    async fn member_count(&self, part: &PartKey) -> Res<u64> {
        Ok(snapshot!(self, reader => read::member_count(&reader, self.space.id, part).await?))
    }

    async fn partless_objects(&self, limit: usize, after: Option<&ObjKey>) -> Res<Vec<ObjKey>> {
        Ok(
            snapshot!(self, reader => read::partless_objects(&reader, self.space.id, limit, after).await?),
        )
    }
}

impl<D: SqliteDb> RevSource for NamespacedStore<D> {
    type Key = LogKey;
    type Value = LogEntry;
    type Selector = LogSelector;

    /// The rev of the whole store's log: shared by its namespaces, so a read of this namespace up
    /// to it is valid.
    async fn latest_rev(&self) -> Res<Rev> {
        Ok(snapshot!(self, reader => read::latest_rev(&reader).await?))
    }

    /// Unauthorized: every selected row of the namespace, whoever asks. For the store's local
    /// consumers; a responder serves a peer through [`PartStoreServe::read_authorized`].
    async fn read(
        &self,
        selector: &LogSelector,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut Page<LogKey, LogEntry>,
    ) -> Res<()> {
        assert!(
            after.rev < until || (after.rev == until && after.key.is_some()),
            "empty read window after {after:?} until {until}"
        );
        snapshot!(self, reader => {
            let latest = read::latest_rev(&reader).await?;
            assert!(until <= latest, "read until {until} past the committed rev {latest}");
            log::read_selected(&reader, self.space.id, selector, after, until, limits, page).await?;
        });
        Ok(())
    }

    fn watch(&self) -> RevWatch {
        RevWatch::new(self.space.wakeups.subscribe())
    }
}

impl<D: SqliteDb> PartStoreHost for SqlitePartStore<D> {
    type Serve = NamespacedStore<D>;

    /// Resolves `namespace` in the registry as it is now, so a namespace added after the service
    /// was built is served from the next request.
    fn serve(&self, namespace: &Namespace) -> NamespacedStore<D> {
        match self.spaces.lookup(namespace) {
            Some(held) => self.handle(held),
            None => NamespacedStore {
                store: self.clone(),
                space: Arc::clone(&self.spaces.refusing),
                policy: None,
            },
        }
    }
}

impl<D: SqliteDb> PartStoreServe for NamespacedStore<D> {
    async fn latest_rev(&self) -> Res<Rev> {
        RevSource::latest_rev(self).await
    }

    /// The namespace's log watch: the one [`RevSource::watch`] hands out.
    fn watch(&self) -> RevWatch {
        RevSource::watch(self)
    }

    fn long_poll(&self) -> LongPollHub<LogInterest> {
        self.space.polls.clone()
    }

    async fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> Res<()> {
        let Some(policy) = self.serving() else {
            page.refuse(routes, until);
            return Ok(());
        };
        snapshot!(self, reader => {
            let mut scope = Scope::new(&reader, self.space.id, policy, principal);
            serve::read_authorized(&mut scope, routes, after, until, limits, page).await?;
        });
        Ok(())
    }

    async fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> Res<Vec<Option<PartSummary>>> {
        let Some(policy) = self.serving() else {
            return Ok(vec![None; parts.len()]);
        };
        Ok(snapshot!(self, reader => {
            let mut scope = Scope::new(&reader, self.space.id, policy, principal);
            serve::part_summaries(&mut scope, parts).await?
        }))
    }

    async fn readable_obj_states(
        &self,
        principal: &PeerKey,
        objs: &[ObjKey],
    ) -> Res<Vec<Option<ObjState>>> {
        let Some(policy) = self.serving() else {
            return Ok(vec![None; objs.len()]);
        };
        Ok(snapshot!(self, reader => {
            let mut scope = Scope::new(&reader, self.space.id, policy, principal);
            serve::readable_obj_states(&mut scope, objs).await?
        }))
    }

    async fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> Res<Option<Vec<BucketSummary>>> {
        let Some(policy) = self.serving() else {
            return Ok(None);
        };
        Ok(snapshot!(self, reader => {
            let mut scope = Scope::new(&reader, self.space.id, policy, principal);
            serve::bucket_list(&mut scope, part, from, to_level, since, limit).await?
        }))
    }

    async fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> Res<Option<Vec<LeafPage>>> {
        let Some(policy) = self.serving() else {
            return Ok(None);
        };
        Ok(snapshot!(self, reader => {
            let mut scope = Scope::new(&reader, self.space.id, policy, principal);
            serve::bucket_leaves(&mut scope, part, bucks, since, limit, byte_budget)
                .await?
        }))
    }
}
