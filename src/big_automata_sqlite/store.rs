//! The store, its namespace handles and its write transaction, and the trait impls that delegate
//! to `write.rs`, `read.rs`, `serve.rs` and `log.rs`.
//!
//! A [`SqlitePartStore`] holds the database's namespaces, each served or local-only and each with
//! its policy; it owns no part. Every part is read and written through a [`NamespacedStore`], the
//! store as it holds one namespace, which implements the part store traits for that namespace
//! alone and puts its `namespace_id` on every statement. Transactions are the store's: one
//! [`SqlitePartTx`] is passed to the handles of any number of namespaces and commits them at one
//! rev.

use big_automata::kit::Clock;
use big_automata::kit::Rng;
use big_automata::long_poll::LongPollHub;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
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
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::RevWatch;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use tokio::sync::watch;

use crate::access::SqliteAccessRows;
use crate::buckets;
use crate::cursors::SqlitePeerCursors;
use crate::interlude::*;
use crate::log;
use crate::okv::Staged;
use crate::read;
use crate::serve;
use crate::serve::Scope;
use crate::sql;
use crate::sqlite::queries;
use crate::write;
use sqlite_rs::SqliteDb;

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

/// The namespaces a store holds, which its transactions resolve names in.
pub(crate) struct Spaces {
    by_name: BTreeMap<Namespace, Arc<Space>>,
    /// What [`PartStoreHost::serve`] answers for a name the store does not hold: it is never
    /// written, and no commit ever moves it.
    refusing: Arc<Space>,
}

impl Spaces {
    pub(crate) fn get(&self, namespace: &Namespace) -> &Arc<Space> {
        self.by_name
            .get(namespace)
            .unwrap_or_else(|| panic!("the store does not hold the namespace {namespace}"))
    }
}

/// The SQLite part store: a set of [namespaces](Namespace), each with its policy `P`
/// ([`SqliteAccessRows`] unless the embedder plugs in another), over one database. Clones share
/// the database handle, the watches and the long-poll hubs. Its parts are read and written through a
/// [handle](Self::ns) on one namespace.
///
/// Open one store per database: the watches and hubs are the store's own, moved by the commits
/// made through it, so two stores over one file would not wake each other's readers.
pub struct SqlitePartStore<D: SqliteDb, P = SqliteAccessRows> {
    pub(crate) db: D,
    spaces: Arc<Spaces>,
    /// Each namespace's policy; `None` for a local-only namespace.
    policies: Arc<BTreeMap<Namespace, Option<Arc<P>>>>,
    /// Where the generations of new parts, and of every part at a re-mint, are drawn.
    rng: Rng,
}

impl<D: SqliteDb, P> Clone for SqlitePartStore<D, P> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            spaces: Arc::clone(&self.spaces),
            policies: Arc::clone(&self.policies),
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
pub struct NamespacedStore<D: SqliteDb, P = SqliteAccessRows> {
    store: SqlitePartStore<D, P>,
    space: Arc<Space>,
    /// `None` for a local-only namespace and for a refusing handle: nothing is asked.
    policy: Option<Arc<P>>,
}

impl<D: SqliteDb, P> Clone for NamespacedStore<D, P> {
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
    spaces: Arc<Spaces>,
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

impl<D: SqliteDb, P> SqlitePartStore<D, P> {
    /// Attach to `db`, applying its migrations if it has not run them, and hold `namespaces`, each
    /// with its policy or local-only: a namespace the database has not seen is registered (and
    /// whether it is served is set to what it is held as here, which is the store's, not the
    /// database's, to decide). `db` must have been registered with
    /// [`MIGRATIONS`](crate::MIGRATIONS) under [`MIGRATION_TABLE`](crate::MIGRATION_TABLE). The
    /// long-poll hubs read `clock`, the embedder's injected time, and a generation draws on its
    /// injected `rng`. Serving reads ask the namespace's policy.
    ///
    /// Opening writes the namespace table, so it takes the database's writer for the length of
    /// the registration.
    pub async fn open(
        db: D,
        clock: Clock,
        rng: Rng,
        namespaces: impl IntoIterator<Item = (Namespace, Holding<P>)>,
    ) -> Res<Self> {
        let namespaces = namespaces.into_iter().collect::<Vec<_>>();
        let tx = db.begin_write().await?;
        let mut ids = Vec::with_capacity(namespaces.len());
        for (name, holding) in &namespaces {
            let served = matches!(holding, Holding::Served(_));
            queries::namespace_register(&tx, name.to_string(), i64::from(served)).await?;
            ids.push(queries::namespace_id(&tx, name.to_string()).await?);
        }
        let rev = sql::rev_from_sql(queries::meta_rev(&tx).await?);
        D::commit(tx).await?;
        let (mut by_name, mut policies) = (BTreeMap::new(), BTreeMap::new());
        for ((name, holding), id) in namespaces.into_iter().zip(ids) {
            let served = matches!(holding, Holding::Served(_));
            let policy = match holding {
                Holding::Served(policy) => Some(Arc::new(policy)),
                Holding::LocalOnly => None,
            };
            let space = Space::new(id, name.clone(), served, Arc::clone(&clock), rev);
            assert!(
                by_name.insert(name.clone(), space).is_none(),
                "the namespace {name} is held twice"
            );
            policies.insert(name, policy);
        }
        Ok(Self {
            db,
            spaces: Arc::new(Spaces {
                by_name,
                refusing: Space::new(
                    -1,
                    Namespace::literal("org.townframe.part.refused"),
                    false,
                    clock,
                    rev,
                ),
            }),
            policies: Arc::new(policies),
            rng,
        })
    }

    /// The handle on `namespace`. A namespace the store does not hold is a programming error: the
    /// embedder names its own namespaces. A name from a remote request goes through
    /// [`PartStoreHost::serve`] instead.
    pub fn ns(&self, namespace: &Namespace) -> NamespacedStore<D, P> {
        NamespacedStore {
            store: self.clone(),
            space: Arc::clone(self.spaces.get(namespace)),
            policy: self.policies[namespace].clone(),
        }
    }

    /// This store with every served namespace asking `policy` instead, over the same database,
    /// watches and long-poll hubs (a commit through either wakes the polls of both). A local-only
    /// namespace has no policy and stays so. For a serving view of the store as one individual
    /// reads it, where the policy depends on who serves.
    pub fn with_policy<Q>(&self, policy: Q) -> SqlitePartStore<D, Q> {
        let policy = Arc::new(policy);
        SqlitePartStore {
            db: self.db.clone(),
            spaces: Arc::clone(&self.spaces),
            policies: Arc::new(
                self.policies
                    .iter()
                    .map(|(name, held)| (name.clone(), held.as_ref().map(|_| Arc::clone(&policy))))
                    .collect(),
            ),
            rng: self.rng.clone(),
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
    fn new(id: i64, name: Namespace, served: bool, clock: Clock, rev: Rev) -> Arc<Self> {
        let (wakeups, _) = watch::channel(rev);
        Arc::new(Self {
            id,
            name,
            served,
            wakeups,
            polls: LongPollHub::new(clock),
        })
    }
}

impl<D: SqliteDb, P> NamespacedStore<D, P> {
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
    pub fn policy(&self) -> Option<&P> {
        self.policy.as_deref()
    }

    /// The store this handle is on.
    pub fn store(&self) -> &SqlitePartStore<D, P> {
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
    fn serving(&self) -> Option<&P> {
        if self.space.served {
            self.policy.as_deref()
        } else {
            None
        }
    }
}

impl<D: SqliteDb> SqlitePartTx<D> {
    /// The namespace `namespace` of the store this transaction is of.
    pub(crate) fn space(&self, namespace: &Namespace) -> &Arc<Space> {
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
        let space = Arc::clone(self.spaces.get(namespace));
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

impl<D: SqliteDb, P: Send + Sync> PartStoreWrite for NamespacedStore<D, P> {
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

impl<D: SqliteDb, P: Send + Sync> PartStoreRead for NamespacedStore<D, P> {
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

impl<D: SqliteDb, P: Send + Sync> RevSource for NamespacedStore<D, P> {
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

impl<D, P> PartStoreHost for SqlitePartStore<D, P>
where
    D: SqliteDb,
    P: AccessPolicy<D::Read> + 'static,
{
    type Serve = NamespacedStore<D, P>;

    fn serve(&self, namespace: &Namespace) -> NamespacedStore<D, P> {
        match self.spaces.by_name.get(namespace) {
            Some(_) => self.ns(namespace),
            None => NamespacedStore {
                store: self.clone(),
                space: Arc::clone(&self.spaces.refusing),
                policy: None,
            },
        }
    }
}

impl<D, P> PartStoreServe for NamespacedStore<D, P>
where
    D: SqliteDb,
    P: AccessPolicy<D::Read>,
{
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
