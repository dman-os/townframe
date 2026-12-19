//! The store handle, its write transaction, and the trait impls that delegate to `write.rs`,
//! `read.rs`, `serve.rs` and `log.rs`.

use big_automata::kit::Clock;
use big_automata::kit::Rng;
use big_automata::long_poll::LongPollHub;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
use big_automata::part_store::Judge;
use big_automata::part_store::LeafPage;
use big_automata::part_store::LogEntry;
use big_automata::part_store::LogInterest;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::ObjState;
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
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use tokio::sync::watch;

use crate::access::SqliteAccessRows;
use crate::buckets;
use crate::interlude::*;
use crate::log;
use crate::okv::Staged;
use crate::read;
use crate::serve;
use crate::sql;
use crate::sqlite::queries;
use crate::write;
use sqlite_rs::SqliteDb;

/// The SQLite part store over its access policy `P`: [`SqliteAccessRows`] unless the embedder
/// plugs in another. Clones share the database handle and the watch.
///
/// Open one store per database: the watch is the store's own, moved by the commits made
/// through it, so two stores over one file would not wake each other's readers.
pub struct SqlitePartStore<D: SqliteDb, P = SqliteAccessRows> {
    pub(crate) db: D,
    /// The log's watch, moved after each stamping commit is visible to readers.
    wakeups: Arc<watch::Sender<Rev>>,
    /// The long-poll hub, told after each stamping commit is visible, with what the commit
    /// stamped, and after a change of policy.
    polls: LongPollHub<LogInterest>,
    /// Where the generations of new parts, and of every part at a re-mint, are drawn.
    rng: Rng,
    /// Asked inside every serving read's snapshot.
    policy: P,
}

impl<D: SqliteDb, P: Clone> Clone for SqlitePartStore<D, P> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            wakeups: Arc::clone(&self.wakeups),
            polls: self.polls.clone(),
            rng: self.rng.clone(),
            policy: self.policy.clone(),
        }
    }
}

/// A write transaction: the database's writer, held from [`SqlitePartStore::begin`] until
/// [`commit`](Self::commit) or [`rollback`](Self::rollback); dropping it rolls it back.
pub struct SqlitePartTx<D: SqliteDb> {
    wakeups: Arc<watch::Sender<Rev>>,
    polls: LongPollHub<LogInterest>,
    pub(crate) tx: D::Write,
    /// The rev every row this transaction stamps gets: the log's rev at `begin`, plus one.
    rev: Rev,
    /// Where the generations of the parts this transaction makes come from.
    rng: Rng,
    /// The log rows this transaction has stamped, which the hub is told of at commit. A
    /// transaction can stamp one key twice (an add then a remove): the log keeps one row.
    stamped: BTreeSet<LogKey>,
    /// Changes of the access policy this transaction made, which the hub is told of at commit
    /// ([`policy_changed`](Self::policy_changed)).
    told: Vec<PolicyChange>,
    /// The okv tables this transaction has written, by namespace: their watches move after the
    /// commit, and never for a rollback (the map is dropped with the transaction).
    pub(crate) okv: BTreeMap<i64, Staged>,
}

impl<D: SqliteDb, P: Clone> SqlitePartStore<D, P> {
    /// Attach to `db`, applying its migrations if it has not run them. `db` must have been
    /// registered with [`MIGRATIONS`](crate::MIGRATIONS) under
    /// [`MIGRATION_TABLE`](crate::MIGRATION_TABLE). The long-poll hub reads `clock`, the
    /// embedder's injected time, and a generation draws on its injected `rng`. Serving
    /// reads ask `policy`.
    pub async fn open(db: D, clock: Clock, rng: Rng, policy: P) -> Res<Self> {
        let reader = db.begin_read().await?;
        let rev = queries::meta_rev(&reader).await?;
        D::end_read(reader).await?;
        let (wakeups, _) = watch::channel(sql::rev_from_sql(rev));
        Ok(Self {
            db,
            wakeups: Arc::new(wakeups),
            polls: LongPollHub::new(clock),
            rng,
            policy,
        })
    }

    /// The access policy the store asks.
    pub fn policy(&self) -> &P {
        &self.policy
    }

    /// This store as another policy reads it: the same database, log watch and long-poll hub (a
    /// commit through either wakes the polls of both), asking `policy`.
    pub fn with_policy<Q>(&self, policy: Q) -> SqlitePartStore<D, Q> {
        SqlitePartStore {
            db: self.db.clone(),
            wakeups: Arc::clone(&self.wakeups),
            polls: self.polls.clone(),
            rng: self.rng.clone(),
            policy,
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
            wakeups: Arc::clone(&self.wakeups),
            polls: self.polls.clone(),
            tx,
            rng: self.rng.clone(),
            rev,
            stamped: BTreeSet::new(),
            told: Vec::new(),
            okv: BTreeMap::new(),
        })
    }

    /// The objects' states as `tx` sees them: its own earlier writes included, the writer held. For
    /// a decision that must be made against what this transaction commits, such as which parts an
    /// object joins because another object is in them.
    pub async fn obj_states_in(
        &self,
        tx: &SqlitePartTx<D>,
        objs: &[ObjKey],
    ) -> Res<Vec<Option<ObjState>>> {
        read::obj_states(&tx.tx, objs).await
    }

    /// The member count of `part` as `tx` sees it: its own earlier writes included, the writer held.
    /// A caller that holds the writer must read through it: a snapshot of its own (the trait's
    /// `member_count`) waits for the writer, and on a database with one connection that wait never
    /// ends.
    pub async fn member_count_in(&self, tx: &SqlitePartTx<D>, part: &PartKey) -> Res<u64> {
        read::member_count(&tx.tx, part).await
    }

    /// One read snapshot for the duration of `D::end_read`.
    async fn snapshot(&self) -> Res<D::Read> {
        Ok(self.db.begin_read().await?)
    }
}

impl<D: SqliteDb> SqlitePartTx<D> {
    /// Commit every staged batch at once. Returns the rev that stamped the changed log rows, or
    /// `None` when no row changed (then no rev is consumed and the watch stays put).
    pub async fn commit(self) -> Res<Option<Rev>> {
        let Self {
            wakeups,
            polls,
            tx,
            rng: _,
            rev,
            stamped,
            told,
            okv,
        } = self;
        if !stamped.is_empty() {
            queries::set_meta_rev(&tx, sql::rev_to_sql(rev)).await?;
        }
        D::commit(tx).await?;
        if !stamped.is_empty() {
            // After the commit is visible: a woken reader must find it in place.
            wakeups.send_replace(rev);
            let mut changes = BTreeMap::<LogInterest, u64>::new();
            for key in &stamped {
                for interest in LogInterest::of_row(key) {
                    *changes.entry(interest).or_default() += 1;
                }
            }
            polls.committed(rev, changes);
        }
        // After the commit is visible, like the rows' own wake: a woken poll re-judges against
        // the policy as committed.
        for change in told {
            polls.poked(change.interests());
        }
        for staged in okv.into_values() {
            staged.publish();
        }
        Ok((!stamped.is_empty()).then_some(rev))
    }

    /// The access policy changed in this transaction in a way that may move verdicts of
    /// `change`'s polls: they wake when it commits, never when it rolls back. A policy whose
    /// source is written in this transaction tells it here (the stock one does so on every grant
    /// and revocation that changes a row); so does a driver that adds the certificates a policy
    /// reads.
    pub fn policy_changed(&mut self, change: PolicyChange) {
        self.told.push(change);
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
}

impl<D: SqliteDb, P: Clone + Send + Sync> PartStoreWrite for SqlitePartStore<D, P> {
    type Tx = SqlitePartTx<D>;

    async fn ensure_parts(&self, tx: &mut SqlitePartTx<D>, parts: &[PartKey]) -> Res<()> {
        write::ensure_parts(&tx.tx, &tx.rng, parts).await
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
        tx.stamped
            .extend(write::set_payloads(&tx.tx, tx.rev, digested).await?);
        Ok(())
    }

    async fn add_members(
        &self,
        tx: &mut SqlitePartTx<D>,
        members: &[(ObjKey, PartKey)],
    ) -> Res<()> {
        tx.stamped
            .extend(write::add_members(&tx.tx, &tx.rng, tx.rev, members).await?);
        Ok(())
    }

    async fn remove_members(
        &self,
        tx: &mut SqlitePartTx<D>,
        members: &[(ObjKey, PartKey)],
    ) -> Res<()> {
        tx.stamped
            .extend(write::remove_members(&tx.tx, tx.rev, members).await?);
        Ok(())
    }

    async fn drop_payloads(&self, tx: &mut SqlitePartTx<D>, objs: &[ObjKey]) -> Res<()> {
        write::drop_payloads(&tx.tx, objs).await
    }

    async fn drop_part(&self, tx: &mut SqlitePartTx<D>, part: &PartKey) -> Res<()> {
        write::drop_part(&tx.tx, part).await?;
        // Rows this transaction stamped and now erased were never a change for anyone: no rev
        // for them, and no poll woken by them.
        tx.stamped
            .retain(|LogKey::Member { part: row_part, .. }| row_part != part);
        Ok(())
    }

    /// Its own write transaction, taken and committed here: the store's one writer, so it waits
    /// for an open [`SqlitePartTx`] and must not be called while holding one. It sets every part
    /// row's generation and nothing else, so no rev is consumed and the watch stays put.
    async fn remint_generations(&self) -> Res<()> {
        let tx = self.db.begin_write().await?;
        write::remint_generations(&tx, &self.rng).await?;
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

impl<D: SqliteDb, P: Clone + Send + Sync> PartStoreRead for SqlitePartStore<D, P> {
    async fn obj_states(&self, objs: &[ObjKey]) -> Res<Vec<Option<ObjState>>> {
        Ok(snapshot!(self, reader => read::obj_states(&reader, objs).await?))
    }

    async fn bucket_summaries(&self, part: &PartKey, ids: &[BuckId]) -> Res<Vec<BucketSummary>> {
        Ok(snapshot!(self, reader => buckets::summaries(&reader, part, ids).await?))
    }

    async fn member_count(&self, part: &PartKey) -> Res<u64> {
        Ok(snapshot!(self, reader => read::member_count(&reader, part).await?))
    }

    async fn partless_objects(&self, limit: usize, after: Option<&ObjKey>) -> Res<Vec<ObjKey>> {
        Ok(snapshot!(self, reader => read::partless_objects(&reader, limit, after).await?))
    }
}

impl<D: SqliteDb, P: Clone + Send + Sync> RevSource for SqlitePartStore<D, P> {
    type Key = LogKey;
    type Value = LogEntry;
    type Selector = LogSelector;

    async fn latest_rev(&self) -> Res<Rev> {
        Ok(snapshot!(self, reader => read::latest_rev(&reader).await?))
    }

    /// Unauthorized: every selected row, whoever asks. For the store's local consumers; a
    /// responder serves a peer through [`PartStoreServe::read_authorized`].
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
            log::read_selected(&reader, selector, after, until, limits, page).await?;
        });
        Ok(())
    }

    fn watch(&self) -> RevWatch {
        RevWatch::new(self.wakeups.subscribe())
    }
}

impl<D, P> PartStoreServe for SqlitePartStore<D, P>
where
    D: SqliteDb,
    P: AccessPolicy<D::Read> + Clone,
{
    async fn latest_rev(&self) -> Res<Rev> {
        RevSource::latest_rev(self).await
    }

    /// The log's own watch: the one [`RevSource::watch`] hands out.
    fn watch(&self) -> RevWatch {
        RevSource::watch(self)
    }

    fn long_poll(&self) -> LongPollHub<LogInterest> {
        self.polls.clone()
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
        snapshot!(self, reader => {
            let mut judge = Judge::new(&self.policy, &reader, principal);
            serve::read_authorized(&reader, &mut judge, routes, after, until, limits, page).await?;
        });
        Ok(())
    }

    async fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> Res<Vec<Option<PartSummary>>> {
        Ok(snapshot!(self, reader => {
            let mut judge = Judge::new(&self.policy, &reader, principal);
            serve::part_summaries(&reader, &mut judge, parts).await?
        }))
    }

    async fn readable_obj_states(
        &self,
        principal: &PeerKey,
        objs: &[ObjKey],
    ) -> Res<Vec<Option<ObjState>>> {
        Ok(snapshot!(self, reader => {
            let mut judge = Judge::new(&self.policy, &reader, principal);
            serve::readable_obj_states(&reader, &mut judge, objs).await?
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
        Ok(snapshot!(self, reader => {
            let mut judge = Judge::new(&self.policy, &reader, principal);
            serve::bucket_list(&reader, &mut judge, part, from, to_level, since, limit).await?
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
        Ok(snapshot!(self, reader => {
            let mut judge = Judge::new(&self.policy, &reader, principal);
            serve::bucket_leaves(&reader, &mut judge, part, bucks, since, limit, byte_budget)
                .await?
        }))
    }
}
