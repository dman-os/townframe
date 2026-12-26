//! [`SqliteKeyline`] and its [`Keyline`] implementation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use future_form::FutureForm;
use future_form::Local;
use future_form::Sendable;
use future_form::future_form;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::certificate::VerifiedCertificate;
use keyline::contract::CertificateSet;
use keyline::contract::Keyline;
use keyline::contract::Query;
use keyline::contract::Standing;
use keyline::contract::Version;
use keyline::contract::Versioned;
use keyline::contract::set_digest;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::revocation::RevocationId;
use sqlite_rs::Executor;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Reader;
use sqlite_rs::SharedTx;
use sqlite_rs::Sql;

use crate::closure;
use crate::error::Error;
use crate::memo::Memo;
use crate::read;
use crate::read::Question;
use crate::read::Reply;
use crate::rows;
use crate::sqlite::queries;
use crate::write;
use crate::write::Staged;
use sqlite_rs::SqliteDb;

/// How many subjects one statement of [`SqliteKeyline::closures`] names: the list is bound four
/// times, under SQLite's default limit of 32766 variables.
const MAX_SUBJECTS: usize = 7_000;

/// One delegation the set holds, with the issuer that signed it and what it conveys now
/// ([`SqliteKeyline::delegations_about`], [`SqliteKeyline::delegations_into`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delegated {
    pub id: Digest<Delegation>,
    pub issuer: Identifier,
    pub subject: Identifier,
    pub audience: Identifier,
    /// The power the delegation names.
    pub power: Power,
    /// The power it conveys now: `None` when the Keyline does not find it live (its issuer lost
    /// standing, or a revocation covers it), at most `power` otherwise.
    pub conveys: Option<Power>,
}

impl Delegated {
    /// The delegation of a stored row, with its liveness read through `tx`.
    async fn read(
        tx: &impl QueryExecutor,
        digest: &[u8],
        issuer: &[u8],
        subject: Identifier,
        audience: Identifier,
        power: i64,
    ) -> Result<Self, Error> {
        let id = rows::digest_from_sql(digest);
        let Reply::Power(conveys) = read::ask(tx, &Question::ConveyedPower(id)).await? else {
            unreachable!("conveyed power answers a power");
        };
        Ok(Self {
            id,
            issuer: rows::identifier_from_sql(issuer),
            subject,
            audience,
            power: rows::power_from_sql(power),
            conveys,
        })
    }
}

/// The Keyline certificate set in a SQLite database.
///
/// Clones share the database handle and the verification memo. The database's own transactions
/// are the concurrency control: a query reads one snapshot, an insert holds the writer. Nothing
/// else is held between calls but the verification memo: the evaluation lives in the tables.
pub struct SqliteKeyline<W, D: SqliteDb> {
    db: D,
    memo: Arc<Memo<W>>,
    /// Set on a handle made by [`routed`](Self::routed): the transaction its calls run under while
    /// one is open.
    route: Option<Route<W, D>>,
}

/// What a routed handle shares with whoever opens the transaction: the slot, and the inserts the
/// open transaction has staged, for [`SqliteKeyline::committed_routed`].
struct Route<W, D: SqliteDb> {
    tx: SharedTx<D::Write>,
    /// Pushed by the insert that runs under the open transaction (keyhive's call, on the keyhive
    /// driver's loop) and taken by the driver's commit on the same loop; the handles are clones
    /// that keyhive holds, so the vector is reached through `&self` and shared. A few
    /// non-await statements over a `Vec`, so a `std` mutex. (No old counterpart: the old
    /// runtime's keyhive storage had no routed transaction.)
    staged: Arc<Mutex<Vec<Staged<W>>>>,
}

impl<W, D: SqliteDb> Clone for Route<W, D> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            staged: Arc::clone(&self.staged),
        }
    }
}

impl<W, D: SqliteDb> Clone for SqliteKeyline<W, D> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            memo: Arc::clone(&self.memo),
            route: self.route.clone(),
        }
    }
}

/// A read snapshot, or the shared transaction of a routed handle, and the version it was read at.
pub(crate) struct Snapshot<D: SqliteDb> {
    pub(crate) tx: Reader<D>,
    version: i64,
}

impl<D: SqliteDb> Snapshot<D> {
    /// Answer `question` at this snapshot's version. Every answer is a read: the stored
    /// reach and live set are current at every committed version, because the insert that changed
    /// them updated them in its own transaction.
    async fn ask(self, question: Question) -> Result<Versioned<Reply>, Error> {
        let value = read::ask(&self.tx, &question).await?;
        let version = self.finish().await?;
        Ok(Versioned { version, value })
    }

    async fn power(self, question: Question) -> Result<Versioned<Option<Power>>, Error> {
        Ok(self.ask(question).await?.map(|reply| match reply {
            Reply::Power(power) => power,
            other => unreachable!("a power question answered with {other:?}"),
        }))
    }

    /// End the snapshot, and return the version its answers carry. An error before this drops
    /// the snapshot, which releases it.
    pub(crate) async fn finish(self) -> Result<Version, Error> {
        self.tx.end().await?;
        Ok(version_from_sql(self.version))
    }
}

fn version_from_sql(version: i64) -> Version {
    Version::new(u64::try_from(version).expect("a stored version is not negative"))
}

impl<W: Encode + Decode, D: SqliteDb> SqliteKeyline<W, D> {
    /// Attach to `db`, which must have been registered with [`MIGRATIONS`](crate::MIGRATIONS)
    /// under [`MIGRATION_TABLE`](crate::MIGRATION_TABLE).
    pub fn new(db: D) -> Self {
        Self {
            db,
            memo: Arc::default(),
            route: None,
        }
    }

    /// A handle to the same set whose calls run inside the transaction opened on `tx`, while one
    /// is open: inserts are written into it and every read sees them. While none is open it
    /// behaves as `self`. `self` and its other clones are unaffected and keep reading committed
    /// snapshots.
    ///
    /// This is how a library that owns a `Keyline` and inserts through it as a side effect of a
    /// call (keyhive's membership operations) is made to write into the caller's transaction: hand
    /// the library the routed handle, [`open`](SharedTx::open) a transaction around its call,
    /// [`close`](SharedTx::close) it, and commit or roll back the transaction with the caller's
    /// other rows. After a commit call [`committed_routed`](Self::committed_routed); after a
    /// rollback, [`rolled_back_routed`](Self::rolled_back_routed).
    pub fn routed(&self, tx: SharedTx<D::Write>) -> Self {
        Self {
            db: self.db.clone(),
            memo: Arc::clone(&self.memo),
            route: Some(Route {
                tx,
                staged: Arc::default(),
            }),
        }
    }

    /// The commit half for a routed handle: warm the verification memo with everything its calls
    /// inserted since the last commit or rollback. Only a memo, so skipping it is safe.
    pub fn committed_routed(&self) {
        let route = self.route.as_ref().expect("a routed handle");
        let staged = std::mem::take(&mut *route.staged.lock().expect("never held across a panic"));
        for staged in staged {
            self.committed(staged);
        }
    }

    /// The rollback half for a routed handle: forget what its calls inserted.
    pub fn rolled_back_routed(&self) {
        let route = self.route.as_ref().expect("a routed handle");
        route
            .staged
            .lock()
            .expect("never held across a panic")
            .clear();
    }

    /// Add `batch` through `tx`, a write transaction the caller owns and shares with other
    /// stores of the same database: the grant joins that transaction's commit or rollback.
    ///
    /// The certificates are in the tables, and the version has moved, for whoever reads through
    /// `tx`, and for everyone else only once `tx` commits. A rollback leaves no row and no
    /// version bump. After a commit, pass the result to [`committed`](Self::committed); after a
    /// rollback, drop it.
    pub async fn insert_in(
        &self,
        tx: &impl Executor,
        batch: Vec<VerifiedCertificate<W>>,
    ) -> Result<Staged<W>, Error> {
        write::insert_in(tx, batch).await
    }

    /// The commit half of [`insert_in`](Self::insert_in): hand the verification memo the batch the
    /// transaction committed, so the first read of those rows does not verify them again. It is
    /// only a memo: a store that is never told answers correctly, verifying on first read.
    pub fn committed(&self, staged: Staged<W>) {
        self.memo.warm(staged.warm);
    }

    /// `members(subject)` through `tx`, a transaction the caller owns: for a caller that combines
    /// the answer with writes of other stores in one transaction.
    pub async fn members_in(
        &self,
        tx: &impl Executor,
        subject: Identifier,
    ) -> Result<BTreeMap<Identifier, Power>, Error> {
        match read::ask(tx, &Question::Members(subject)).await? {
            Reply::Members(members) => Ok(members),
            other => unreachable!("members answered with {other:?}"),
        }
    }

    /// `effective_power(subject, audience)` through `tx`, as [`members_in`](Self::members_in).
    pub async fn effective_power_in(
        &self,
        tx: &impl Executor,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<Option<Power>, Error> {
        match read::ask(tx, &Question::EffectivePower(subject, audience)).await? {
            Reply::Power(power) => Ok(power),
            other => unreachable!("effective_power answered with {other:?}"),
        }
    }

    /// `positive_power(subject, audience)` through `tx`, as [`members_in`](Self::members_in): the
    /// strongest power `audience` ever held over `subject`, which no revocation lowers (it only
    /// grows as certificates arrive, in any order).
    pub async fn positive_power_in(
        &self,
        tx: &impl QueryExecutor,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<Option<Power>, Error> {
        if subject == audience {
            return Ok(Some(Power::Admin));
        }
        Ok(queries::reach_standing(
            tx,
            subject.to_bytes().to_vec(),
            audience.to_bytes().to_vec(),
        )
        .await?
        .map(rows::power_from_sql))
    }

    /// The closure with verified signers, for callers evaluating the certificates rather
    /// than forwarding them. Reuse the handle's verification memo across snapshots.
    pub async fn verified_closure_in(
        &self,
        tx: &impl QueryExecutor,
        subject: Identifier,
    ) -> Result<Vec<VerifiedCertificate<W>>, Error> {
        queries::closure_certificates(tx, subject.to_bytes().to_vec())
            .await?
            .iter()
            .map(|row| self.memo.verified(row.kind, &row.digest, &row.signed))
            .collect()
    }

    /// The effective power of each `(audience, subject)` of `asks`, in the order given, all read
    /// in one snapshot: one read transaction however many asks, so every answer is of the same
    /// version of the set. For a caller that asks about a batch, which through
    /// [`effective_power`](Keyline::effective_power) is a snapshot each. The asks may name any
    /// mix of audiences and subjects (one audience over many subjects, many audiences over one
    /// subject, or a grid of them).
    pub async fn effective_powers(
        &self,
        asks: &[(Identifier, Identifier)],
    ) -> Result<Vec<Option<Power>>, Error> {
        let snapshot = self.snapshot().await?;
        let mut powers = Vec::with_capacity(asks.len());
        for (audience, subject) in asks {
            match read::ask(&snapshot.tx, &Question::EffectivePower(*subject, *audience)).await? {
                Reply::Power(power) => powers.push(power),
                other => unreachable!("effective_power answered with {other:?}"),
            }
        }
        snapshot.finish().await?;
        Ok(powers)
    }

    /// The members of each of `subjects` with their powers, in the order given, in one snapshot
    /// (see [`effective_powers`](Self::effective_powers)).
    pub async fn members_of(
        &self,
        subjects: &[Identifier],
    ) -> Result<Vec<BTreeMap<Identifier, Power>>, Error> {
        let snapshot = self.snapshot().await?;
        let mut members = Vec::with_capacity(subjects.len());
        for subject in subjects {
            match read::ask(&snapshot.tx, &Question::Members(*subject)).await? {
                Reply::Members(of) => members.push(of),
                other => unreachable!("members answered with {other:?}"),
            }
        }
        snapshot.finish().await?;
        Ok(members)
    }

    /// Whether the set holds a delegation about `subject`, live or not: it is a subject, as
    /// [`Keyline::subjects`] lists it, without listing every subject to ask.
    pub async fn is_subject(&self, subject: Identifier) -> Result<bool, Error> {
        let snapshot = self.snapshot().await?;
        let found = queries::is_subject(&snapshot.tx, subject.to_bytes().to_vec()).await?;
        snapshot.finish().await?;
        Ok(found)
    }

    /// Every delegation about each of `subjects`, live or not, with its issuer and what it
    /// conveys now, in the order given, in one snapshot. The read for a caller that must know who
    /// signed a grant (whose attestation a listing rests on), which a
    /// members read folds away. Each delegation costs a point
    /// read of its liveness on top of the one statement per subject.
    pub async fn delegations_about(
        &self,
        subjects: &[Identifier],
    ) -> Result<Vec<Vec<Delegated>>, Error> {
        let snapshot = self.snapshot().await?;
        let mut about = Vec::with_capacity(subjects.len());
        for subject in subjects {
            let rows = queries::delegations_of(&snapshot.tx, subject.to_bytes().to_vec()).await?;
            let mut of = Vec::with_capacity(rows.len());
            for row in rows {
                of.push(
                    Delegated::read(
                        &snapshot.tx,
                        &row.digest,
                        &row.issuer,
                        *subject,
                        rows::identifier_from_sql(&row.audience),
                        row.power,
                    )
                    .await?,
                );
            }
            about.push(of);
        }
        snapshot.finish().await?;
        Ok(about)
    }

    /// Every delegation to `audience`, live or not, with its subject, issuer and what it conveys
    /// now, in one snapshot: what was supplied into a role, and by whom. The reverse of
    /// [`delegations_about`](Self::delegations_about), one statement on the
    /// `(audience, subject)` index plus a liveness read per delegation. Unlike
    /// [`Keyline::positive_reach_of`] it names only the delegations made to
    /// `audience` itself, not what it reaches through them.
    pub async fn delegations_into(&self, audience: Identifier) -> Result<Vec<Delegated>, Error> {
        let snapshot = self.snapshot().await?;
        let rows = queries::delegations_into(&snapshot.tx, audience.to_bytes().to_vec()).await?;
        let mut into = Vec::with_capacity(rows.len());
        for row in rows {
            into.push(
                Delegated::read(
                    &snapshot.tx,
                    &row.digest,
                    &row.issuer,
                    rows::identifier_from_sql(&row.subject),
                    audience,
                    row.power,
                )
                .await?,
            );
        }
        snapshot.finish().await?;
        Ok(into)
    }

    /// Signers of revocations with an empty `retain` map, grouped by delegation for
    /// this pair. Inert revocations count; those carrying retention watermarks do not.
    /// The two indexes bound this read by the pair's history, not the certificate set.
    pub async fn revocation_signers(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> Result<BTreeMap<Digest<Delegation>, BTreeSet<Identifier>>, Error> {
        let snapshot = self.snapshot().await?;
        let found = queries::revocation_signers(
            &snapshot.tx,
            subject.to_bytes().to_vec(),
            audience.to_bytes().to_vec(),
        )
        .await?;
        snapshot.finish().await?;
        let mut by_target = BTreeMap::new();
        for row in found {
            by_target
                .entry(rows::digest_from_sql(&row.target))
                .or_insert_with(BTreeSet::new)
                .insert(rows::identifier_from_sql(&row.issuer));
        }
        Ok(by_target)
    }

    /// Every principal with positive standing over `subject` (excluding `subject` itself), from
    /// the reach index with revocations ignored: the reverse of [`Keyline::positive_reach_of`].
    pub async fn positive_members_of(
        &self,
        subject: Identifier,
    ) -> Result<BTreeSet<Identifier>, Error> {
        let snapshot = self.snapshot().await?;
        let found = queries::reach_members(&snapshot.tx, subject.to_bytes().to_vec()).await?;
        snapshot.finish().await?;
        Ok(found
            .iter()
            .map(|row| rows::identifier_from_sql(&row.n))
            .collect())
    }

    pub(crate) async fn snapshot(&self) -> Result<Snapshot<D>, Error> {
        let tx = match &self.route {
            Some(route) => route.tx.reader(&self.db).await?,
            None => Reader::snapshot(&self.db).await?,
        };
        let version = queries::meta_version(&tx).await?;
        Ok(Snapshot { tx, version })
    }
}

#[future_form(Sendable where W: Send + Sync, Local)]
impl<F: FutureForm, W: Encode + Decode, D: SqliteDb> Keyline<F> for SqliteKeyline<W, D> {
    type RetentionWatermark = W;
    type Error = Error;

    fn version(&self) -> F::Future<'_, Result<Version, Error>> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            snapshot.finish().await
        })
    }

    fn insert(&self, batch: Vec<VerifiedCertificate<W>>) -> F::Future<'_, Result<Version, Error>> {
        F::from_future(async move {
            if let Some(route) = &self.route
                && let Some(tx) = route.tx.current()
            {
                // The caller owns this transaction and commits it: stage, and report the version
                // the set will have then.
                let staged = self.insert_in(&*tx, batch).await?;
                let version = staged.version();
                route
                    .staged
                    .lock()
                    .expect("never held across a panic")
                    .push(staged);
                return Ok(version);
            }
            // An error before the commit drops `tx`, which rolls it back.
            let tx = self.db.begin_write().await?;
            let staged = self.insert_in(&tx, batch).await?;
            D::commit(tx).await?;
            let version = staged.version();
            self.committed(staged);
            Ok(version)
        })
    }

    fn contains(&self, cert: CertificateId) -> Query<'_, F, bool, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let (kind, digest) = rows::kind_and_digest(cert);
            let value = queries::certificate_exists(&snapshot.tx, kind, digest).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned { version, value })
        })
    }

    fn get(&self, cert: CertificateId) -> Query<'_, F, Option<Certificate<W>>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let (kind, digest) = rows::kind_and_digest(cert);
            let signed = queries::certificate_signed(&snapshot.tx, kind, digest).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: signed.map(|signed| rows::certificate_from_sql(&signed)),
            })
        })
    }

    fn certificates(&self) -> Query<'_, F, Vec<Certificate<W>>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let rows = queries::all_certificates(&snapshot.tx).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: rows
                    .iter()
                    .map(|row| rows::certificate_from_sql(&row.signed))
                    .collect(),
            })
        })
    }

    fn revocations_of(
        &self,
        delegation: Digest<Delegation>,
    ) -> Query<'_, F, BTreeSet<Digest<RevocationId>>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let found =
                queries::revocations_of(&snapshot.tx, delegation.as_slice().to_vec()).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: found
                    .iter()
                    .map(|digest| rows::digest_from_sql(digest))
                    .collect(),
            })
        })
    }

    fn delegations_to(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> Query<'_, F, BTreeMap<Digest<Delegation>, (Identifier, Delegation)>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let found = queries::delegations_to(
                &snapshot.tx,
                subject.to_bytes().to_vec(),
                audience.to_bytes().to_vec(),
            )
            .await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: found
                    .into_iter()
                    .map(|row| {
                        (
                            rows::digest_from_sql(&row.digest),
                            (
                                rows::identifier_from_sql(&row.issuer),
                                // decoded from the stored certificate, the source of truth, so no
                                // field of the delegation (a root edge's founder claim) is lost to
                                // a rebuild from the columns the indexes need
                                match rows::certificate_from_sql::<W>(&row.signed) {
                                    Certificate::Delegation(signed) => signed
                                        .encoded()
                                        .decode()
                                        .expect("a stored delegation decodes"),
                                    Certificate::Revocation(_) => {
                                        unreachable!("a row with an audience is a delegation")
                                    }
                                },
                            ),
                        )
                    })
                    .collect(),
            })
        })
    }

    fn effective_power(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> Query<'_, F, Option<Power>, Error> {
        F::from_future(async move {
            self.snapshot()
                .await?
                .power(Question::EffectivePower(subject, audience))
                .await
        })
    }

    fn members(&self, subject: Identifier) -> Query<'_, F, BTreeMap<Identifier, Power>, Error> {
        F::from_future(async move {
            let answer = self
                .snapshot()
                .await?
                .ask(Question::Members(subject))
                .await?;
            Ok(Versioned {
                version: answer.version,
                value: match answer.value {
                    Reply::Members(members) => members,
                    other => unreachable!("members answered with {other:?}"),
                },
            })
        })
    }

    fn members_for_subset(
        &self,
        subset: BTreeSet<CertificateId>,
        subject: Identifier,
    ) -> Query<'_, F, BTreeMap<Identifier, Power>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let state = closure::load_ids(&snapshot.tx, subset, &self.memo).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: state.members(subject),
            })
        })
    }

    fn subjects(&self) -> Query<'_, F, BTreeSet<Identifier>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let found = queries::subjects(&snapshot.tx).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: found
                    .iter()
                    .map(|subject| rows::identifier_from_sql(subject))
                    .collect(),
            })
        })
    }

    fn is_live(&self, delegation: Digest<Delegation>) -> Query<'_, F, bool, Error> {
        F::from_future(async move {
            let answer = self
                .snapshot()
                .await?
                .ask(Question::IsLive(delegation))
                .await?;
            Ok(Versioned {
                version: answer.version,
                value: match answer.value {
                    Reply::Live(live) => live,
                    other => unreachable!("is_live answered with {other:?}"),
                },
            })
        })
    }

    fn conveyed_power(&self, delegation: Digest<Delegation>) -> Query<'_, F, Option<Power>, Error> {
        F::from_future(async move {
            self.snapshot()
                .await?
                .power(Question::ConveyedPower(delegation))
                .await
        })
    }

    fn positive_power(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> Query<'_, F, Option<Power>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let value = if subject == audience {
                Some(Power::Admin)
            } else {
                queries::reach_standing(
                    &snapshot.tx,
                    subject.to_bytes().to_vec(),
                    audience.to_bytes().to_vec(),
                )
                .await?
                .map(rows::power_from_sql)
            };
            let version = snapshot.finish().await?;
            Ok(Versioned { version, value })
        })
    }

    fn positive_reach_of(&self, audience: Identifier) -> Query<'_, F, BTreeSet<Identifier>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let found = queries::reach_subjects(&snapshot.tx, audience.to_bytes().to_vec()).await?;
            let version = snapshot.finish().await?;
            let value = found
                .iter()
                .map(|subject| rows::identifier_from_sql(subject))
                .collect();
            Ok(Versioned { version, value })
        })
    }

    fn closure(&self, subject: Identifier) -> Query<'_, F, Vec<Certificate<W>>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let value = queries::closure_certificates(&snapshot.tx, subject.to_bytes().to_vec())
                .await?
                .iter()
                .map(|row| rows::certificate_from_sql(&row.signed))
                .collect();
            let version = snapshot.finish().await?;
            Ok(Versioned { version, value })
        })
    }

    fn standing_over(&self, audience: Identifier) -> Query<'_, F, Standing, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let mut standing = Standing::default();
            // The effective power is at most the positive power, so the subjects the audience
            // reaches are the only ones either answer can name: one scan of the reach index
            // names them, and each is then asked its effective power.
            let reached =
                queries::reach_subjects(&snapshot.tx, audience.to_bytes().to_vec()).await?;
            for subject in reached
                .iter()
                .map(|subject| rows::identifier_from_sql(subject))
            {
                if subject == audience {
                    continue;
                }
                match read::ask(&snapshot.tx, &Question::EffectivePower(subject, audience)).await? {
                    Reply::Power(Some(power)) => {
                        standing.live.insert(subject, power);
                    }
                    Reply::Power(None) => {
                        standing.cut.insert(subject);
                    }
                    other => unreachable!("effective_power answered with {other:?}"),
                }
            }
            // Every node stands at `Admin` over itself, but only a subject is listed.
            if queries::is_subject(&snapshot.tx, audience.to_bytes().to_vec()).await? {
                standing.live.insert(audience, Power::Admin);
            }
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: standing,
            })
        })
    }

    fn closures(&self, subjects: BTreeSet<Identifier>) -> Query<'_, F, Vec<Certificate<W>>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            // The closure of a subject (`closure_certificates.sql`) for each of a chunk of
            // subjects in one statement: the delegations about a subject or about a node that
            // stands over it, and the revocations naming them. `UNION` keeps each row once,
            // which matters because closures overlap (the delegations of a group are in the
            // closure of every document that names it).
            const ROWS: &str =
                " UNION SELECT kind, digest, signed FROM keyline_certificates WHERE ";
            const NODES: &str = "(SELECT n FROM keyline_reach WHERE lvl = 0 AND s IN ";
            const ABOUT: &str =
                "revoke IN (SELECT digest FROM keyline_certificates WHERE subject IN ";
            let subjects: Vec<Vec<u8>> = subjects
                .into_iter()
                .map(|subject| subject.to_bytes().to_vec())
                .collect();
            let mut unique = BTreeMap::new();
            for chunk in subjects.chunks(MAX_SUBJECTS) {
                let mut sql = Sql::new(
                    "SELECT kind, digest, signed FROM keyline_certificates WHERE subject IN ",
                );
                sql.bind_list(chunk.iter().cloned());
                sql.push(ROWS).push("subject IN ").push(NODES);
                sql.bind_list(chunk.iter().cloned()).push(")");
                sql.push(ROWS).push(ABOUT);
                sql.bind_list(chunk.iter().cloned()).push(")");
                sql.push(ROWS).push(ABOUT).push(NODES);
                sql.bind_list(chunk.iter().cloned()).push("))");
                for (kind, digest, signed) in
                    sql.query(&snapshot.tx)
                        .await?
                        .all::<(i64, Vec<u8>, Vec<u8>)>()?
                {
                    unique.entry((kind, digest)).or_insert(signed);
                }
            }
            let version = snapshot.finish().await?;
            let mut value: Vec<Certificate<W>> = unique
                .values()
                .map(|signed| rows::certificate_from_sql(signed))
                .collect();
            value.sort_by_key(|certificate| certificate.id());
            Ok(Versioned { version, value })
        })
    }

    fn digest(&self) -> Query<'_, F, Digest<CertificateSet>, Error> {
        F::from_future(async move {
            let snapshot = self.snapshot().await?;
            let ids = queries::all_certificate_ids(&snapshot.tx).await?;
            let version = snapshot.finish().await?;
            Ok(Versioned {
                version,
                value: set_digest(
                    ids.iter()
                        .map(|row| rows::id_from_sql(row.kind, &row.digest)),
                ),
            })
        })
    }
}
