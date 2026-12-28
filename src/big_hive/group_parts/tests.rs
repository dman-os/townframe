//! The group-part worker against a naive recompute (ADR 071, "the group-part worker oracle").
//!
//! After quiescing, the membership of every declared part is exactly the documents this node holds
//! a live tree of whose effective standing from the part's principal is at least Relay, judged by
//! the real Keyline. The oracle recomputes that from the tables with one call per document and
//! never looks at the worker's own bookkeeping. The generators drive delegation chains through
//! groups, revocations (so effective and positive reach part ways), payload arrivals and
//! retirements in either order against the standing, declaration and undeclaration mid-stream,
//! with a chunk, a page and a rescan threshold so small that every boundary falls inside a
//! fan-out, and a crash at every write of a run.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::kit::Rng;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreRead as _;
use big_automata::part_store::PartStoreWrite as _;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_sqlite::keys::BlobKey as _;
use future_form::Sendable;
use futures::channel::oneshot;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use proptest::prelude::*;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;
use tokio::task::JoinHandle;

mod costs;

use super::*;
use crate::declared::HiveNamespaces as _;
use crate::executor::suite::file_db;
use crate::facade::directory::object_key;
use crate::heads::key as automerge_heads_key;
use crate::scope::GroupScope;
use crate::scope::ScopeCell;
use crate::sedimentree::Mutation;
use crate::sedimentree::SedimentreeStore;

/// The identities of the scenarios: documents, groups and the principals a part may be declared
/// for.
fn docs() -> Vec<Identifier> {
    (1..=5).map(id).collect()
}
fn groups() -> Vec<Identifier> {
    (10..=12).map(id).collect()
}
fn principals() -> Vec<Identifier> {
    (20..=22).map(id).collect()
}

/// The numbers that make every boundary fall inside a fan-out: two documents per job, a page of
/// two items, a rescan over three, one job at a time per walk.
pub(super) fn tiny() -> Config {
    Config {
        tuning: Tuning {
            chunk: 2,
            rescan_over: 3,
            page: std::num::NonZeroUsize::new(2).unwrap(),
        },
        window: 2,
        max_jobs: 2,
        batch: Batch {
            max_jobs: 2,
            max_rows: 8,
        },
    }
}

/// A hive's stores over one database, and a worker over them.
struct World<D: SqliteDb> {
    db: D,
    keyline: SqliteKeyline<(), D>,
    parts: HivePartStore<D>,
    trees: SedimentreeStore<D, CountLeadingZeroBytes>,
    heads: ScopeCell,
    handle: GroupParts<D>,
    stop: Option<oneshot::Sender<()>>,
    join: Option<JoinHandle<()>>,
    /// The worker panicked on a broken write.
    crashed: bool,
    /// The delegations signed so far, by the order they were made, for revoking.
    made: Vec<(Identifier, Digest<Delegation>)>,
}

impl<D: SqliteDb> World<D> {
    async fn open(db: D, scope: GroupScope) -> Self {
        Self::open_with(db, scope, tiny()).await
    }

    /// [`open`](Self::open) with a worker tuned by `config`.
    async fn open_with(db: D, scope: GroupScope, config: Config) -> Self {
        Self::over(db.clone(), db, scope, config).await
    }

    /// The stores of the world over `db`, and a worker over `worker`'s handle of the same database
    /// (a test that breaks the worker's writes gives it a handle of its own).
    async fn over(db: D, worker: D, scope: GroupScope, config: Config) -> Self {
        let open = |db: D| async move {
            crate::declared::open_parts(db, Arc::new(web_time::Instant::now), Rng::os())
                .await
                .unwrap()
        };
        let parts = open(db.clone()).await;
        let trees = SedimentreeStore::unauthored(db.clone(), CountLeadingZeroBytes)
            .publishing(parts.clone());
        let heads = ScopeCell::new(scope);
        let (handle, stop, worker) = start(
            config,
            Arc::new(web_time::Instant::now),
            worker.clone(),
            open(worker).await,
            heads.watch(),
        );
        Self {
            keyline: SqliteKeyline::new(db.clone()),
            db,
            parts,
            trees,
            heads,
            handle,
            stop: Some(stop),
            join: Some(tokio::spawn(worker)),
            crashed: false,
            made: Vec::new(),
        }
    }

    /// `subject` hands `to` the standing `power` over itself.
    async fn delegate(&mut self, subject: Identifier, to: Identifier, power: Power) {
        let certificate = delegation(subject, to, subject, power);
        self.made.push((subject, certificate.digest()));
        Keyline::<Sendable>::insert(&self.keyline, vec![signed(certificate)])
            .await
            .unwrap();
        // the keyhive driver's own commits tell the polls of a change of policy
        self.parts
            .policy_changed(big_automata::part_store::PolicyChange::Any);
    }

    async fn revoke(&mut self, nth: usize) {
        let Some((issuer, digest)) = self.made.get(nth % self.made.len().max(1)).copied() else {
            return;
        };
        Keyline::<Sendable>::insert(&self.keyline, vec![signed(revocation(issuer, digest))])
            .await
            .unwrap();
        self.parts
            .policy_changed(big_automata::part_store::PolicyChange::Any);
    }

    /// A tree of `document` arrives (or is retired).
    async fn tree(&self, document: Identifier, held: bool) {
        let tree = SedimentreeId::new(document.to_bytes());
        let mutation = if held {
            Mutation::Register
        } else {
            Mutation::Retire
        };
        self.trees.apply(tree, mutation).await.unwrap();
    }

    async fn declare(&self, principals: &[Identifier]) {
        crate::declared::write(&self.parts, principals, Some(PartitionState::Backfilling)).await;
        self.handle.wake();
    }

    async fn undeclare(&self, principals: &[Identifier]) {
        crate::declared::write(&self.parts, principals, None).await;
        self.handle.wake();
    }

    /// Wait until the worker has worked through everything committed, or has panicked on a broken
    /// write (a crash, which [`crashed`](Self::crashed) then says). A hang is a bug of the
    /// worker: say where it stands instead of waiting for the runner.
    async fn quiesce(&mut self) {
        let Some(join) = self.join.as_mut() else {
            return;
        };
        let waited = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            match self.handle.ready_unless_gone().await {
                Ok(()) => None,
                // the loop ended under the waiter: its join says how
                Err(_gone) => Some(join.await),
            }
        })
        .await;
        match waited {
            Ok(None) => {}
            Ok(Some(ended)) => {
                assert!(
                    ended.is_err(),
                    "the worker ended on its own without a fault"
                );
                self.join = None;
                self.crashed = true;
            }
            Err(_) => {
                let declared = self.declared().await;
                panic!(
                    "the worker did not quiesce: status {:?}, declared {declared:?}",
                    *self.handle.status.borrow()
                )
            }
        }
    }

    async fn stop(&mut self) -> std::thread::Result<()> {
        if let Some(stop) = self.stop.take() {
            // a worker that crashed dropped its end already
            if stop.send(()).is_err() {
                assert!(self.crashed, "the worker dropped its end with no crash");
            }
        }
        match self.join.take() {
            Some(join) => join.await.map_err(|error| error.into_panic()),
            None => Ok(()),
        }
    }

    /// The live members of `part`, as the part store lists them.
    async fn members(&self, part: &PartKey) -> BTreeSet<ObjKey> {
        let until = RevSource::latest_rev(&self.parts).await.unwrap();
        let mut page = Page::default();
        let mut members = BTreeMap::new();
        let mut after = Cursor::whole(0);
        while !after.is_past(until) {
            self.parts
                .read(
                    &LogSelector::Routes(LogRoutes {
                        parts: [(part.clone(), Cursor::whole(0))].into(),
                        objects: Default::default(),
                    }),
                    &after,
                    until,
                    Limits {
                        max_entries: std::num::NonZeroUsize::new(64).unwrap(),
                        max_bytes: None,
                    },
                    &mut page,
                )
                .await
                .unwrap();
            for entry in &page.entries {
                let LogKey::Member { obj, .. } = &entry.key;
                members.insert(obj.clone(), entry.value.is_some());
            }
            after = page.through.clone();
        }
        members
            .into_iter()
            .filter(|(_, live)| *live)
            .map(|(obj, _)| obj)
            .collect()
    }

    /// The memberships a frontier object holds in the heads namespace that are pending: written, but with no payload yet.
    async fn pending(&self, part: &PartKey) -> BTreeSet<ObjKey> {
        let x = self.db.begin_read().await.unwrap();
        let rows = crate::sqlite::queries::pending_obj_keys(
            &x,
            self.parts.heads().namespace_id(),
            part.blob(),
        )
        .await
        .unwrap();
        D::end_read(x).await.unwrap();
        rows.iter().map(|row| ObjKey::from_blob(row)).collect()
    }

    /// The part's generation, if the store holds the part.
    async fn generation(&self, part: &PartKey) -> Option<Vec<u8>> {
        let x = self.db.begin_read().await.unwrap();
        let row =
            crate::sqlite::queries::part_generation(&x, self.parts.namespace_id(), part.blob())
                .await
                .unwrap();
        D::end_read(x).await.unwrap();
        row
    }

    /// How many log rows (members live or removed) the part has.
    async fn rows(&self, namespace: &HivePartStore<D>, part: &PartKey) -> usize {
        let x = self.db.begin_read().await.unwrap();
        let rows =
            crate::sqlite::queries::part_member_count(&x, namespace.namespace_id(), part.blob())
                .await
                .unwrap();
        D::end_read(x).await.unwrap();
        usize::try_from(rows).unwrap()
    }

    /// What the part should list, recomputed from nothing but the tables: the documents with a
    /// live tree whose effective standing from `principal` is some.
    async fn naive(&self, principal: Identifier) -> BTreeSet<ObjKey> {
        let x = self.db.begin_read().await.unwrap();
        let mut members = BTreeSet::new();
        for document in docs() {
            let held = crate::sqlite::queries::tree_state(&x, document.to_bytes().to_vec())
                .await
                .unwrap()
                .is_some_and(|state| state.live);
            let power = keyline_sqlite::effective_power(&x, document, principal)
                .await
                .unwrap();
            if held && power.is_some() {
                members.insert(object_key(DocumentId::from(document)));
            }
        }
        D::end_read(x).await.unwrap();
        members
    }

    async fn declared(&self) -> BTreeMap<Identifier, PartitionState> {
        let x = self.db.begin_read().await.unwrap();
        let rows = queries::declared_all(&x).await.unwrap();
        D::end_read(x).await.unwrap();
        rows.into_iter()
            .map(|row| {
                (
                    Identifier::from_bytes(row.principal.as_slice().try_into().unwrap()).unwrap(),
                    PartitionState::from_sql(row.state),
                )
            })
            .collect()
    }

    /// The membership laws, at quiescence.
    async fn check(&self) {
        let declared = self.declared().await;
        for (principal, state) in &declared {
            assert_eq!(*state, PartitionState::Ready, "{principal:?} is not ready");
            let part = group_part(*principal);
            assert_eq!(
                self.members(&part).await,
                self.naive(*principal).await,
                "the part of {principal:?} is not what a naive recompute says"
            );
            // the frontier family follows the heads scope: every member's frontier is pre-created
            // (pending, its payload lands in another transaction) in the parts the scope admits,
            // and in no other
            let frontier = frontier_part(&part);
            let wanted: BTreeSet<ObjKey> = if self.heads.get().admits_part(&part) {
                self.naive(*principal)
                    .await
                    .iter()
                    .map(|obj| automerge_heads_key(work::document_of_bytes(obj.as_bytes())))
                    .collect()
            } else {
                BTreeSet::new()
            };
            assert_eq!(
                self.pending(&frontier).await,
                wanted,
                "the frontier part of {principal:?} is not the pre-created membership the scope admits"
            );
        }
        // an undeclared part lists nothing
        for principal in principals() {
            if !declared.contains_key(&principal) {
                assert!(
                    self.members(&group_part(principal)).await.is_empty(),
                    "an undeclared part keeps members"
                );
            }
        }
    }
}

/// A fixed scenario every path of the worker crosses: a chain through a group, a revocation, a
/// tree that arrives after its standing and one before it, and a retirement.
async fn scenario<D: SqliteDb>(world: &mut World<D>) {
    let (docs, groups, principals) = (docs(), groups(), principals());
    // standing before the trees, through a group
    world.delegate(docs[0], groups[0], Power::Read).await;
    world.delegate(groups[0], principals[0], Power::Edit).await;
    world.delegate(docs[1], principals[0], Power::Relay).await;
    world.tree(docs[0], true).await;
    world.declare(&[principals[0], principals[1]]).await;
    world.quiesce().await;
    // a tree before its standing
    world.tree(docs[2], true).await;
    world.delegate(docs[2], groups[0], Power::Read).await;
    world.delegate(groups[0], principals[1], Power::Read).await;
    world.tree(docs[1], true).await;
    world.quiesce().await;
    // a revocation takes a chain away, a retirement takes a tree
    world.revoke(1).await;
    world.tree(docs[0], false).await;
    world.quiesce().await;
}

/// A certificate commits after the last snapshot and before the policy wait starts. A poke
/// with no listener is lost; no tree arrives and no ready() caller nudges the worker.
#[tokio::test(start_paused = true)]
async fn a_policy_change_before_parking_needs_no_later_wake() {
    let runtime = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig {
        execution: sqlite_rs::Execution::Inline,
        ..Default::default()
    });
    let db = runtime.ephemeral(crate::MIGRATIONS).unwrap();
    crate::executor::suite::migrate(&db).await;
    let clock: Clock = Arc::new(web_time::Instant::now);
    let parts = crate::declared::open_parts(db.clone(), Arc::clone(&clock), Rng::os())
        .await
        .unwrap();
    let env = Arc::new(Env {
        arrivals: parts.arrivals(),
        parts,
        db: db.clone(),
        clock,
        heads: ScopeWatch::default(),
        tuning: tiny().tuning,
    });
    let snapshot = env.snapshot().await;
    assert_eq!(snapshot.keyline, 0);
    let doc = docs()[0];
    let certificate = signed(delegation(doc, principals()[0], doc, Power::Read));
    Keyline::<Sendable>::insert(&SqliteKeyline::<(), _>::new(db), vec![certificate])
        .await
        .unwrap();
    env.parts
        .policy_changed(big_automata::part_store::PolicyChange::Any);

    let start = tokio::time::Instant::now();
    assert!(matches!(
        call(env, Call::AwaitPolicy(snapshot.keyline)).await,
        Outcome::Policy
    ));
    assert_eq!(
        start.elapsed(),
        std::time::Duration::ZERO,
        "missed the policy commit and waited for the deadline"
    );
}

#[tokio::test]
async fn membership_is_what_a_naive_recompute_says() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = World::open(
        file_db(&dir.path().join("hive.sqlite")).await,
        GroupScope::All,
    )
    .await;
    scenario(&mut world).await;
    assert!(!world.crashed);
    world.check().await;
    assert!(
        !world.members(&group_part(principals()[0])).await.is_empty(),
        "the scenario leaves something to compare"
    );
    world.stop().await.expect("the worker ends cleanly");
}

/// What a generated history does next.
#[derive(Debug, Clone)]
enum Op {
    /// A document or a group hands a group or a principal standing over itself.
    Delegate {
        subject: usize,
        to: usize,
        power: u8,
    },
    /// The `n`th delegation made is revoked by its issuer.
    Revoke(usize),
    /// A tree of a document arrives, or is retired.
    Tree(usize, bool),
    Declare(usize),
    Undeclare(usize),
    Quiesce,
}

fn power(rank: u8) -> Power {
    [Power::Relay, Power::Read, Power::Edit, Power::Admin][usize::from(rank % 4)]
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    let op = prop_oneof![
        4 => (0..8usize, 0..6usize, 0..4u8)
            .prop_map(|(subject, to, power)| Op::Delegate { subject, to, power }),
        2 => (0..16usize).prop_map(Op::Revoke),
        4 => (0..5usize, any::<bool>()).prop_map(|(doc, held)| Op::Tree(doc, held)),
        2 => (0..3usize).prop_map(Op::Declare),
        1 => (0..3usize).prop_map(Op::Undeclare),
        2 => Just(Op::Quiesce),
    ];
    prop::collection::vec(op, 1..28)
}

async fn run_ops<D: SqliteDb>(world: &mut World<D>, ops: &[Op]) {
    // the identities a delegation may be between: documents and groups sign, groups and
    // principals receive
    let signers: Vec<Identifier> = docs().into_iter().chain(groups()).collect();
    let receivers: Vec<Identifier> = groups().into_iter().chain(principals()).collect();
    for op in ops {
        match op {
            Op::Delegate {
                subject,
                to,
                power: rank,
            } => {
                let (subject, to) = (
                    signers[subject % signers.len()],
                    receivers[to % receivers.len()],
                );
                if subject != to {
                    world.delegate(subject, to, power(*rank)).await;
                }
            }
            Op::Revoke(nth) => world.revoke(*nth).await,
            Op::Tree(doc, held) => world.tree(docs()[doc % 5], *held).await,
            Op::Declare(who) => world.declare(&[principals()[who % 3]]).await,
            Op::Undeclare(who) => world.undeclare(&[principals()[who % 3]]).await,
            Op::Quiesce => {
                world.quiesce().await;
                if !world.crashed {
                    world.check().await;
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Whatever the history (chains of delegations through groups, revocations, trees arriving
    /// and leaving before and after the standing, parts declared and undeclared mid-stream), the
    /// membership at every quiescence is what a naive recompute says, in both payload families,
    /// with a chunk of two documents, a page of two items and a rescan over three so every
    /// boundary falls inside a fan-out.
    #[test]
    fn the_worker_agrees_with_a_naive_recompute_after_any_history(
        ops in ops(),
        scoped in any::<bool>(),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let scope = if scoped {
                GroupScope::Parts([group_part(principals()[0])].into())
            } else {
                GroupScope::All
            };
            let mut world = World::open(file_db(&dir.path().join("hive.sqlite")).await, scope).await;
            run_ops(&mut world, &ops).await;
            world.quiesce().await;
            assert!(!world.crashed);
            world.check().await;
            world.stop().await.expect("the worker ends cleanly");
        });
    }
}

/// A crash at every write of the worker: the process dies between two of its commits (a write
/// that fails panics the worker, which nothing rolls forward), and a worker started over the same
/// database resumes from the stored positions and ends where a worker that never crashed ends. No
/// position ran ahead of its rows, no row of an uncommitted batch is there.
#[tokio::test]
async fn a_crash_at_every_write_of_the_worker_recovers_to_the_naive_recompute() {
    use sqlite_rs::FaultyDb;
    use sqlite_rs::Statement;

    let writes = {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir.path().join("hive.sqlite")).await;
        let (harness, worker) = (FaultyDb::new(db.clone()), FaultyDb::new(db));
        worker.disarm();
        let mut world = World::over(harness, worker.clone(), GroupScope::All, tiny()).await;
        scenario(&mut world).await;
        assert!(!world.crashed);
        world.stop().await.expect("the worker ends cleanly");
        worker.writes()
    };
    assert!(
        writes >= 6,
        "the worker writes in several transactions: {writes}"
    );
    for at in 0..writes {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir.path().join("hive.sqlite")).await;
        let worker = FaultyDb::new(db.clone());
        worker.arm_statement(at, Statement::Fail);
        let mut world =
            World::over(FaultyDb::new(db.clone()), worker, GroupScope::All, tiny()).await;
        scenario(&mut world).await;
        assert!(world.crashed, "the fault at write {at} was not reached");
        // the crash was already reaped by `quiesce`: nothing is left to stop
        world.stop().await.expect("a crashed worker is gone");
        // the process restarts over the same file
        let mut recovered = World::open(db, GroupScope::All).await;
        recovered.quiesce().await;
        assert!(!recovered.crashed);
        recovered.check().await;
        recovered.stop().await.expect("the worker ends cleanly");
    }
}

/// Undeclaring drops the part: the part is unserved from the first moment, then every row of it
/// goes with its declaration (no tombstone, none of the frontier family's pending memberships), and
/// declaring it again is a new life whose members are derived from nothing.
#[tokio::test]
async fn undeclaring_drops_the_part_and_a_part_declared_again_is_a_new_generation() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = World::open(
        file_db(&dir.path().join("hive.sqlite")).await,
        GroupScope::All,
    )
    .await;
    let (docs, principal) = (docs(), principals()[0]);
    for doc in &docs {
        world.delegate(*doc, principal, Power::Read).await;
        world.tree(*doc, true).await;
    }
    world.declare(&[principal]).await;
    world.quiesce().await;
    let part = group_part(principal);
    assert_eq!(world.members(&part).await.len(), docs.len());
    let first = world
        .generation(&part)
        .await
        .expect("a declared part exists");
    assert!(!world.pending(&frontier_part(&part)).await.is_empty());

    world.undeclare(&[principal]).await;
    world.quiesce().await;
    assert!(world.declared().await.is_empty(), "the declaration is gone");
    assert!(world.members(&part).await.is_empty());
    assert_eq!(world.generation(&part).await, None, "its life is over");
    // no row of the part is left, tombstones included
    assert_eq!(
        world.rows(&world.parts, &part).await,
        0,
        "the part keeps no log row"
    );
    assert!(
        world.pending(&frontier_part(&part)).await.is_empty(),
        "the frontier family is dropped with it"
    );

    world.declare(&[principal]).await;
    world.quiesce().await;
    world.check().await;
    assert_eq!(
        world.members(&part).await.len(),
        docs.len(),
        "it is derived again"
    );
    let second = world.generation(&part).await.expect("declared again");
    assert_ne!(second, first, "a part declared again is a new generation");
    world.stop().await.expect("the worker ends cleanly");
}

/// A change that may move more documents than the rescan threshold puts the part in `Rescanning`
/// (unserved) until its Keyline position reaches the job's end, and a part that is `Ready` and
/// untouched stays so.
#[tokio::test]
async fn a_large_change_rescans_the_part_and_it_is_ready_again_at_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let db = file_db(&dir.path().join("hive.sqlite")).await;
    let parts =
        crate::declared::open_parts(db.clone(), Arc::new(web_time::Instant::now), Rng::os())
            .await
            .unwrap();
    let principal = principals()[0];
    crate::declared::write(&parts, &[principal], Some(PartitionState::Ready)).await;
    let state = |db: Database| async move {
        let x = db.begin_read().await.unwrap();
        let row = queries::declared_one(&x, principal.to_bytes().to_vec())
            .await
            .unwrap()
            .unwrap();
        Database::end_read(x).await.unwrap();
        (
            PartitionState::from_sql(row.state),
            row.keyline_through,
            row.keyline_head,
        )
    };
    // the job's first chunk finds a large range: the part is rescanning until position 40
    work::write(
        &parts,
        Source::Keyline,
        vec![Settling {
            principal,
            intent: Intent {
                rescan_to: Some(40),
                ..Intent::default()
            },
            complete: None,
        }],
        &[],
        &BTreeMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(state(db.clone()).await, (PartitionState::Rescanning, 0, 40));
    // a position short of it keeps it rescanning
    work::write(
        &parts,
        Source::Keyline,
        Vec::new(),
        &[(principal, 39)],
        &BTreeMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        state(db.clone()).await,
        (PartitionState::Rescanning, 39, 40)
    );
    // the position that reaches it makes it ready, in the same transaction
    work::write(
        &parts,
        Source::Keyline,
        Vec::new(),
        &[(principal, 40)],
        &BTreeMap::new(),
    )
    .await
    .unwrap();
    assert_eq!(state(db.clone()).await, (PartitionState::Ready, 40, 40));
}

/// The two writers of frontier membership converge: what the worker pre-creates (pending, before
/// the frontier's payload exists) is exactly what the executor writes when the payload lands, the
/// frontier parts of the parts the document's object is in that the heads scope admits.
#[tokio::test]
async fn the_frontier_membership_the_worker_precreates_is_what_the_payload_makes_live() {
    let dir = tempfile::tempdir().unwrap();
    let scope = GroupScope::Parts([group_part(principals()[0])].into());
    let mut world = World::open(file_db(&dir.path().join("hive.sqlite")).await, scope).await;
    let (doc, [p0, p1]) = (docs()[0], [principals()[0], principals()[1]]);
    world.delegate(doc, p0, Power::Read).await;
    world.delegate(doc, p1, Power::Read).await;
    world.tree(doc, true).await;
    world.declare(&[p0, p1]).await;
    world.quiesce().await;
    world.check().await;

    // the executor's rule, at the payload: the frontier joins `frontier_part` of every part the
    // document's own object is in that the heads scope admits
    let document = DocumentId::from(doc);
    let object = world
        .parts
        .obj_states(&[object_key(document)])
        .await
        .unwrap()
        .remove(0)
        .expect("the tree's object has its payload");
    let admitted: BTreeSet<PartKey> = object
        .parts
        .iter()
        .filter(|part| world.heads.get().admits_part(part))
        .map(frontier_part)
        .collect();
    assert_eq!(admitted, [frontier_part(&group_part(p0))].into());
    let mut tx = world.parts.begin().await.unwrap();
    world
        .parts
        .heads()
        .set_payloads(
            &mut tx,
            vec![(
                automerge_heads_key(document),
                serde_json::json!({"heads": []}),
            )],
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let live = world
        .parts
        .heads()
        .obj_states(&[automerge_heads_key(document)])
        .await
        .unwrap()
        .remove(0)
        .expect("the frontier has its payload")
        .parts;
    assert_eq!(
        live, admitted,
        "the pending membership went live as the executor's rule says"
    );
    world.stop().await.expect("the worker ends cleanly");
}

/// A worker that never saw a part retire holds positions of a declaration the table no longer
/// has: the part was undeclared and declared again between two looks at the table, so the row
/// is `Backfilling` at 0 again, with the part of another generation. The worker must start the
/// new declaration from its stored positions, not keep walking from where the old one stood (which
/// left the part `Backfilling` for ever, its positions ahead of what the table says). A look at the
/// table is a pure input of the worker, so the sequence is played on the machine, not raced.
#[test]
fn a_declaration_made_again_between_two_looks_starts_from_its_stored_positions() {
    let principal = principals()[0];
    let row = |life: u8, state, keyline, trees| Declared {
        principal,
        state,
        keyline,
        trees,
        keyline_head: 9,
        trees_head: 9,
        life: Some(vec![life; 16]),
    };
    let snapshot = |declared| Snapshot {
        keyline: 9,
        trees: 9,
        declared,
    };
    let mut worker = Worker::new(tiny(), Arc::new(web_time::Instant::now));
    worker.refreshed(snapshot(vec![row(1, PartitionState::Ready, 7, 5)]));
    assert_eq!(worker.cohorts[0].position(&principal), Some(7));
    assert_eq!(worker.cohorts[1].position(&principal), Some(5));
    // a look at the same declaration moves nothing the table did not
    worker.refreshed(snapshot(vec![row(1, PartitionState::Ready, 7, 5)]));
    assert_eq!(worker.cohorts[0].position(&principal), Some(7));

    // undeclared and declared again before the next look: another generation, positions 0
    worker.refreshed(snapshot(vec![row(2, PartitionState::Backfilling, 0, 0)]));
    assert_eq!(worker.cohorts[0].position(&principal), Some(0));
    assert_eq!(worker.cohorts[1].position(&principal), Some(0));
    assert_eq!(
        worker
            .carriers
            .values()
            .filter(|c| c.members.contains(&principal))
            .count(),
        2,
        "one carrier per source walks the new declaration, and none the old"
    );
    assert!(
        worker
            .carriers
            .values()
            .all(|c| !c.members.contains(&principal) || c.walk.issued() == 0),
        "no carrier of the part stands where the old declaration did"
    );
}
