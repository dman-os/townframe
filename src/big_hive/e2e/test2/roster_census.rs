//! What a roster change costs a hive at drawer scale (ledger item C90). The shape is ADR 073's
//! drawer: a role group `Members` of M individuals, and D documents founded with `Members` as a
//! root at `Read`. Three operations are measured, each as one [`Plan::memberships`] commit:
//! adding a member, removing one (a revocation), and rotating (one removal and one addition in the
//! same plan).
//!
//! Every measurement is printed as a `COST roster M=.. D=.. op=..: ..` line: wall time; the
//! exclusive keyhive lock's holds (`crate::keyhive_driver::LOCK_HOLDS`, which is also the single
//! writer's hold); the rows the operation added to Keyline's `keyline_reach` and `keyline_live`
//! and the certificates it issued; the CGKA operations the store gained (`kh_cgka_op` rows, adds
//! and removes both: the fork keeps no counter that tells them apart); keyhive reconciliations and
//! the reader reads they made (`keyhive_core::keyhive::INSTR_*`); and SQLite write leases. Counted
//! work does not depend on the machine and is asserted to be positive; wall time is only reported.
//! The setup (founding the D documents, in plans of [`FOUNDING_CHUNK`]) is reported too, as
//! `op=setup`.
//!
//! The M members are individuals registered in ONE hive (`hive_on`): registered individuals have
//! prekeys, and one hive's `introduce` of their cards is cheaper than a peer per member. The
//! sizes default to a small scene; for the numbers at scale, run in release under the `census`
//! profile (`.config/nextest.toml`: the default profile kills a test after 120 s) and one test per
//! process:
//!
//! ```text
//! BIG_HIVE_COSTS_ROSTER_MEMBERS=100 BIG_HIVE_COSTS_ROSTER_DOCS=1000 \
//!   cargo nextest run --release --profile census -p big_hive --no-capture -E 'test(/roster_census/)'
//! ```

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use std::time::Instant;

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;

use super::super::costs::sizes;
use super::super::hub_keyhive::Db;
use super::super::multi_individual::hive_on;
use super::super::multi_individual::introduce;
use crate::BigHive;
use crate::MembershipBatch;
use crate::NewDoc;
use crate::Plan;
use crate::Reach;

/// Documents founded per plan during setup: a plan is one keyhive run and one transaction, and
/// one plan of every document would hold the exclusive lock for all of them at once.
const FOUNDING_CHUNK: usize = 100;

/// The counters a run keeps, read at one moment.
struct Marks {
    at: Instant,
    reach: i64,
    live: i64,
    certificates: i64,
    cgka_ops: i64,
    reconciles: u64,
    readers_reads: u64,
    write_leases: u64,
}

impl Marks {
    /// Read the counters, and start a fresh record of the lock's holds.
    async fn take(db: &Database) -> Self {
        crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clear();
        let count = async |table: &str| -> i64 {
            let mut sql = sqlite_rs::Sql::new("SELECT count(*) FROM ");
            sql.ident(table);
            sql.query(db)
                .await
                .expect("the table counts")
                .one::<(i64,)>()
                .expect("one count")
                .0
        };
        Self {
            reach: count("keyline_reach").await,
            live: count("keyline_live").await,
            certificates: count("keyline_certificates").await,
            cgka_ops: count("kh_cgka_op").await,
            reconciles: keyhive_core::keyhive::INSTR_RECONCILES.load(Relaxed),
            readers_reads: keyhive_core::keyhive::INSTR_READERS_READS.load(Relaxed),
            write_leases: sqlite_rs::INSTR_SQL[0].load(Relaxed),
            // last, so the counting above is not in the wall
            at: Instant::now(),
        }
    }

    /// Print what happened since `self` as one `COST` line.
    async fn report(self, db: &Database, members: usize, docs: usize, op: &str) {
        let wall = self.at.elapsed();
        let holds = crate::keyhive_driver::LOCK_HOLDS.lock().unwrap().clone();
        let after = Self::take(db).await;
        let sum: Duration = holds.iter().sum();
        let max = holds.iter().max().copied().unwrap_or_default();
        let reconciles = after.reconciles - self.reconciles;
        let cgka_ops = after.cgka_ops - self.cgka_ops;
        eprintln!(
            "COST roster M={members} D={docs} op={op}: wall {wall:?}; lock holds {} (sum {sum:?}, max {max:?}); keyline_reach {:+}; keyline_live {:+}; certificates {:+}; cgka ops {cgka_ops}; reconciles {reconciles} (readers reads {}); write leases {}",
            holds.len(),
            after.reach - self.reach,
            after.live - self.live,
            after.certificates - self.certificates,
            after.readers_reads - self.readers_reads,
            after.write_leases - self.write_leases,
        );
        assert!(
            !holds.is_empty()
                && reconciles > 0
                && cgka_ops > 0
                && after.certificates > self.certificates,
            "the {op} took the lock, reconciled, issued CGKA operations and certificates"
        );
    }
}

/// Everyone in `who` reaches every document in `docs` (`expected`), or none of them does.
async fn assert_reach(
    hive: &Arc<BigHive<Db>>,
    docs: &[DocumentId],
    who: &[IndividualId],
    expected: bool,
) {
    let resources: Vec<Identifier> = docs.iter().map(|doc| Identifier::from(*doc)).collect();
    let members = hive.members_of(&resources, Reach::Flattened).await;
    for doc in &resources {
        for member in who {
            assert_eq!(
                members[doc].contains_key(&Identifier::from(*member)),
                expected,
                "{member:?} reaching {doc:?}"
            );
        }
    }
}

/// Run `batch` as the plan of `admin`, timing it.
async fn commit(
    hive: &Arc<BigHive<Db>>,
    db: &Database,
    admin: IndividualId,
    batch: MembershipBatch,
    size: (usize, usize),
    op: &str,
) {
    let marks = Marks::take(db).await;
    let mut plan = Plan::<Db, ()>::new(hive);
    plan.memberships(admin, batch);
    hive.write_docs(plan)
        .await
        .expect("the roster change commits");
    marks.report(db, size.0, size.1, op).await;
}

#[tokio::test]
async fn census_a_roster_change_by_members_and_documents() {
    for members in sizes("BIG_HIVE_COSTS_ROSTER_MEMBERS", &[8]) {
        for docs in sizes("BIG_HIVE_COSTS_ROSTER_DOCS", &[50]) {
            roster(members, docs).await;
        }
    }
}

async fn roster(members: usize, docs: usize) {
    let size = (members, docs);
    // admin, the members, and the two individuals that join
    let seeds: Vec<u8> = (1..=u8::try_from(members + 3).expect("seeds are bytes")).collect();
    let (embedder, hive, who) = hive_on(&seeds).await;
    let db = embedder.database();
    let admin = who[0];
    for other in &who[1..] {
        introduce(&hive, admin, *other).await;
    }
    let roster = &who[1..=members];
    let joiners = &who[members + 1..];

    // setup: the role with its members, then the documents rooted in it
    let marks = Marks::take(&db).await;
    let role: GroupId = hive
        .create_group_with_parents(admin, vec![])
        .await
        .expect("the role is founded");
    let mut batch = MembershipBatch::new();
    for member in roster {
        batch.add(*member, role, Power::Edit);
    }
    let mut plan = Plan::<Db, ()>::new(&hive);
    plan.memberships(admin, batch);
    hive.write_docs(plan).await.expect("the roster commits");
    let mut documents = Vec::with_capacity(docs);
    while documents.len() < docs {
        let mut plan = Plan::<Db, ()>::new(&hive);
        let chunk = FOUNDING_CHUNK.min(docs - documents.len());
        for _ in 0..chunk {
            let reservation = hive.reserve_doc();
            documents.push(reservation.id());
            plan.found(
                admin,
                NewDoc {
                    roots: Some(vec![
                        (Identifier::from(role).into(), Power::Read),
                        (admin.into(), Power::Edit),
                    ]),
                    reservation: Some(&reservation),
                    ..NewDoc::default()
                },
            )
            .expect("the content is storable");
        }
        hive.write_docs(plan)
            .await
            .expect("the documents are founded");
    }
    marks.report(&db, members, docs, "setup").await;
    assert_reach(&hive, &documents, roster, true).await;

    // 1. add one member
    let mut batch = MembershipBatch::new();
    batch.add(joiners[0], role, Power::Edit);
    commit(&hive, &db, admin, batch, size, "add").await;
    assert_reach(&hive, &documents, &joiners[..1], true).await;

    // 2. remove one member
    let mut batch = MembershipBatch::new();
    batch.revoke(roster[0], role, true);
    commit(&hive, &db, admin, batch, size, "remove").await;
    assert_reach(&hive, &documents, &roster[..1], false).await;

    // 3. rotate: remove one and add one in the same plan
    let mut batch = MembershipBatch::new();
    batch.revoke(roster[1], role, true);
    batch.add(joiners[1], role, Power::Edit);
    commit(&hive, &db, admin, batch, size, "rotate").await;
    assert_reach(&hive, &documents, &roster[1..2], false).await;
    assert_reach(&hive, &documents, &joiners[1..], true).await;

    hive.shutdown().await;
}
