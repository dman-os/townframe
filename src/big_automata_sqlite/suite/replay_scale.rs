//! A replay round over hundreds and thousands of object routes, on the SQLite store: what it
//! costs in statements, in policy calls and in wall time, at 100, 1,000 and 5,000 routes.
//!
//! A round's cost is bounded by its page, not by how many routes it names: the statements it runs
//! and the policy calls it makes are constants (the policy is asked once for all of a round's
//! objects, the log is read through a few statements that carry every route), and only its wall
//! time grows with the routes, linearly. The test prints a `SCALE` line for each size (run it
//! with `--no-capture`) and asserts the bounds.

use std::num::NonZeroUsize;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use big_automata::part_store::AccessLevel;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::AuthorizedPage;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::Verdict;
use big_automata::rev::Limits;
use futures::executor::block_on;
use sqlite_rs::FaultyDb;
use sqlite_rs::QueryExecutor;

use super::RUNTIME;
use crate::SqliteAccessRows;
use crate::SqlitePartStore;
use crate::interlude::*;

const PARTS: usize = 10;
const PAGE: usize = 1024;

/// The stock policy, counting how often it is asked, and making an object's verdict and listing
/// cost a statement each, as a policy that reads certificates does.
#[derive(Clone, Default)]
struct Counting {
    calls: Arc<AtomicUsize>,
    stock: SqliteAccessRows,
}

impl<X: QueryExecutor> AccessPolicy<X> for Counting {
    async fn verdict(
        &self,
        tx: &X,
        part: &PartKey,
        principal: &PeerKey,
    ) -> Res<big_automata::part_store::Verdict> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.stock.verdict(tx, part, principal).await
    }

    async fn object_verdict(&self, tx: &X, _: &ObjKey, _: &PeerKey) -> Res<Verdict> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        tx.query("SELECT 1", ()).await?;
        Ok(Verdict::Denied)
    }

    async fn lists(&self, tx: &X, _: &ObjKey, _: &PeerKey) -> Res<bool> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        tx.query("SELECT 1", ()).await?;
        Ok(true)
    }

    /// A policy that reads certificates answers a round's objects with one read.
    async fn object_verdicts(&self, tx: &X, objs: &[&ObjKey], _: &PeerKey) -> Res<Vec<Verdict>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        tx.query("SELECT 1", ()).await?;
        Ok(vec![Verdict::Denied; objs.len()])
    }

    async fn lists_many(&self, tx: &X, objs: &[&ObjKey], _: &PeerKey) -> Res<Vec<bool>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        tx.query("SELECT 1", ()).await?;
        Ok(vec![true; objs.len()])
    }

    async fn verdicts(&self, tx: &X, parts: &[&PartKey], principal: &PeerKey) -> Res<Vec<Verdict>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.stock.verdicts(tx, parts, principal).await
    }
}

fn obj(index: usize) -> ObjKey {
    ObjKey::new(&(index as u64).to_be_bytes())
}

fn part(index: usize) -> PartKey {
    PartKey::new(&(index as u64).to_be_bytes())
}

struct Measured {
    statements: u64,
    calls: usize,
    wall: std::time::Duration,
}

/// A round over `routes` object routes from cursor 0, measured.
async fn round(routes: usize) -> Res<Measured> {
    let me = PeerKey::new(b"scale-peer");
    let db = FaultyDb::new(RUNTIME.ephemeral(crate::MIGRATIONS)?);
    let policy = Counting::default();
    let store =
        SqlitePartStore::open(db.clone(), super::clock(), super::rng(), policy.clone()).await?;
    let mut tx = store.begin().await?;
    SqliteAccessRows
        .grant(
            &mut tx,
            &(0..PARTS)
                .map(|row| (part(row), me.clone(), AccessLevel::Read))
                .collect::<Vec<_>>(),
        )
        .await?;
    tx.commit().await?;
    for chunk in (0..routes).collect::<Vec<_>>().chunks(500) {
        let objs = chunk.iter().map(|row| obj(*row)).collect::<Vec<_>>();
        let mut tx = store.begin().await?;
        store
            .set_payloads(
                &mut tx,
                objs.iter()
                    .map(|obj| (obj.clone(), serde_json::json!(1)))
                    .collect(),
            )
            .await?;
        store
            .add_members(
                &mut tx,
                &chunk
                    .iter()
                    .map(|row| (obj(*row), part(row % PARTS)))
                    .collect::<Vec<_>>(),
            )
            .await?;
        tx.commit().await?;
    }
    let latest = PartStoreServe::latest_rev(&store).await?;
    let wanted = LogRoutes {
        parts: default(),
        objects: (0..routes).map(|row| (obj(row), 0)).collect(),
    };
    let limits = Limits {
        max_entries: NonZeroUsize::new(PAGE).expect("nonzero"),
        max_bytes: None,
    };
    let mut page = AuthorizedPage::default();
    policy.calls.store(0, Ordering::Relaxed);
    db.reset_statements();
    let started = Instant::now();
    store
        .read_authorized(&me, &wanted, 0, latest, limits, &mut page)
        .await?;
    let wall = started.elapsed();
    assert_eq!(page.objects.len(), routes);
    assert!(
        page.objects
            .iter()
            .all(|verdict| *verdict == big_automata::part_store::ReadVerdict::Permitted),
        "every object is a live member of a granted part"
    );
    assert!(!page.rows.entries.is_empty(), "the page carries rows");
    Ok(Measured {
        statements: db.statements(),
        calls: policy.calls.load(Ordering::Relaxed),
        wall,
    })
}

#[test]
fn a_round_over_many_object_routes_costs_a_constant_number_of_statements_and_policy_calls() {
    let sizes = [100, 1_000, 5_000];
    let measured = sizes
        .iter()
        .map(|size| {
            let measured = block_on(round(*size)).expect("a round");
            println!(
                "SCALE routes={size}: {} statements, {} policy calls, {:?}",
                measured.statements, measured.calls, measured.wall
            );
            measured
        })
        .collect::<Vec<_>>();
    for (size, measured) in sizes.iter().zip(&measured) {
        assert!(
            measured.statements <= 40,
            "{size} routes took {} statements",
            measured.statements
        );
        assert!(
            measured.calls <= 8,
            "{size} routes made {} policy calls",
            measured.calls
        );
    }
    // wall time is linear in the routes: 50 times the routes costs well under 50 times squared
    assert!(
        measured[2].wall < measured[0].wall * 50 * 8,
        "{:?} at 5,000 routes against {:?} at 100",
        measured[2].wall,
        measured[0].wall
    );
}
