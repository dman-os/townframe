//! What an individual costs a hive that holds it and does not use it (section 5 of the
//! multi-individual design): heap per registered individual, heap per individual whose instance
//! is open, and the cost of opening one cold. Work is *counted* and asserted on (heap bytes and
//! allocations do not depend on the machine); wall time is only reported, as in `big_node`'s
//! `costs.rs` this follows. Counts are process-wide and only meaningful one test per process,
//! which is how nextest runs. Run with output shown to read the `COST` lines:
//!
//! ```text
//! cargo nextest run --release -p big_hive --no-capture -E 'test(/e2e::costs::/)'
//! ```
//!
//! Heap is the Rust heap only; SQLite's page cache goes to libc directly, which the database's
//! size accounts for instead.

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use std::time::Instant;

use keyhive_core::principal::individual::id::IndividualId;

use super::hub_keyhive::TestEmbedder;
use super::nodes::Node;
use crate::BigHive;

#[global_allocator]
static HEAP: CountingAllocator = CountingAllocator;

/// Off until a test in this module turns it on, so the rest of the binary pays one relaxed load
/// per allocation.
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
/// Bytes allocated and not yet freed since counting started. A block allocated before counting
/// and freed after drives it below zero, so only differences of it mean anything.
static LIVE: AtomicI64 = AtomicI64::new(0);

/// [`System`], counting: a `realloc` is one allocation of its new size, as dhat-rs counts it.
struct CountingAllocator;

impl CountingAllocator {
    fn count(live_delta: i64) {
        if COUNTING.load(Relaxed) {
            ALLOCATIONS.fetch_add(1, Relaxed);
            LIVE.fetch_add(live_delta, Relaxed);
        }
    }
}

// SAFETY: every call is forwarded unchanged to `System`; the counting touches only atomics and
// never allocates.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc(layout) };
        if !block.is_null() {
            Self::count(layout.size() as i64);
        }
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc_zeroed(layout) };
        if !block.is_null() {
            Self::count(layout.size() as i64);
        }
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        unsafe { System.dealloc(block, layout) };
        if COUNTING.load(Relaxed) {
            LIVE.fetch_sub(layout.size() as i64, Relaxed);
        }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(block, layout, new_size) };
        if !moved.is_null() {
            Self::count(new_size as i64 - layout.size() as i64);
        }
        moved
    }
}

/// The heap now, in bytes, relative to when counting started.
fn live() -> i64 {
    LIVE.load(Relaxed)
}

/// What one awaited operation allocated and how long it took.
struct Usage {
    wall: Duration,
    allocations: u64,
}

async fn measure<T>(work: impl Future<Output = T>) -> (T, Usage) {
    let before = ALLOCATIONS.load(Relaxed);
    let start = Instant::now();
    let out = Box::pin(work).await;
    let usage = Usage {
        wall: start.elapsed(),
        allocations: ALLOCATIONS.load(Relaxed) - before,
    };
    (out, usage)
}

/// A hive on a database that already holds `registered` individuals (seeds `1..=registered`),
/// restarted so that none is open, and the time and allocations of acting as the first of them
/// for the first time.
async fn cold_open(registered: u8) -> Usage {
    let embedder = TestEmbedder::new().await;
    let who: Vec<IndividualId> = (1..=registered)
        .map(|seed| embedder.individual(seed))
        .collect();
    let hive = BigHive::open(std::sync::Arc::clone(&embedder), Node::config()).await;
    for individual in &who {
        hive.register_individual(*individual)
            .await
            .expect("the embedder holds the seed");
    }
    hive.shutdown().await;

    // the same database, a new hive: no individual is open until one is acted as
    let hive = BigHive::open(std::sync::Arc::clone(&embedder), Node::config()).await;
    assert_eq!(hive.individuals().len(), usize::from(registered));
    let (_card, usage) = measure(hive.local_keyhive_contact_card(who[0])).await;
    hive.shutdown().await;
    usage
}

#[tokio::test]
async fn an_idle_individual_costs_bounded_heap_registered_and_open() {
    const FIRST: u8 = 4;
    const MORE: u8 = 20;
    let embedder = TestEmbedder::new().await;
    let hive = BigHive::open(std::sync::Arc::clone(&embedder), Node::config()).await;
    let who: Vec<IndividualId> = (1..=FIRST + MORE)
        .map(|seed| embedder.individual(seed))
        .collect();
    COUNTING.store(true, Relaxed);

    // registering writes the individual's rows and its keys; what stays in memory is what the
    // hive holds of an individual that is not in use
    for individual in &who[..usize::from(FIRST)] {
        hive.register_individual(*individual).await.unwrap();
    }
    let registered_first = live();
    for individual in &who[usize::from(FIRST)..] {
        hive.register_individual(*individual).await.unwrap();
    }
    let per_registered = (live() - registered_first) / i64::from(MORE);

    // acting as an individual opens its instance
    let opened_from = live();
    for individual in &who {
        hive.local_keyhive_contact_card(*individual).await;
    }
    let per_open = (live() - opened_from) / i64::from(FIRST + MORE);
    COUNTING.store(false, Relaxed);

    eprintln!("COST heap per registered individual: {per_registered} bytes");
    eprintln!("COST heap per open individual instance: {per_open} bytes");
    // The design estimated under 1 KB registered (measured: well under it) and 5 to 15 KB open
    // (measured: 250 KB to 650 KB across keyhive revisions, which is what an instance of keyhive holds); the bounds leave room
    // for the scaffolding around each and fail on a cost that scales with something else.
    assert!(
        per_registered < 16 * 1024,
        "a registered individual holds {per_registered} bytes"
    );
    assert!(
        per_open < 1024 * 1024,
        "an open individual instance holds {per_open} bytes"
    );
    hive.shutdown().await;
}

#[tokio::test]
async fn opening_an_individual_cold_costs_the_same_however_many_are_registered() {
    // The first opens in a process pay one-time initialisation (statics, the first connection),
    // which is not what is measured, and background tasks add noise to a process-wide count: the
    // least of five runs of each size is the operation's own.
    cold_open(2).await;
    COUNTING.store(true, Relaxed);
    let mut few = Vec::new();
    let mut many = Vec::new();
    for _ in 0..5 {
        few.push(cold_open(2).await);
        many.push(cold_open(24).await);
    }
    COUNTING.store(false, Relaxed);
    let least = |runs: &[Usage]| {
        runs.iter()
            .min_by_key(|run| run.allocations)
            .map(|run| (run.wall, run.allocations))
            .expect("runs were made")
    };
    let (few_wall, few_allocations) = least(&few);
    let (many_wall, many_allocations) = least(&many);

    eprintln!(
        "COST cold open of an individual, 2 registered: {few_wall:?}, {few_allocations} allocations"
    );
    eprintln!(
        "COST cold open of an individual, 24 registered: {many_wall:?}, {many_allocations} allocations"
    );
    // counted work, not wall time: the open reads one individual's rows
    assert!(
        (many_allocations as f64) <= (few_allocations as f64) * 2.0,
        "cold open grows with the registry: {few_allocations} allocations for 2, {many_allocations} for 24"
    );
}
