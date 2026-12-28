//! What an individual costs a hive that holds it and does not use it (section 5 of the
//! multi-individual design): heap per registered individual, heap per individual whose instance
//! is open, and the cost of opening one cold. Work is *counted* and asserted on (heap bytes and
//! allocations do not depend on the machine); wall time is only reported, as in `big_node`'s
//! `costs.rs` this follows. Counts are process-wide and only meaningful one test per process,
//! which is how nextest runs. Run with output shown to read the `COST` lines:
//!
//! ```text
//! cargo nextest run --release -p big_hive --no-capture -E 'test(/^tests::costs::/)'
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
use crate::HiveNamespaces as _;

use std::collections::BTreeMap;

use automerge::ROOT;
use automerge::transaction::Transactable as _;
use futures::future::join_all;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;

use super::hub_keyhive::SQLITE;
use super::two_hives::Site;
use super::two_hives::link;
use crate::NewDoc;

use std::sync::Arc;

use crate::keyhive_driver::INSTANCES_CLOSED;
use crate::keyhive_driver::INSTANCES_OPENED;

#[global_allocator]
static HEAP: CountingAllocator = CountingAllocator;

/// Off until a test in this module turns it on, so the rest of the binary pays one relaxed load
/// per allocation.
pub(crate) static COUNTING: AtomicBool = AtomicBool::new(false);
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
            profile::allocated(block, layout.size());
        }
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc_zeroed(layout) };
        if !block.is_null() {
            Self::count(layout.size() as i64);
            profile::allocated(block, layout.size());
        }
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // forgotten before the address can be handed out again
        profile::freed(block);
        unsafe { System.dealloc(block, layout) };
        if COUNTING.load(Relaxed) {
            LIVE.fetch_sub(layout.size() as i64, Relaxed);
        }
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        profile::freed(block);
        let moved = unsafe { System.realloc(block, layout, new_size) };
        if !moved.is_null() {
            Self::count(new_size as i64 - layout.size() as i64);
            profile::allocated(moved, new_size);
        }
        moved
    }
}

/// A heap profile: while on, every allocation's stack is recorded against its address, so the
/// bytes still live afterwards can be attributed to who allocated them. Slow (a stack walk per
/// allocation) and only for [`census_heap_of_an_individual_by_owner`].
mod profile {
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering::Relaxed;

    const DEPTH: usize = 64;

    static ON: AtomicBool = AtomicBool::new(false);
    static TABLE: Mutex<Option<Table>> = Mutex::new(None);

    thread_local! {
        /// The profiler's own allocations (its tables, the unwinder's) are not profiled.
        static INSIDE: Cell<bool> = const { Cell::new(false) };
    }

    #[derive(Default)]
    struct Table {
        /// address -> (stack, size)
        live: HashMap<usize, (u32, usize)>,
        stacks: Vec<Box<[usize]>>,
        interned: HashMap<Box<[usize]>, u32>,
    }

    /// Run `body` unless the profiler is already running on this thread.
    fn guarded(body: impl FnOnce()) {
        if INSIDE
            .try_with(|inside| inside.replace(true))
            .unwrap_or(true)
        {
            return;
        }
        body();
        INSIDE.with(|inside| inside.set(false));
    }

    pub(super) fn allocated(block: *mut u8, size: usize) {
        if !ON.load(Relaxed) {
            return;
        }
        guarded(|| {
            let mut frames = [0usize; DEPTH];
            let mut depth = 0;
            // SAFETY: the callback only copies instruction pointers, and this thread is not
            // inside another walk (`guarded`).
            unsafe {
                backtrace::trace_unsynchronized(|frame| {
                    frames[depth] = frame.ip() as usize;
                    depth += 1;
                    depth < DEPTH
                });
            }
            let mut table = TABLE.lock().unwrap();
            let Some(table) = table.as_mut() else { return };
            let stack = match table.interned.get(&frames[..depth]) {
                Some(stack) => *stack,
                None => {
                    let id = table.stacks.len() as u32;
                    let boxed: Box<[usize]> = frames[..depth].into();
                    table.stacks.push(boxed.clone());
                    table.interned.insert(boxed, id);
                    id
                }
            };
            table.live.insert(block as usize, (stack, size));
        });
    }

    pub(super) fn freed(block: *mut u8) {
        if !ON.load(Relaxed) {
            return;
        }
        guarded(|| {
            if let Some(table) = TABLE.lock().unwrap().as_mut() {
                table.live.remove(&(block as usize));
            }
        });
    }

    pub(super) fn start() {
        guarded(|| *TABLE.lock().unwrap() = Some(Table::default()));
        ON.store(true, Relaxed);
    }

    /// Stop, and return the live bytes and blocks per stack with the stack's frames symbolised,
    /// innermost first, largest first.
    pub(super) fn stop() -> Vec<(usize, usize, Vec<String>)> {
        ON.store(false, Relaxed);
        let table = TABLE.lock().unwrap().take().expect("started");
        let mut per_stack: HashMap<u32, (usize, usize)> = HashMap::new();
        for (stack, size) in table.live.values() {
            let entry = per_stack.entry(*stack).or_default();
            entry.0 += size;
            entry.1 += 1;
        }
        let mut out: Vec<_> = per_stack
            .into_iter()
            .map(|(stack, (bytes, blocks))| {
                let frames = table.stacks[stack as usize]
                    .iter()
                    .map(|ip| {
                        let mut name = String::new();
                        // an ip inside an inlined call resolves to several symbols, innermost first
                        backtrace::resolve(*ip as *mut std::ffi::c_void, |symbol| {
                            if let Some(found) = symbol.name() {
                                if !name.is_empty() {
                                    name.push_str(" <inlined-into> ");
                                }
                                name.push_str(&found.to_string());
                            }
                        });
                        name
                    })
                    .collect();
                (bytes, blocks, frames)
            })
            .collect();
        out.sort_by_key(|(bytes, ..)| std::cmp::Reverse(*bytes));
        out
    }
}

/// The heap now, in bytes, relative to when counting started.
fn live() -> i64 {
    LIVE.load(Relaxed)
}

/// What one awaited operation allocated and how long it took.
pub(crate) struct Usage {
    pub(crate) wall: Duration,
    pub(crate) allocations: u64,
}

pub(crate) async fn measure<T>(work: impl Future<Output = T>) -> (T, Usage) {
    let before = ALLOCATIONS.load(Relaxed);
    let start = Instant::now();
    let out = Box::pin(work).await;
    let usage = Usage {
        wall: start.elapsed(),
        allocations: ALLOCATIONS.load(Relaxed) - before,
    };
    (out, usage)
}

/// Process CPU time (utime and stime of every thread, dead ones included), in milliseconds. The
/// kernel counts it in ticks of 10 ms, so read it over an operation that repeats or runs long.
pub(crate) fn cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").expect("procfs");
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .expect("the comm field ends in a parenthesis")
        .1
        .split_whitespace()
        .collect();
    // fields 14 and 15 of stat, counted from the pid, are utime and stime
    (fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()) * 10
}

/// Resident set size of the whole process, in bytes.
pub(crate) fn resident() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("procfs");
    let line = status
        .lines()
        .find(|line| line.starts_with("VmRSS:"))
        .expect("VmRSS");
    line.split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        * 1024
}

/// Live threads of the process.
pub(crate) fn threads() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("procfs");
    let line = status
        .lines()
        .find(|line| line.starts_with("Threads:"))
        .expect("Threads");
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// What one operation, or a run of them, cost the whole process: the bench's table row.
/// Everything but `wall` is a count and does not depend on the machine.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cost {
    pub wall: Duration,
    /// Process CPU, 10 ms resolution: read it over a burst.
    pub cpu_ms: u64,
    /// Allocations, if the counting allocator was on.
    pub allocations: u64,
    /// SQLite write leases (each a transaction or a statement outside one) and read leases.
    pub write_leases: u64,
    pub read_leases: u64,
    pub gate_wait: Duration,
    pub worker_jobs: u64,
    pub worker_busy: Duration,
    /// The longest the single writer was held by one lease, and the total hold of all.
    pub hold_max: Duration,
    pub hold_total: Duration,
    /// Batches prepared again after a `StaleWrite`.
    pub restarts: u64,
}

/// A running measurement: [`Probe::start`] before the operation, [`Probe::stop`] after.
pub(crate) struct Probe {
    start: Instant,
    cpu: u64,
    pub(crate) allocations: u64,
    sql: [u64; 5],
    hold: [u64; 3],
    restarts: u64,
}

impl Probe {
    pub(crate) fn start() -> Self {
        // the hold's maximum is read as the largest since this reset
        sqlite_rs::INSTR_WRITE_HOLD[0].store(0, Relaxed);
        Self {
            start: Instant::now(),
            cpu: cpu_ms(),
            allocations: ALLOCATIONS.load(Relaxed),
            sql: std::array::from_fn(|at| sqlite_rs::INSTR_SQL[at].load(Relaxed)),
            hold: std::array::from_fn(|at| sqlite_rs::INSTR_WRITE_HOLD[at].load(Relaxed)),
            restarts: crate::keyhive_driver::PREPARE_RESTARTS.load(Relaxed),
        }
    }

    pub(crate) fn stop(self) -> Cost {
        let wall = self.start.elapsed();
        let sql: [u64; 5] =
            std::array::from_fn(|at| sqlite_rs::INSTR_SQL[at].load(Relaxed) - self.sql[at]);
        let hold: [u64; 3] =
            std::array::from_fn(|at| sqlite_rs::INSTR_WRITE_HOLD[at].load(Relaxed) - self.hold[at]);
        Cost {
            wall,
            cpu_ms: cpu_ms() - self.cpu,
            allocations: ALLOCATIONS.load(Relaxed) - self.allocations,
            write_leases: sql[0],
            read_leases: sql[1],
            gate_wait: Duration::from_nanos(sql[2]),
            worker_jobs: sql[3],
            worker_busy: Duration::from_nanos(sql[4]),
            // the maximum was reset at start, so it is read as it stands, not as a difference
            hold_max: Duration::from_nanos(sqlite_rs::INSTR_WRITE_HOLD[0].load(Relaxed)),
            hold_total: Duration::from_nanos(hold[1]),
            restarts: crate::keyhive_driver::PREPARE_RESTARTS.load(Relaxed) - self.restarts,
        }
    }
}

impl Cost {
    /// The row `x/instr-summary.ts` reads (`INSTR <op> <ordinal>: wall .. cpu ..`): every
    /// `<word> <number>[unit]` pair is a metric.
    pub(crate) fn instr(&self, op: &str, ordinal: usize) {
        eprintln!(
            "INSTR {op} {ordinal}: wall {:.2?} cpu {} ms allocations {} write_leases {} read_leases {} gate_wait {:.2?} jobs {} job_busy {:.2?} hold_max {:.2?} hold_total {:.2?} restarts {}",
            self.wall,
            self.cpu_ms,
            self.allocations,
            self.write_leases,
            self.read_leases,
            self.gate_wait,
            self.worker_jobs,
            self.worker_busy,
            self.hold_max,
            self.hold_total,
            self.restarts,
        );
    }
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
    // the first database work of a process pays one-time initialisation, which is not an
    // individual's: registering one on a throwaway database pays it before the count starts
    let warm = TestEmbedder::new().await;
    let throwaway = BigHive::open(std::sync::Arc::clone(&warm), Node::config()).await;
    throwaway
        .register_individual(warm.individual(99))
        .await
        .unwrap();
    throwaway.shutdown().await;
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

// ---------------------------------------------------------------------------------------------
// The census: what a hive costs per individual, per write, per re-grant and per synced document.
// The sizes default to what a debug run finishes quickly; set the variables to scale them (the
// numbers in `docs/scratch/big-hive-cost-census.md` were taken in release):
//
//   BIG_HIVE_COSTS_INDIVIDUALS=1,10,50   individuals per hive
//   BIG_HIVE_COSTS_WRITES=20             single writes, and the size of the burst is 100 fixed
//   BIG_HIVE_COSTS_REVOCATIONS=1,10,50   revocations before the re-grant
//   BIG_HIVE_COSTS_CHANGES=1000          changes of the one document synced
//   BIG_HIVE_COSTS_PART_DOCS=500         documents of the part synced
// ---------------------------------------------------------------------------------------------

/// The phase timings are `tracing` lines: they print when `RUST_LOG_TEST` asks for them.
fn tracing_if_asked() {
    if std::env::var_os("RUST_LOG_TEST").is_some() {
        utils_rs::testing::setup_tracing_once();
    }
}

/// `BIG_HIVE_COSTS_CALLERS=1` switches on the sampling of who takes SQLite leases (every 16th lease's backtrace, slow; off otherwise):
/// [`callers_reset`] before the operation, [`callers_dump`] after.
fn callers_reset() {
    if std::env::var_os("BIG_HIVE_COSTS_CALLERS").is_some() {
        *sqlite_rs::INSTR_SQL_CALLERS.lock().unwrap() = Some(std::collections::HashMap::new());
    }
}

fn callers_dump(op: &str) {
    if std::env::var_os("BIG_HIVE_COSTS_CALLERS").is_none() {
        return;
    }
    let mut callers: Vec<(String, u64)> = sqlite_rs::INSTR_SQL_CALLERS
        .lock()
        .unwrap()
        .take()
        .unwrap_or_default()
        .into_iter()
        .collect();
    callers.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    for (caller, count) in callers.iter().take(80) {
        eprintln!("INSTR sql caller of {op} x16 {count}: {caller}");
    }
}

pub(super) fn sizes(variable: &str, default: &[usize]) -> Vec<usize> {
    std::env::var(variable).map_or_else(
        |_| default.to_vec(),
        |value| {
            value
                .split(',')
                .map(|size| size.parse().expect("a size"))
                .collect()
        },
    )
}

fn median<T: Ord + Copy>(mut samples: Vec<T>) -> T {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

/// The documents' changes: one automerge transaction per change, so each is a commit of its own.
fn history(changes: usize) -> automerge::Automerge {
    let mut doc = automerge::Automerge::new();
    for change in 0..changes {
        let mut tx = doc.transaction();
        tx.put(ROOT, format!("k{change}"), "v").unwrap();
        tx.commit();
    }
    doc
}

/// What the hive holds, per individual, before any document: heap, resident memory, threads and
/// the connections the SQLite runtime has open. The first individual's share includes the
/// hive's own, so the second column differences the sizes.
#[tokio::test]
async fn census_an_individual_costs_this_much_before_it_holds_a_document() {
    // the first open of a process pays one-time initialisation, which is not what is measured
    Site::open(&[1]).await.shutdown().await;
    let mut previous: Option<(usize, i64)> = None;
    for individuals in sizes("BIG_HIVE_COSTS_INDIVIDUALS", &[1, 10]) {
        let seeds: Vec<u8> = (1..=individuals).map(|seed| seed as u8).collect();
        COUNTING.store(true, Relaxed);
        let (heap, rss, threads_before, connections) = (
            live(),
            resident(),
            threads(),
            SQLITE.open_connection_count(),
        );
        let probe = Probe::start();
        let site = Site::open(&seeds).await;
        let cost = probe.stop();
        let heap_after = live() - heap;
        let rss_after = resident() as i64 - rss as i64;
        let threads_after = threads() as i64 - threads_before as i64;
        let connections_after = SQLITE.open_connection_count() - connections;
        // acting once opens each individual's instance, as a first use does
        for individual in &site.who {
            site.hive.local_keyhive_contact_card(*individual).await;
        }
        let open_heap = live() - heap;
        COUNTING.store(false, Relaxed);
        cost.instr(&format!("boot {individuals} individuals"), individuals);
        let per = |total: i64| total / individuals as i64;
        eprintln!(
            "COST {individuals} individuals: heap {} KB served, {} KB after first use ({} KB per individual); rss {} KB; threads +{threads_after}; sqlite connections +{connections_after}; boot {:?}",
            heap_after / 1024,
            open_heap / 1024,
            per(open_heap) / 1024,
            rss_after / 1024,
            cost.wall,
        );
        if let Some((before, heap_before)) = previous {
            eprintln!(
                "COST marginal individual between {before} and {individuals}: {} KB heap",
                (open_heap - heap_before) / (individuals - before) as i64 / 1024
            );
        }
        previous = Some((individuals, open_heap));
        site.shutdown().await;
    }
}

/// One put on `doc` as the individual.
async fn put(site: &Site, i: usize, doc: DocumentId, key: String) {
    let handle = site
        .hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    handle
        .edit(
            site.who[i],
            crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "v")),
        )
        .await
        .expect("the individual writes");
}

/// Rows the part store has restamped (their rev is above `rev`) in any of the hive's namespaces, and
/// the store's rev.
async fn restamped(site: &Site, rev: i64) -> (i64, i64) {
    let db = site.db();
    let x = db.begin_read().await.unwrap();
    let heads = site.hive.automerge_heads_part_store();
    let mut rows = 0;
    for namespace in [
        heads.docs(),
        heads.clone(),
        heads.access(),
        heads.arrivals(),
    ] {
        rows += crate::sqlite::queries::members_restamped_since(&x, namespace.namespace_id(), rev)
            .await
            .unwrap();
    }
    let head = crate::sqlite::queries::automata_meta_rev(&x).await.unwrap();
    <sqlite_rs::Database as sqlite_rs::SqliteDb>::end_read(x)
        .await
        .unwrap();
    (rows, head)
}

/// A single write, a burst of 100 one after another, and a burst of 100 at once, on one document
/// of a hive whose individual founded it. Read the `INSTR keyhive encrypt`, `INSTR keyhive apply`
/// and `INSTR executor execute` lines for the phases (`x/instr-summary.ts`).
#[tokio::test]
async fn census_a_write_and_a_burst_on_one_document() {
    const BURST: usize = 100;
    tracing_if_asked();
    let site = Site::open(&[1]).await;
    let doc = site.create(0).await;
    for warm in 0..5 {
        put(&site, 0, doc, format!("warm{warm}")).await;
    }
    COUNTING.store(true, Relaxed);

    let singles = sizes("BIG_HIVE_COSTS_WRITES", &[20])[0];
    let mut costs = Vec::new();
    let (mut rows, mut rev) = (0, 0);
    for ordinal in 0..singles {
        // nothing is above the largest rev: this reads the store's rev as it stands
        let (_, before) = restamped(&site, i64::MAX).await;
        let probe = Probe::start();
        put(&site, 0, doc, format!("single{ordinal}")).await;
        let cost = probe.stop();
        let (restamped_rows, head) = restamped(&site, before).await;
        (rows, rev) = (restamped_rows, head - before);
        cost.instr("single write", ordinal);
        costs.push(cost);
    }
    eprintln!(
        "COST single write: p50 wall {:?}, write leases {}, read leases {}, hold max {:?}; part store rev +{rev}, {rows} member rows restamped per write",
        median(costs.iter().map(|cost| cost.wall).collect()),
        median(costs.iter().map(|cost| cost.write_leases).collect()),
        median(costs.iter().map(|cost| cost.read_leases).collect()),
        median(costs.iter().map(|cost| cost.hold_max).collect()),
    );

    let probe = Probe::start();
    for ordinal in 0..BURST {
        put(&site, 0, doc, format!("seq{ordinal}")).await;
    }
    let sequential = probe.stop();
    sequential.instr("burst of 100, one after another", BURST);

    // at once: every write is in flight before the first commits
    let handle = site
        .hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    let who = site.who[0];
    let probe = Probe::start();
    join_all((0..BURST).map(|ordinal| {
        let handle = &handle;
        async move {
            handle
                .edit(
                    who,
                    crate::DocEdit::plain(move |tx| tx.put(ROOT, format!("par{ordinal}"), "v")),
                )
                .await
                .expect("the individual writes")
        }
    }))
    .await;
    let concurrent = probe.stop();
    concurrent.instr("burst of 100, all at once", BURST);
    COUNTING.store(false, Relaxed);
    eprintln!(
        "COST burst of {BURST}: one after another {:?} ({:?} per write, {} restarts); at once {:?} ({:?} per write, {} commits, {} restarts)",
        sequential.wall,
        sequential.wall / BURST as u32,
        sequential.restarts,
        concurrent.wall,
        concurrent.wall / BURST as u32,
        concurrent.write_leases,
        concurrent.restarts,
    );
    drop(handle);
    site.shutdown().await;
}

/// Grant, revoke, and grant again N times over: the certificates the hive stores and what the
/// verdict (the effective power) costs to read after each round.
#[tokio::test]
async fn census_a_re_grant_after_n_revocations() {
    use future_form::Sendable;
    use keyline::contract::Keyline;

    let site = Site::open(&[1, 2]).await;
    let doc = site.create(0).await;
    let keyline = keyline_sqlite::SqliteKeyline::<(), sqlite_rs::Database>::new(site.db());
    let certificates = async || {
        let db = site.db();
        let x = db.begin_read().await.unwrap();
        let count = crate::sqlite::queries::keyline_certificate_count(&x)
            .await
            .unwrap();
        <sqlite_rs::Database as sqlite_rs::SqliteDb>::end_read(x)
            .await
            .unwrap();
        count
    };
    let (subject, audience) = (doc.into(), site.id(1));
    // the second individual needs the first's card to be granted anything
    let card = site.hive.local_keyhive_contact_card(site.who[1]).await;
    site.hive
        .receive_keyhive_contact_card(site.who[0], &card)
        .await
        .expect("takes the card");
    COUNTING.store(true, Relaxed);
    let mut done = 0;
    for revocations in sizes("BIG_HIVE_COSTS_REVOCATIONS", &[1, 10]) {
        while done < revocations {
            site.grant(0, doc, audience, Power::Read).await;
            site.hive
                .revoke_doc_access(site.who[0], doc, audience)
                .await
                .expect("revokes");
            done += 1;
        }
        let before = certificates().await;
        let probe = Probe::start();
        site.grant(0, doc, audience, Power::Read).await;
        let regrant = probe.stop();
        let after = certificates().await;
        regrant.instr(
            &format!("re-grant after {revocations} revocations"),
            revocations,
        );
        let probe = Probe::start();
        let power = Keyline::<Sendable>::effective_power(&keyline, subject, audience)
            .await
            .unwrap();
        let verdict = probe.stop();
        verdict.instr(
            &format!("verdict after {revocations} revocations"),
            revocations,
        );
        assert_eq!(power.value, Some(Power::Read), "the re-grant stands");
        eprintln!(
            "COST re-grant after {revocations} revocations: {:?}, {} certificates issued by it, {after} stored; verdict {:?}",
            regrant.wall,
            after - before,
            verdict.wall,
        );
        // the grant just made is revoked again so the next size starts from a revoked audience
        site.hive
            .revoke_doc_access(site.who[0], doc, audience)
            .await
            .expect("revokes");
        done += 1;
    }
    COUNTING.store(false, Relaxed);
    site.shutdown().await;
}

/// Time until `reads` holds for each of `docs`, polled every millisecond, as the p50 and the
/// last.
async fn arrivals(site: &Site, docs: &[DocumentId], key: &'static str) -> (Duration, Duration) {
    let start = Instant::now();
    let mut waiting: Vec<DocumentId> = docs.to_vec();
    let mut at = BTreeMap::new();
    let deadline = start + Duration::from_secs(600);
    while !waiting.is_empty() {
        let mut still = Vec::new();
        for doc in waiting {
            if site.reads(doc, key).await {
                at.insert(doc, start.elapsed());
            } else {
                still.push(doc);
            }
        }
        waiting = still;
        assert!(
            Instant::now() < deadline,
            "{} documents never arrived",
            waiting.len()
        );
        tokio::time::sleep(Duration::from_millis(
            sizes("BIG_HIVE_COSTS_POLL_MS", &[1])[0] as u64,
        ))
        .await; // INSTR
    }
    let mut times: Vec<Duration> = at.into_values().collect();
    times.sort();
    (times[times.len() / 2], *times.last().unwrap())
}

/// Two hives, each scenario on a pair of its own so that one does not load the other: one document
/// of many changes, and many documents under one group, from the link (which declares the parts
/// both ways) to readable on the other hive.
#[tokio::test]
async fn census_time_to_ready_between_two_hives() {
    tracing_if_asked();
    COUNTING.store(true, Relaxed);

    // one document of N changes, granted to b directly
    let changes = sizes("BIG_HIVE_COSTS_CHANGES", &[100])[0];
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    let big = a
        .hive
        .create_doc(
            a.who[0],
            NewDoc {
                content: Some(history(changes)),
                ..NewDoc::default()
            },
        )
        .await
        .expect("founds");
    // the last change's key is the one that says every change arrived
    let last: &'static str = Box::leak(format!("k{}", changes - 1).into_boxed_str());
    link(&a, 0, &b, 0).await;
    let probe = Probe::start();
    a.grant(0, big, b.id(0), Power::Read).await;
    let (_, arrived) = arrivals(&b, &[big], last).await;
    let one = probe.stop();
    one.instr(
        &format!("grant and sync one document of {changes} changes"),
        changes,
    );
    eprintln!("COST time to ready, one document of {changes} changes: {arrived:?}");
    a.shutdown().await;
    b.shutdown().await;

    // many documents under one group, which b is then made a member of: one grant reaches them all
    let docs = sizes("BIG_HIVE_COSTS_PART_DOCS", &[20])[0];
    let (a, b) = (Site::open(&[1]).await, Site::open(&[2]).await);
    let group = a
        .hive
        .create_group_with_parents(a.who[0], Vec::new())
        .await
        .expect("founds a group");
    let probe = Probe::start();
    let mut members = Vec::new();
    for _ in 0..docs {
        members.push(
            a.hive
                .create_doc(
                    a.who[0],
                    NewDoc {
                        parents: vec![group.into()],
                        content: Some(history(1)),
                        ..NewDoc::default()
                    },
                )
                .await
                .expect("founds"),
        );
    }
    let founded = probe.stop();
    founded.instr(&format!("found {docs} documents under a group"), docs);
    link(&a, 0, &b, 0).await;
    callers_reset();
    tracing::info!("INSTR part sync begin"); // INSTR
    let probe = Probe::start();
    a.hive
        .add_member_to_group(a.who[0], b.id(0), group, Power::Read)
        .await
        .expect("adds b");
    tracing::info!("INSTR part sync member added"); // INSTR
    let (half, all) = arrivals(&b, &members, "k0").await;
    tracing::info!("INSTR part sync arrived"); // INSTR
    let many = probe.stop();
    many.instr(
        &format!("add a member and sync {docs} documents of a part"),
        docs,
    );
    callers_dump("a part sync");
    eprintln!("COST time to ready, {docs} documents of a part: half {half:?}, all {all:?}");
    COUNTING.store(false, Relaxed);
    a.shutdown().await;
    b.shutdown().await;
}

/// Where the heap of a served individual lives: allocations made while adding
/// `BIG_HIVE_COSTS_HEAP_ADDED` (10) individuals to a hive that already serves one, and still live
/// afterwards, grouped by the first and the outermost frame of ours (this repo, keyhive,
/// subduction, tokio...) on the allocating stack. Prints `HEAP` lines per individual and writes
/// the largest full stacks to `BIG_HIVE_COSTS_HEAP_STACKS` if set.
#[tokio::test]
async fn census_heap_of_an_individual_by_owner() {
    let added: usize = std::env::var("BIG_HIVE_COSTS_HEAP_ADDED")
        .map_or(10, |value| value.parse().expect("a count"));
    // the first database work of a process pays one-time initialisation: a warm-up that writes
    // does it here, where it is not an individual's
    let warm = Site::open(&[1]).await;
    warm.create(0).await;
    warm.shutdown().await;
    let mut site = Site::open(&[1]).await;
    COUNTING.store(true, Relaxed);
    let before = live();
    profile::start();
    for seed in 2..=(added as u8 + 1) {
        site.add_individual(seed).await;
    }
    for individual in site.who.clone() {
        site.hive.local_keyhive_contact_card(individual).await;
    }
    // each node's loop has applied what `serve` and the cards queued for it, so the startup of
    // the nodes is not measured half done (it was about 1% of the total)
    site.settled().await;
    // read before `stop`, whose symbolisation allocates a few MB of its own
    let total = live() - before;
    let stacks = profile::stop();
    COUNTING.store(false, Relaxed);

    let per = |bytes: usize| bytes / added;
    let profiled: usize = stacks.iter().map(|(bytes, ..)| bytes).sum();
    eprintln!(
        "HEAP counted {} KB, profiled live {} KB, per individual {} KB (of {added} added)",
        total / 1024,
        profiled / 1024,
        per(profiled) / 1024
    );
    const OWNERS: &[&str] = &[
        "big_hive::",
        "keyhive_core::",
        "keyhive_crypto::",
        "keyhive_sqlite::",
        "keyline_sqlite::",
        "keyline::",
        "beekem::",
        "keyhive_content::",
        "subduction_",
        "sedimentree_core::",
        "big_automata",
        "sqlite_rs::",
        "tokio::",
        "async_channel::",
        "irpc::",
        "automerge::",
        "n0_future::",
    ];
    // the frame's owner, or None for std/alloc/hashbrown and the like
    let owner = |frame: &str| -> Option<&'static str> {
        let trimmed = frame.trim_start_matches('<');
        OWNERS
            .iter()
            .find(|prefix| trimmed.starts_with(**prefix))
            .copied()
    };
    let short = |name: &str| -> String {
        let name = name.rsplit_once("::h").map_or(name, |(head, _)| head);
        name.chars().take(600).collect()
    };
    for (label, from_outer) in [("allocating-crate", false), ("outermost-crate", true)] {
        let mut by_owner: BTreeMap<&str, usize> = BTreeMap::new();
        for (bytes, _blocks, frames) in &stacks {
            let found = if from_outer {
                frames.iter().rev().find_map(|frame| owner(frame))
            } else {
                frames.iter().find_map(|frame| owner(frame))
            };
            *by_owner.entry(found.unwrap_or("(none)")).or_default() += bytes;
        }
        let mut rows: Vec<_> = by_owner.into_iter().collect();
        rows.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
        for (name, bytes) in rows {
            eprintln!("HEAP {label} {name}: {} B per individual", per(bytes));
        }
    }
    let mut by_site: BTreeMap<String, usize> = BTreeMap::new();
    for (bytes, _blocks, frames) in &stacks {
        let site = frames
            .iter()
            .find(|frame| owner(frame).is_some())
            .map_or_else(|| "(none)".to_owned(), |frame| short(frame));
        *by_site.entry(site).or_default() += bytes;
    }
    let mut rows: Vec<_> = by_site.into_iter().collect();
    rows.sort_by_key(|(_, bytes)| std::cmp::Reverse(*bytes));
    for (name, bytes) in rows.iter().take(40) {
        eprintln!("HEAP site {name}: {} B per individual", per(*bytes));
    }
    if let Some(path) = std::env::var_os("BIG_HIVE_COSTS_HEAP_STACKS") {
        use std::fmt::Write as _;
        let mut dump = String::new();
        for (bytes, blocks, frames) in stacks.iter().take(150) {
            writeln!(dump, "{} B/individual in {blocks} blocks", per(*bytes)).unwrap();
            for frame in frames.iter().take(30) {
                writeln!(dump, "    {}", short(frame)).unwrap();
            }
        }
        std::fs::write(path, dump).unwrap();
    }
    site.shutdown().await;
    // the queues were 96% of 2.2 MB; a ring sized for a lone node would put it back. Asserted
    // after the tables above, so a failure carries what allocated.
    const LIMIT: usize = 512 * 1024;
    assert!(
        per(profiled) < LIMIT,
        "a served individual holds {} KB, the limit is {} KB (counted {} KB in all, profiled live {} KB, {added} added); the HEAP lines above name what allocated",
        per(profiled) / 1024,
        LIMIT / 1024,
        total / 1024,
        profiled / 1024
    );
}

// ---------------------------------------------------------------------------------------------
// An individual's lifecycle: what booting, using after idleness and stopping its parts cost, which
// sets how long they may stay open. (a) the keyhive instance, opened cold and closed idle, by the
// documents in its closure; (b) the serving node, booted and stopped; (c) the first request to an
// idle individual. Each row is one operation: wall, process CPU, allocations, SQLite leases and
// statements (the worker's jobs), and the heap it left live. Take the wall and CPU numbers in
// release; the counts do not depend on the build.
//
//   BIG_HIVE_COSTS_CLOSURE=0,10,100,1000   documents in the individual's closure (a)
//   BIG_HIVE_COSTS_NODE_CLOSURE=0,100      (b)
//   BIG_HIVE_COSTS_FIRST_CLOSURE=10,100    (c)
// ---------------------------------------------------------------------------------------------

/// How long an instance stays open in these tests, in place of the five minutes of the default.
const LIFECYCLE_IDLE: Duration = Duration::from_millis(300);

/// One operation of the lifecycle census: its cost, and the heap it left live (negative if it
/// released more than it took). Counting must be on.
async fn lifecycle<T>(
    label: &str,
    ordinal: usize,
    work: impl Future<Output = T>,
) -> (T, Cost, i64) {
    let heap = live();
    let threads_before = threads();
    let probe = Probe::start();
    let out = Box::pin(work).await;
    let cost = probe.stop();
    let left = live() - heap;
    cost.instr(label, ordinal);
    eprintln!(
        "COST {label} ({ordinal}): wall {:.1?} cpu {} ms; allocations {}; sqlite leases {} write + {} read, statements {}; heap left {} KB; threads {:+}",
        cost.wall,
        cost.cpu_ms,
        cost.allocations,
        cost.write_leases,
        cost.read_leases,
        cost.worker_jobs,
        left / 1024,
        threads() as i64 - threads_before as i64,
    );
    (out, cost, left)
}

/// A hive on a fresh database whose one individual (seed 1) is the founder of `documents`
/// documents, each written once, then shut down: the database holds the closure and no instance
/// is open. Answers the embedder, the individual, the first document and the config the hive is
/// reopened with (its instances close after [`LIFECYCLE_IDLE`]).
async fn individual_with_closure(
    documents: usize,
) -> (
    Arc<TestEmbedder>,
    IndividualId,
    Option<DocumentId>,
    crate::Config,
) {
    let embedder = TestEmbedder::new().await;
    let me = embedder.individual(1);
    let mut config = Node::config();
    config.keyhive.idle = LIFECYCLE_IDLE;
    let hive = BigHive::open(Arc::clone(&embedder), config.clone()).await;
    hive.register_individual(me)
        .await
        .expect("the embedder holds the seed");
    let mut first = None;
    for ordinal in 0..documents {
        let doc = hive
            .create_doc(me, NewDoc::default())
            .await
            .expect("founds a document");
        if ordinal == 0 {
            let handle = hive
                .get_doc(&doc, crate::OpenOptions::default())
                .await
                .unwrap();
            handle
                .edit(me, crate::DocEdit::plain(|tx| tx.put(ROOT, "k", "v")))
                .await
                .expect("writes");
            first = Some(doc);
        }
    }
    hive.shutdown().await;
    (embedder, me, first, config)
}

/// Wait until one more instance has closed than `closed` counted.
async fn until_closed(closed: u64) {
    while INSTANCES_CLOSED.load(Relaxed) == closed {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// (a) The keyhive instance of an individual, opened cold (after a restart, none open) and closed
/// by idleness, by the documents in the individual's closure. The open reads the individual's
/// rows; the close drops what the instance held, and costs the wait for the idle only.
#[tokio::test]
async fn census_a_keyhive_instance_open_and_close_by_documents_in_its_closure() {
    // the first open of a process pays one-time initialisation, which is not what is measured
    individual_with_closure(0).await;
    for documents in sizes("BIG_HIVE_COSTS_CLOSURE", &[0, 10, 100, 1000]) {
        let (embedder, me, _, config) = individual_with_closure(documents).await;
        let hive = BigHive::open(embedder, config).await;
        COUNTING.store(true, Relaxed);
        let (opened, closed) = (
            INSTANCES_OPENED.load(Relaxed),
            INSTANCES_CLOSED.load(Relaxed),
        );
        let (_, _, held) = lifecycle(
            "keyhive instance open, cold",
            documents,
            hive.local_keyhive_contact_card(me),
        )
        .await;
        assert_eq!(
            INSTANCES_OPENED.load(Relaxed) - opened,
            1,
            "one instance opened"
        );
        let (_, close, freed) = lifecycle(
            "keyhive instance close, idle",
            documents,
            until_closed(closed),
        )
        .await;
        COUNTING.store(false, Relaxed);
        eprintln!(
            "COST keyhive instance, {documents} documents: holds {} KB open; close frees {} KB; the close itself is {:.1?} of which {:.1?} is the idle",
            held / 1024,
            -freed / 1024,
            close.wall,
            LIFECYCLE_IDLE,
        );
        hive.shutdown().await;
    }
}

/// (b) The serving node of an individual, booted and stopped: the subduction node, its signer and
/// the pump, with the individual's keyhive instance already open (the node's own share) and cold
/// (a boot that opens it), by the documents in the closure.
#[tokio::test]
async fn census_a_serving_node_boot_and_stop() {
    individual_with_closure(0).await;
    for documents in sizes("BIG_HIVE_COSTS_NODE_CLOSURE", &[0, 100]) {
        for warm in [true, false] {
            let (embedder, me, _, mut config) = individual_with_closure(documents).await;
            // the instance must not close under the measurement
            config.keyhive.idle = Duration::from_secs(300);
            let hive = BigHive::open(embedder, config).await;
            COUNTING.store(true, Relaxed);
            if warm {
                hive.local_keyhive_contact_card(me).await;
            }
            let state = if warm {
                "instance open"
            } else {
                "instance cold"
            };
            let (node, ..) = lifecycle(&format!("serving node boot, {state}"), documents, async {
                hive.serve(me).await.expect("the individual serves")
            })
            .await;
            lifecycle(
                &format!("serving node stop, {state}"),
                documents,
                node.shutdown(),
            )
            .await;
            COUNTING.store(false, Relaxed);
            hive.shutdown().await;
        }
    }
}

/// (c) The first request to an idle individual: its instance idle-closed, a write is the first
/// answer (reopen, encrypt, commit) against the same write with the instance open; and after a
/// restart, the first read of a document (reopen, hydrate, decrypt).
#[tokio::test]
async fn census_the_first_request_to_an_idle_individual_pays_the_reopen() {
    individual_with_closure(0).await;
    for documents in sizes("BIG_HIVE_COSTS_FIRST_CLOSURE", &[10, 100]) {
        let (embedder, me, first, config) = individual_with_closure(documents).await;
        let doc = first.expect("a document");
        let hive = BigHive::open(Arc::clone(&embedder), config.clone()).await;
        let handle = hive
            .get_doc(&doc, crate::OpenOptions::default())
            .await
            .unwrap();
        COUNTING.store(true, Relaxed);
        // the opens of the setup close, and the individual is idle
        let closed = INSTANCES_CLOSED.load(Relaxed);
        handle
            .edit(me, crate::DocEdit::plain(|tx| tx.put(ROOT, "warmup", "v")))
            .await
            .expect("writes");
        until_closed(closed).await;
        let write = |key: &'static str| {
            handle.edit(me, crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "v")))
        };
        let opened = INSTANCES_OPENED.load(Relaxed);
        let (first, ..) =
            lifecycle("first write after idle (reopen)", documents, write("first")).await;
        first.expect("the first write commits");
        assert_eq!(
            INSTANCES_OPENED.load(Relaxed) - opened,
            1,
            "the write reopened it"
        );
        let (second, ..) = lifecycle("second write (open)", documents, write("second")).await;
        second.expect("the second write commits");
        COUNTING.store(false, Relaxed);
        drop(handle);
        hive.shutdown().await;

        // a restart: nothing is open, the document is not hydrated
        let hive = BigHive::open(embedder, config).await;
        COUNTING.store(true, Relaxed);
        lifecycle(
            "first read after restart (reopen, hydrate)",
            documents,
            async {
                let handle = hive
                    .get_doc(&doc, crate::OpenOptions::default())
                    .await
                    .unwrap();
                let seen = handle
                    .read(|doc| {
                        use automerge::ReadDoc as _;
                        doc.get(ROOT, "k").unwrap().is_some()
                    })
                    .await
                    .expect("reads");
                drop(handle);
                seen
            },
        )
        .await;
        COUNTING.store(false, Relaxed);
        hive.shutdown().await;
    }
}
