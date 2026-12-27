//! The whole-machine simulation of [`Document`]: a few documents, each with a machine, a driver
//! that answers every command from the oracle [`World`](oracle::World), a Hub that starts and
//! stops machines, and a Write coordinator, in one deterministic test. The laws are in the
//! [parent module](super); the law tests in `tests/` drive this same rig by hand.
//!
//! # What is modelled
//!
//! - **The driver.** Every command with a call becomes a call in flight. An op completes any
//!   call in flight, in any order, or fails it. A hydration or decryption answers from the
//!   world as it is when the call completes; a commit lands in the world when it completes
//!   (and may fail, in which case nothing landed); an encryption answers with the change.
//!   A call the machine cancelled answers `Cancelled` or, as a real driver may, its result.
//! - **The world.** Local changes land at revisions of one sequence. Other nodes commit changes
//!   too, with their keys arriving later or never, and a document can become unreadable and
//!   readable again.
//! - **The Hub.** Feed rows (`tree_changed`) and epoch moves are mail that ops deliver in any
//!   order, and duplicate. It starts a machine for a document whose frontier is stale and which
//!   is readable and not parked, and stops a machine when it reports itself evictable.
//! - **The Write coordinator.** Plans over one or two documents: prepared on each, committed
//!   together or aborted, in any order the ops pick.
//! - **Handles.** Opening and dropping handles, interest, writes (which succeed, change
//!   nothing, fail in their closure, or use a handle of a machine that is gone) and reads.
//! - **Crashes** drop every machine, every call in flight and all mail, and keep the world. A
//!   commit in flight at the crash either landed or did not, as the op says. Every machine is
//!   then rebuilt from the world, as the Hub would.
//! - **Time** is a virtual clock; backoffs and idle deadlines run on it.
//!
//! # What is not modelled
//!
//! Real encryption, SQL, the keyhive instance, author filtering, and a machine that
//! disagrees with its driver about the protocol (the driver is correct by construction).
//!
//! # Checks
//!
//! After every step ([`checks`]): the machine's own invariants (asserted at the end of every
//! flush in test builds); the live document holds only committed changes (law 1); per-document
//! landing order is submission order and each change is built on the previous one (law 2); a
//! reply's write is applied and committed (law 3) and a read sees every write acknowledged before
//! it was asked and nothing uncommitted (laws 1 and 3); a document prepared for a plan starts
//! nothing else (law 4); a published frontier holds the heads of the tree at its revision and
//! is never ahead of the tree or the machine (law 5); a parked document has a reason (law 6); an
//! evictable machine has nothing left (law 7); no command reads an unreadable document (law 8).
//!
//! After a quiet drain (reliable calls, all mail delivered, plans finished): no machine has
//! anything in flight, every live readable document holds exactly what a reader may see, and
//! every readable document whose content is all keyed has its frontier at the tree. Every case
//! then crashes, restarts and drains again.
//!
//! `SIM_TRACE=1` prints each op and the commands it caused.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transactable;

use super::tests::oracle::World;
use super::tests::writer;
use super::*;

/// The writers of the simulated documents: every machine serves all of them, each under an actor
/// of its own.
const WRITERS: u8 = 2;

/// The writer of the request numbered `n`: the writers take turns, without drawing from the seed,
/// so the cases the seeds make are the ones they made with one writer, and a writer's undecided
/// commit is followed by the other's request before its own next one.
fn turn(n: u64, writers: u8) -> IndividualId {
    writer((n % u64::from(writers)) as u8)
}

/// Which writer `by` is, as the actors of the simulation name it.
fn writer_index(by: IndividualId) -> u8 {
    (0..WRITERS)
        .find(|n| writer(*n) == by)
        .expect("the simulation's writers are the only ones that write")
}

mod checks;

mod ops;
pub(super) use ops::Op;

mod script;

mod cases;

type Out = Vec<String>;

/// What a call the driver refused answers: the cancel it was asked to honour, or a failure.
fn refusal<T>(cancelled: bool) -> Outcome<T> {
    if cancelled {
        Outcome::Cancelled
    } else {
        Outcome::Failed
    }
}

/// How many documents the world has.
pub(super) const DOCS: usize = 2;

struct Machine {
    doc: Document<Out>,
    handles: Vec<Handle>,
    interest: u32,
    /// The readability the machine was last told, which law 8 is checked against.
    told_readable: bool,
    /// The heads of the last notification, or, if a handle opened on a live document later,
    /// the heads that handle read then: what the holders of handles know (law 9).
    told_heads: Vec<ChangeHash>,
    /// How many notifications the machine has sent.
    notices: usize,
    /// The preparations it accepted and has not settled: a batch is prepared only after the one
    /// before it has been settled, which is what has its keys applied (see the module docs of the
    /// machine on batches).
    unsettled: BTreeSet<u64>,
    /// The tree revisions a checkpoint was asked at since the last epoch move: one is asked once
    /// per applied revision and per epoch move (law 15).
    covers_asked: BTreeSet<Rev>,
}

/// One document's part of a commit in the simulated world: its changes, each with whether it
/// landed with its fragment, and the frontier row.
type Landing = (usize, Vec<(Change, bool)>, Option<FrontierRow>);

/// The changes of a batch's ciphertexts (the simulation's cipher leaves them as they are), each
/// with whether it landed with its fragment, in order.
pub(super) fn parsed(
    bytes: &[Vec<u8>],
    fragments: impl IntoIterator<Item = bool>,
) -> Vec<(Change, bool)> {
    bytes
        .iter()
        .zip(fragments)
        .map(|(bytes, fragment)| {
            (
                Change::from_bytes(bytes.clone()).expect("a change"),
                fragment,
            )
        })
        .collect()
}

/// What a call in flight asks of the driver.
#[derive(Debug, Clone)]
enum Ask {
    Hydrate,
    Decrypt,
    /// The changes of one batch, in order, each with the bundle of the fragment it heads.
    Encrypt(Vec<Draft>),
    Commit(Plan),
    Publish {
        heads: Vec<ChangeHash>,
        rev: Rev,
        epoch: u64,
    },
    /// A fresh actor for this writer.
    Actor(IndividualId),
    /// The checkpoint question: the simulated world has no keyhive, so no checkpoint is ever
    /// due, and the answer is only that the question ended.
    Cover,
    /// The audit question: the simulated world has no keyline, so a failure the script draws
    /// stands for "a revocation ruled a change out" and answers `true` (the machine rebuilds),
    /// and a success answers `false`.
    Audit,
}

struct Flight {
    doc: usize,
    call: CallId,
    ask: Ask,
    cancelled: bool,
    /// A read (hydrate or decrypt) answers under the keys it began with, not the ones at the
    /// end: the changes that had no key when it began, which it must report as blocked even
    /// if their keys have arrived since.
    withheld: BTreeSet<ChangeHash>,
}

#[derive(Debug, Clone)]
enum Mail {
    Tree(usize, Rev),
    /// The document's key epoch moved to the last field, and its readability is the middle one.
    Epoch(usize, bool, u64),
}

impl Mail {
    fn doc(&self) -> usize {
        match self {
            Mail::Tree(doc, _) | Mail::Epoch(doc, ..) => *doc,
        }
    }
}

struct PlanState {
    docs: Vec<usize>,
    prepared: BTreeMap<usize, PlanPrepared<Out>>,
    failed: bool,
}

pub(super) enum WriteKind {
    Normal,
    /// The closure changes nothing.
    Noop,
    /// The closure fails.
    Bad,
    /// The handle belongs to a machine that is gone.
    Stale,
    /// Built on the empty history, a branch off the start that every change of the document is
    /// concurrent with (law 10).
    AtOrigin,
    /// Built at heads that no document holds (law 10).
    AtUnheldHeads,
    /// The closure changes the document and then fails with a failure of its own, which the
    /// caller must get back intact, the change rolled back (laws 1 and 12).
    Typed,
}

/// A request waiting for its reply, with what the reply is checked against.
enum Waiting {
    Write {
        doc: usize,
        tag: Option<u64>,
        /// The write names heads the document does not hold: it must be refused.
        unheld: bool,
        /// The closure fails with a typed failure: it must come back as it was.
        typed: bool,
    },
    /// An external author's changes (none, one or a burst), adding `keys`.
    Ingest { doc: usize, keys: Vec<String> },
    Read {
        doc: usize,
        must_see: BTreeSet<String>,
    },
}

pub(super) struct Sim {
    pub world: World,
    machines: Vec<Option<Machine>>,
    flights: Vec<Flight>,
    mail: Vec<Mail>,
    plans: BTreeMap<PlanId, PlanState>,
    next_plan: PlanId,
    /// The plan that holds each document, from its `Prepared` to its `apply` or `abort`.
    held: BTreeMap<usize, PlanId>,
    /// Documents the Hub gave up starting until their keys arrive.
    parked: BTreeSet<usize>,
    waiting: BTreeMap<Ticket, Waiting>,
    next_ticket: Ticket,
    next_tag: Vec<u64>,
    /// The tag of the write that landed last through the machine, for each document.
    last_landed: Vec<Option<u64>>,
    /// The local writes that have landed through the machines, for each document.
    landed_local: Vec<BTreeSet<ChangeHash>>,
    /// For each change a machine has made: the local writes that had landed when it was made,
    /// which it must be built on (law 2).
    built_after: BTreeMap<ChangeHash, BTreeSet<ChangeHash>>,
    acked: Vec<BTreeSet<String>>,
    stale_handles: Vec<(usize, Handle)>,
    /// The last change an external author sent for each document, and the key it adds.
    last_ingest: Vec<Option<(Vec<Change>, Vec<String>)>>,
    next_author: Vec<u64>,
    /// Documents whose last commit was left undecided and landed: the machine's frontier may be
    /// behind the store's until it hydrates.
    undecided: BTreeMap<usize, Rev>,
    /// Commits reported failed whose transactions have not run yet.
    /// Each change a commit lost the answer of (`zombies`), with whether it landed with a fragment.
    zombies: Vec<(usize, Vec<(Change, bool)>)>,
    /// The machines' configuration: a depth metric that makes boundaries common, so the
    /// simulation reaches them (the real metric makes one change in 256 a boundary).
    config: Config,
    /// Every burst an external author sent, whole: a burst is all or nothing in the world
    /// (law 14).
    bursts: Vec<(usize, Vec<ChangeHash>)>,
    settled: BTreeSet<u64>,
    next_token: u64,
    next_actor: u64,
    generation: u64,
    now: Instant,
    start: Instant,
    rng: u64,
    /// Whether a read answers under the keys it began with (`Some(true)`) or the ones present
    /// when it ends (`Some(false)`); `None` leaves it to the seed.
    pub keys_read_at_start: Option<bool>,
    plant: Option<Plant>,
    trace: bool,
    /// How many of the simulation's writers take turns at the requests (one, or [`WRITERS`]).
    pub writers: u8,
    /// Every change a machine made and sent for encryption: its document, its writer's index and
    /// the first byte of the actor it was made under (`0xa0` a writer's base, `0xa1` an actor the
    /// Hub gave it after an undecided commit; anything else is a write at heads, under an actor
    /// automerge derives).
    pub made_under: Vec<(usize, u8, u8)>,
}

impl Ask {
    fn writes_storage(&self) -> bool {
        matches!(self, Ask::Commit(_) | Ask::Publish { .. })
    }

    fn kind(&self) -> &'static str {
        match self {
            Ask::Hydrate => "hydrate",
            Ask::Decrypt => "decrypt",
            Ask::Encrypt(_) => "encrypt",
            Ask::Commit(_) => "commit",
            Ask::Publish { .. } => "publish",
            Ask::Actor(_) => "actor",
            Ask::Cover => "cover",
            Ask::Audit => "audit",
        }
    }
}

impl Sim {
    pub fn new(seed: u64, plant: Option<Plant>) -> Self {
        let now = Instant::now();
        Self {
            world: World::new(DOCS),
            machines: (0..DOCS).map(|_| None).collect(),
            flights: vec![],
            mail: vec![],
            plans: BTreeMap::new(),
            next_plan: 0,
            held: BTreeMap::new(),
            parked: BTreeSet::new(),
            waiting: BTreeMap::new(),
            next_ticket: 0,
            next_tag: vec![0; DOCS],
            last_landed: vec![None; DOCS],
            landed_local: vec![BTreeSet::new(); DOCS],
            built_after: BTreeMap::new(),
            acked: vec![BTreeSet::new(); DOCS],
            stale_handles: vec![],
            last_ingest: vec![None; DOCS],
            next_author: vec![0; DOCS],
            undecided: BTreeMap::new(),
            zombies: vec![],
            config: Config {
                depth: |id| Depth(u32::from(id.as_bytes()[0] < 32)),
                ..Config::default()
            },
            bursts: vec![],
            settled: BTreeSet::new(),
            next_token: 0,
            next_actor: 0,
            generation: 0,
            now,
            start: now,
            rng: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
            keys_read_at_start: None,
            plant,
            trace: std::env::var_os("SIM_TRACE").is_some(),
            writers: 1,
            made_under: vec![],
        }
    }

    /// The seed's next draw.
    pub fn draw(&mut self, below: usize) -> usize {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        (self.rng >> 11) as usize % below.max(1)
    }

    // ── machines ────────────────────────────────────────────────────────────────────────────

    /// The Hub starts the document's machine from what the world says now.
    pub fn start(&mut self, doc: usize) {
        assert!(self.machines[doc].is_none(), "one machine per document");
        self.generation += 1;
        let model = &self.world.docs[doc];
        let mut machine = Document::new(
            self.config.clone(),
            Start {
                generation: self.generation,
                actors: {
                    // the base of each writer, which no other machine of the document shares
                    let generation = self.generation as u8;
                    ActorOf::new(move |by| {
                        ActorId::from(vec![0xa0, doc as u8, generation, writer_index(by)])
                    })
                },
                readable: model.readable,
                heads: true,
                known_rev: model.tree_rev,
                frontier_rev: self.world.frontier_rev(doc),
                epoch: model.epoch,
                frontier_epoch: self.world.frontier_epoch(doc),
            },
        );
        #[cfg(test)]
        {
            machine.plant = self.plant;
        }
        self.machines[doc] = Some(Machine {
            doc: machine,
            handles: vec![],
            interest: 0,
            told_readable: model.readable,
            told_heads: vec![],
            notices: 0,
            unsettled: BTreeSet::new(),
            covers_asked: BTreeSet::new(),
        });
        self.flush(doc);
    }

    fn machine(&mut self, doc: usize) -> &mut Machine {
        if self.machines[doc].is_none() {
            self.start(doc);
        }
        self.machines[doc].as_mut().expect("just started")
    }

    /// Flush the document's machine and carry out what it asks.
    pub fn flush(&mut self, doc: usize) {
        let Some(machine) = self.machines[doc].as_mut() else {
            return;
        };
        let mut out = vec![];
        machine.doc.flush(self.now, &mut out);
        for command in out {
            if self.trace {
                eprintln!("  doc {doc}: {command:?}");
            }
            self.dispatch(doc, command);
        }
    }

    pub fn flush_all(&mut self) {
        for doc in 0..DOCS {
            self.flush(doc);
        }
    }

    fn dispatch(&mut self, doc: usize, command: Command<Out>) {
        match command {
            Command::Hydrate { call } => {
                self.check_readable(doc);
                self.fly(doc, call, Ask::Hydrate);
            }
            Command::Decrypt { call, heads, .. } => {
                self.check_readable(doc);
                // the heads may name the change of the write in flight
                let known = self.world.committed_hashes(doc);
                let in_flight = self.in_flight_changes(doc);
                assert!(
                    heads
                        .iter()
                        .all(|head| known.contains(head) || in_flight.contains(head)),
                    "heads of the world"
                );
                self.fly(doc, call, Ask::Decrypt);
            }
            Command::PrepareEncrypt { call, by, changes } => {
                self.check_not_held(doc);
                for change in &changes {
                    // a change made under one of the machine's own actors is under its writer's
                    // (a write at heads is made under an actor automerge derives, which has no tag)
                    let actor = Change::from_bytes(change.bytes.clone())
                        .expect("a change")
                        .actor_id()
                        .to_bytes()
                        .to_vec();
                    let of = match actor[0] {
                        0xa0 => Some(actor[3]),
                        0xa1 => Some(actor[2]),
                        _ => None,
                    };
                    assert!(
                        of.is_none_or(|of| of == writer_index(by)),
                        "doc {doc}: a change is made under the actor of its writer (law 12)"
                    );
                    self.made_under.push((doc, writer_index(by), actor[0]));
                }
                assert!(
                    self.machine(doc).unsettled.is_empty(),
                    "doc {doc}: a batch is prepared before the one before it was settled"
                );
                assert!(!changes.is_empty(), "a batch has a change");
                for change in &changes {
                    self.made(doc, change);
                }
                self.fly(doc, call, Ask::Encrypt(changes));
            }
            Command::Commit { call, plan } => {
                self.check_not_held(doc);
                self.fly(doc, call, Ask::Commit(plan));
            }
            Command::SettleEncrypt { token, .. } => {
                assert!(self.settled.insert(token), "a preparation is settled once");
                self.machine(doc).unsettled.remove(&token);
            }
            Command::Prepared { plan, result } => self.prepared(doc, plan, result),
            Command::Reply { ticket, result } => self.replied(ticket, result),
            Command::Wrote { ticket, result } => {
                self.replied(ticket, result.map(|written| written.out))
            }
            Command::Ingested { ticket, result } => self.ingested(ticket, result.map(|_| ())),
            Command::Notify { heads, .. } => {
                let machine = self.machines[doc].as_mut().expect("a machine notifies");
                machine.notices += 1;
                machine.told_heads.clone_from(&heads);
                // listeners are told of committed heads only (law 1)
                let known = self.world.committed_hashes(doc);
                assert!(
                    heads.iter().all(|head| known.contains(head)),
                    "doc {doc}: a notification names an uncommitted change (law 1)"
                );
            }
            Command::PublishFrontier {
                call,
                heads,
                rev,
                epoch,
            } => {
                self.check_publish(doc, rev);
                self.fly(doc, call, Ask::Publish { heads, rev, epoch });
            }
            Command::NewActor { call, by } => self.fly(doc, call, Ask::Actor(by)),
            Command::Cover { call } => {
                self.check_cover(doc);
                self.fly(doc, call, Ask::Cover);
            }
            Command::Audit { call } => self.fly(doc, call, Ask::Audit),
            Command::Cancel { call } => {
                let flight = self
                    .flights
                    .iter_mut()
                    .find(|flight| flight.doc == doc && flight.call == call)
                    .expect("a cancelled call is in flight");
                flight.cancelled = true;
            }
            Command::Evictable => {
                let machine = self.machines[doc].as_ref().expect("a machine reports");
                if machine.doc.evictable() {
                    self.evict(doc);
                }
            }
        }
    }

    fn fly(&mut self, doc: usize, call: CallId, ask: Ask) {
        let withheld = if matches!(ask, Ask::Hydrate | Ask::Decrypt)
            && self.world.docs[doc].readable
            && self.keys_read_at_start.unwrap_or_else(|| self.draw(2) == 0)
        {
            self.world.docs[doc].keyless_hashes()
        } else {
            BTreeSet::new()
        };
        self.flights.push(Flight {
            doc,
            call,
            ask,
            cancelled: false,
            withheld,
        });
    }

    /// The Hub stops the machine. Nothing is lost: it was evictable.
    pub fn evict(&mut self, doc: usize) {
        let machine = self.machines[doc].take().expect("a machine to stop");
        assert!(machine.doc.evictable(), "only an evictable machine stops");
        // The Hub parks the document until its keys arrive. Keys that arrived while the machine
        // was parked (their epoch move still in the mail) leave nothing to wait for.
        if matches!(machine.doc.phase, Phase::Parked { .. })
            && !self.world.docs[doc].keyless().is_empty()
        {
            self.parked.insert(doc);
        }
        self.flights.retain(|flight| flight.doc != doc);
        self.mail.retain(|mail| mail.doc() != doc);
        self.stale_handles
            .extend(machine.handles.iter().map(|handle| (doc, *handle)));
    }

    /// The Hub starts a machine for every readable document whose frontier is stale and that
    /// it has not parked. Answers whether it started any.
    pub fn hub(&mut self) -> bool {
        let mut started = false;
        for doc in 0..DOCS {
            let model = &self.world.docs[doc];
            let stale = self.world.frontier_rev(doc) < model.tree_rev
                || (model.tree_rev > 0 && self.world.frontier_epoch(doc) < model.epoch);
            if self.machines[doc].is_none()
                && model.readable
                && stale
                && !self.parked.contains(&doc)
            {
                self.start(doc);
                started = true;
            }
        }
        started
    }

    // ── handles and requests ────────────────────────────────────────────────────────────────

    pub fn open(&mut self, doc: usize) -> Handle {
        let machine = self.machine(doc);
        let handle = machine.doc.opened();
        machine.handles.push(handle);
        // A handle opened on a live document learns its heads by reading it, which waits for any
        // write in flight: it never learns the uncommitted heads of one.
        if let Phase::Live(live) = &machine.doc.phase
            && matches!(machine.doc.writes, Writes::Idle)
        {
            machine.told_heads = live.doc.get_heads();
        }
        self.flush(doc);
        handle
    }

    pub fn drop_handle(&mut self, doc: usize, pick: usize) {
        let Some(machine) = self.machines[doc].as_mut() else {
            return;
        };
        if machine.handles.is_empty() {
            return;
        }
        let at = pick % machine.handles.len();
        let handle = machine.handles.swap_remove(at);
        machine.doc.handle_dropped(handle);
        self.flush(doc);
    }

    pub fn interest(&mut self, doc: usize, acquire: bool) {
        let machine = self.machine(doc);
        if acquire {
            machine.interest += 1;
            machine.doc.interest_acquired();
        } else if machine.interest > 0 {
            machine.interest -= 1;
            machine.doc.interest_released();
        }
        self.flush(doc);
    }

    fn ticket(&mut self, waiting: Waiting) -> Ticket {
        self.next_ticket += 1;
        self.waiting.insert(self.next_ticket, waiting);
        self.next_ticket
    }

    /// The tag of the next write of `doc`, and the closure that writes it.
    fn write_op(&mut self, doc: usize, kind: &WriteKind) -> (Option<u64>, Edit<Out>) {
        self.next_tag[doc] += 1;
        let tag = self.next_tag[doc];
        let (tagged, edit) = match kind {
            WriteKind::Normal | WriteKind::Stale => (
                Some(tag),
                Edit::new(move |tx| {
                    tx.put(ROOT, format!("l{tag}"), tag as i64)?;
                    Ok(vec![format!("l{tag}")])
                }),
            ),
            WriteKind::AtOrigin => (
                Some(tag),
                Edit::new(move |tx| {
                    tx.put(ROOT, format!("l{tag}"), tag as i64)?;
                    Ok(vec![format!("l{tag}")])
                })
                .at(vec![]),
            ),
            WriteKind::Typed => (
                Some(tag),
                Edit::new(move |tx| {
                    tx.put(ROOT, format!("l{tag}"), tag as i64)?;
                    Err(OpError::Typed(vec![format!("t{tag}")]))
                }),
            ),
            WriteKind::Noop => (None, Edit::new(|_| Ok(vec![]))),
            WriteKind::Bad => (
                None,
                // an insert into a map is the caller's mistake
                Edit::new(|tx| {
                    tx.insert(ROOT, 0, 1_i64)
                        .map(|()| vec![])
                        .map_err(Into::into)
                }),
            ),
            // it would change something, if it were made
            WriteKind::AtUnheldHeads => (
                None,
                Edit::new(move |tx| {
                    tx.put(ROOT, format!("u{tag}"), tag as i64)?;
                    Ok(vec![format!("u{tag}")])
                })
                .at(vec![ChangeHash([0xee; 32])]),
            ),
        };
        // every write carries a message that names it (law 11)
        (
            tagged,
            edit.commit_with(CommitOptions::default().with_message(format!("w{tag}"))),
        )
    }

    pub fn write(&mut self, doc: usize, kind: WriteKind) -> Ticket {
        let handle = match kind {
            WriteKind::Stale => {
                let stale = self.stale_handles.iter().rev().find(|(d, _)| *d == doc);
                match stale.map(|(_, handle)| *handle) {
                    Some(handle) => {
                        self.machine(doc);
                        handle
                    }
                    None => self.open(doc),
                }
            }
            _ => {
                let machine = self.machine(doc);
                match machine.handles.first() {
                    Some(handle) => *handle,
                    None => self.open(doc),
                }
            }
        };
        let (tag, edit) = self.write_op(doc, &kind);
        let by = turn(self.next_ticket + 1, self.writers);
        let unheld = matches!(kind, WriteKind::AtUnheldHeads);
        let typed = matches!(kind, WriteKind::Typed);
        let ticket = self.ticket(Waiting::Write {
            doc,
            tag,
            unheld,
            typed,
        });
        self.machine(doc).doc.write(ticket, handle, by, edit);
        self.flush(doc);
        ticket
    }

    /// An external author sends a burst of `count` changes (possibly none), or sends the last
    /// burst again if `dup`.
    pub fn ingest(&mut self, doc: usize, dup: bool, count: u64) -> Ticket {
        let (changes, keys) = match (dup, self.last_ingest[doc].clone()) {
            (true, Some(sent)) => sent,
            _ => {
                let n = self.next_author[doc] + 1;
                self.next_author[doc] += count;
                let sent = (
                    self.world.author_changes(doc, n, count),
                    (n..n + count).map(|key| format!("e{key}")).collect(),
                );
                self.last_ingest[doc] = Some(sent.clone());
                self.bursts
                    .push((doc, sent.0.iter().map(Change::hash).collect()));
                sent
            }
        };
        let by = turn(self.next_ticket + 1, self.writers);
        let ticket = self.ticket(Waiting::Ingest { doc, keys });
        self.machine(doc).doc.ingest(ticket, by, changes);
        self.flush(doc);
        ticket
    }

    pub fn read(&mut self, doc: usize) -> Ticket {
        let handle = match self.machine(doc).handles.first() {
            Some(handle) => *handle,
            None => self.open(doc),
        };
        let must_see = self.acked[doc].clone();
        let ticket = self.ticket(Waiting::Read { doc, must_see });
        self.machine(doc).doc.read(
            ticket,
            handle,
            Box::new(|doc| doc.keys(ROOT).collect::<Vec<_>>()),
        );
        self.flush(doc);
        ticket
    }

    // ── the world ───────────────────────────────────────────────────────────────────────────

    pub fn remote_write(&mut self, doc: usize, keyed: bool) {
        let rev = self.world.remote_write(doc, keyed);
        self.mail.push(Mail::Tree(doc, rev));
    }

    pub fn grant_keys(&mut self, doc: usize) {
        self.world.grant_keys(doc);
        self.parked.remove(&doc);
        let model = &self.world.docs[doc];
        self.mail
            .push(Mail::Epoch(doc, model.readable, model.epoch));
    }

    pub fn set_readable(&mut self, doc: usize, readable: bool) {
        self.world.docs[doc].readable = readable;
        self.mail
            .push(Mail::Epoch(doc, readable, self.world.docs[doc].epoch));
    }

    // ── mail ────────────────────────────────────────────────────────────────────────────────

    /// Deliver mail to the document of the `pick`th piece, its oldest first: the Hub's mailbox
    /// to a Document is FIFO, and only different documents' mail interleaves freely.
    pub fn deliver(&mut self, pick: usize) {
        if self.mail.is_empty() {
            return;
        }
        let doc = self.mail[pick % self.mail.len()].doc();
        let at = self
            .mail
            .iter()
            .position(|mail| mail.doc() == doc)
            .expect("the picked mail is there");
        match self.mail.remove(at) {
            Mail::Tree(doc, rev) => {
                if let Some(machine) = self.machines[doc].as_mut() {
                    machine.doc.tree_changed(rev);
                    self.flush(doc);
                }
            }
            Mail::Epoch(doc, readable, epoch) => {
                if let Some(machine) = self.machines[doc].as_mut() {
                    machine.told_readable = readable;
                    machine.covers_asked.clear();
                    machine.doc.epoch_moved(readable, epoch);
                    self.flush(doc);
                }
            }
        }
    }

    /// Mail arrives twice, one copy straight after the other.
    pub fn duplicate(&mut self, pick: usize) {
        if !self.mail.is_empty() {
            let at = pick % self.mail.len();
            let mail = self.mail[at].clone();
            self.mail.insert(at + 1, mail);
        }
    }

    // ── calls ───────────────────────────────────────────────────────────────────────────────

    /// The driver finishes the call at `pick` among those in flight, failing it if `fail`.
    pub fn complete(&mut self, pick: usize, fail: bool) {
        self.complete_as(pick, fail, None);
    }

    /// As [`Sim::complete`]; `undecided` makes a commit be reported failed though its
    /// transaction runs: now (`Some(true)`), or only later (`Some(false)`), as a driver that
    /// lost the connection would leave it.
    pub fn complete_as(&mut self, pick: usize, fail: bool, undecided: Option<bool>) {
        if self.flights.is_empty() {
            return;
        }
        let at = pick % self.flights.len();
        let flight = self.flights.remove(at);
        let doc = flight.doc;
        // the commit's transaction checks the epoch the change was encrypted under
        if let Ask::Commit(plan) = &flight.ask
            && plan
                .if_epoch
                .is_some_and(|epoch| epoch != self.world.docs[doc].epoch)
        {
            let machine = self.machines[doc]
                .as_mut()
                .expect("a call's machine is there");
            machine
                .doc
                .committed(flight.call, Outcome::Stale { doc: doc as u64 });
            self.flush(doc);
            return;
        }
        if let (Some(now), Ask::Commit(plan)) = (undecided, &flight.ask) {
            let changes = parsed(
                &plan.batch.ciphertexts,
                plan.batch.fragments.iter().map(Option::is_some),
            );
            if now {
                let before = self.world.frontier_rev(doc);
                self.land(vec![(doc, changes, plan.frontier.clone())]);
                self.undecided.insert(doc, before);
            } else {
                self.zombies.push((doc, changes));
            }
            let machine = self.machines[doc]
                .as_mut()
                .expect("a call's machine is there");
            machine.doc.committed(flight.call, Outcome::Failed);
            self.flush(doc);
            return;
        }
        let cancelled = flight.cancelled && self.draw(2) == 0;
        let readable = self.world.docs[doc].readable;
        let call = flight.call;
        // A cancelled call that raced the cancel reports its real result; otherwise it reports
        // the cancel. The driver also refuses to read what the node may not.
        let refused = fail || cancelled;
        // (an encryption keyhive refuses is a denial as often as it is a failure)
        let denied =
            matches!(flight.ask, Ask::Encrypt(_)) && refused && !cancelled && self.draw(2) == 1;
        let machine = self.machines[doc]
            .as_mut()
            .expect("a call's machine is there");
        match flight.ask {
            Ask::Hydrate if refused || !readable => {
                machine.doc.hydrated(call, refusal(cancelled));
            }
            Ask::Hydrate => {
                let found = self.world.materialize_withholding(doc, &flight.withheld);
                machine.doc.hydrated(call, Outcome::Done(found));
            }
            Ask::Decrypt if refused || !readable => {
                machine.doc.decrypted(call, refusal(cancelled));
            }
            Ask::Decrypt => {
                let found = self.world.materialize_withholding(doc, &flight.withheld);
                machine.doc.decrypted(call, Outcome::Done(found));
            }
            Ask::Encrypt(_) if refused => machine.doc.encrypted(
                call,
                if cancelled {
                    Outcome::Cancelled
                } else if denied {
                    // keyhive refusing the writer
                    Outcome::Denied
                } else {
                    Outcome::Failed
                },
            ),
            Ask::Encrypt(drafts) => {
                self.next_token += 1;
                let token = self.next_token;
                machine.doc.encrypted(
                    call,
                    Outcome::Done(EncryptedBatch {
                        token,
                        ciphertexts: drafts.iter().map(|draft| draft.bytes.clone()).collect(),
                        fragments: drafts
                            .into_iter()
                            .map(|draft| draft.fragment.map(|bundle| bundle.bytes))
                            .collect(),
                        epoch: self.world.docs[doc].epoch,
                    }),
                );
                // (an answer to a call the machine dropped is ignored, and is not a preparation)
                if matches!(machine.doc.writes, Writes::Committing { .. }) {
                    machine.unsettled.insert(token);
                }
            }
            Ask::Commit(_) if refused => machine.doc.committed(
                call,
                if cancelled {
                    Outcome::Cancelled
                } else {
                    Outcome::Failed
                },
            ),
            Ask::Commit(plan) => {
                let landed = self.land(vec![(
                    doc,
                    parsed(
                        &plan.batch.ciphertexts,
                        plan.batch.fragments.iter().map(Option::is_some),
                    ),
                    plan.frontier,
                )]);
                self.machines[doc]
                    .as_mut()
                    .expect("a call's machine is there")
                    .doc
                    .committed(call, Outcome::Done(landed[0]));
            }
            Ask::Publish { .. } if refused => machine.doc.published(call, refusal(cancelled)),
            Ask::Publish { heads, rev, epoch } => {
                self.world.publish(doc, heads, rev, epoch);
                machine.doc.published(call, Outcome::Done(()));
            }
            // (the machine never cancels a checkpoint question)
            Ask::Cover if refused => machine.doc.covered(call, refusal(cancelled)),
            Ask::Cover => machine.doc.covered(call, Outcome::Done(())),
            Ask::Audit if cancelled => machine.doc.audited(call, Outcome::Cancelled),
            Ask::Audit => machine.doc.audited(call, Outcome::Done(fail)),
            Ask::Actor(by) => {
                // a fresh actor, which no earlier machine of the document used for any writer
                self.next_actor += 1;
                let mut actor = vec![0xa1, doc as u8, writer_index(by)];
                actor.extend(self.next_actor.to_be_bytes());
                machine.doc.actor_assigned(call, ActorId::from(actor));
            }
        }
        self.flush(doc);
    }

    /// Commit changes of several documents in one transaction of the world, checking the order
    /// of the writes (law 2) as they land.
    fn land(&mut self, batch: Vec<Landing>) -> Vec<Landed> {
        for (doc, change, fragment) in batch.iter().flat_map(|(doc, changes, _)| {
            changes
                .iter()
                .map(move |(change, fragment)| (doc, change, *fragment))
        }) {
            // law 13: a boundary change lands with its fragment, in the same commit, and no other
            // does (one that lands again, an author's change sent twice, stores the same fragment
            // row again), whichever place in a burst it has
            assert_eq!(
                fragment,
                (self.config.depth)(CommitId::new(change.hash().0)).is_boundary(),
                "doc {doc}: a change landed without exactly the fragment it heads (law 13)"
            );
            // an external author's change is built on nothing of ours, and keeps no order
            let Some(tag) = self.world.new_tag(*doc, change) else {
                continue;
            };
            if let Some(last) = self.last_landed[*doc] {
                assert!(
                    tag > last,
                    "doc {doc}: write {tag} landed after write {last}: submission order broken"
                );
            }
            assert_eq!(
                change.message(),
                Some(format!("w{tag}").as_str()),
                "doc {doc}: write {tag} landed without the message it was given (law 11)"
            );
            // Built on every write that had landed through the machine when it was made. (A commit
            // that was reported failed and runs later is not one of them: nobody could build on
            // it.)
            let must = self.built_after.remove(&change.hash()).unwrap_or_default();
            let missed = self.world.unreached(*doc, change.deps(), &must);
            assert!(
                missed.is_empty(),
                "doc {doc}: write {tag} was not built on {} write(s) that had landed before it \
                 was made",
                missed.len()
            );
            self.last_landed[*doc] = Some(tag);
            self.landed_local[*doc].insert(change.hash());
        }
        let docs: Vec<usize> = batch.iter().map(|(doc, ..)| *doc).collect();
        let landed = self.world.commit(
            batch
                .into_iter()
                .map(|(doc, changes, row)| {
                    (
                        doc,
                        changes.into_iter().map(|(change, _)| change).collect(),
                        row,
                    )
                })
                .collect(),
        );
        for (doc, landed) in docs.into_iter().zip(&landed) {
            self.mail.push(Mail::Tree(doc, landed.rev));
        }
        landed
    }

    /// A commit reported failed earlier now runs. It carries no frontier row (the machine was
    /// told it failed), and keeps no order: it is the anomaly the fresh actor guards against.
    pub fn land_zombie(&mut self, pick: usize) {
        if self.zombies.is_empty() {
            return;
        }
        let (doc, changes) = self.zombies.remove(pick % self.zombies.len());
        for (change, fragment) in &changes {
            assert_eq!(
                *fragment,
                (self.config.depth)(CommitId::new(change.hash().0)).is_boundary(),
                "doc {doc}: a change landed without exactly the fragment it heads (law 13)"
            );
        }
        let landed = self.world.commit(vec![(
            doc,
            changes.into_iter().map(|(change, _)| change).collect(),
            None,
        )]);
        self.mail.push(Mail::Tree(doc, landed[0].rev));
    }

    // ── plans ───────────────────────────────────────────────────────────────────────────────

    pub fn plan_prepare(&mut self, mask: usize) {
        self.plan_prepare_kind(mask, None);
    }

    /// Prepare a plan on the documents of `mask`: each by an ingest or a write as drawn, or all
    /// of one kind if `ingest` says.
    pub fn plan_prepare_kind(&mut self, mask: usize, ingest: Option<bool>) {
        let docs: Vec<usize> = (0..DOCS).filter(|doc| mask >> doc & 1 == 1).collect();
        if docs.is_empty() {
            return;
        }
        self.next_plan += 1;
        let plan = self.next_plan;
        self.plans.insert(
            plan,
            PlanState {
                docs: docs.clone(),
                prepared: BTreeMap::new(),
                failed: false,
            },
        );
        for doc in docs {
            if !self.plans.contains_key(&plan) {
                // a refusal already ended the plan
                break;
            }
            // a plan's entries are by the writers in turn, so one plan holds several
            let by = turn(plan + doc as u64, self.writers);
            if ingest.unwrap_or_else(|| self.draw(3) == 0) {
                // (a plan carries one burst of an author per document, of one change or several)
                let count = 1 + self.draw(3) as u64;
                let n = self.next_author[doc] + 1;
                self.next_author[doc] += count;
                let burst = self.world.author_changes(doc, n, count);
                self.bursts
                    .push((doc, burst.iter().map(Change::hash).collect()));
                self.machine(doc).doc.prepare_ingest(plan, by, burst);
            } else {
                let (_, op) = self.write_op(doc, &WriteKind::Normal);
                self.machine(doc).doc.prepare(plan, by, op);
            }
            self.flush(doc);
        }
    }

    /// A machine made a change: remember which local writes had landed.
    fn made(&mut self, doc: usize, draft: &Draft) {
        let change = Change::from_bytes(draft.bytes.clone()).expect("a change");
        // law 13: the machine hands over the fragment of a boundary change, and of no other
        let boundary = (self.config.depth)(CommitId::new(change.hash().0)).is_boundary();
        assert_eq!(
            draft.fragment.is_some(),
            boundary,
            "doc {doc}: a boundary change is encrypted with its fragment and no other is (law 13)"
        );
        // A change with no dependencies was written on the empty history (`WriteKind::AtOrigin`)
        // and is built on nothing by design (law 10). A write at the current heads of a document
        // that has landed writes always depends on them, so this exempts no ordinary write.
        let must = if change.deps().is_empty() {
            BTreeSet::new()
        } else {
            self.landed_local[doc].clone()
        };
        self.built_after.insert(change.hash(), must);
    }

    fn prepared(
        &mut self,
        doc: usize,
        plan: PlanId,
        result: Result<PlanPrepared<Out>, Rejected<Out>>,
    ) {
        if result.is_ok() {
            // a refusal starts nothing
            self.check_not_held(doc);
        }
        if let Ok(PlanPrepared { changes, .. }) = &result {
            for change in changes {
                self.made(doc, change);
            }
        }
        let state = self
            .plans
            .get_mut(&plan)
            .expect("a plan the coordinator forgot was prepared");
        match result {
            Ok(prepared) => {
                state.prepared.insert(doc, prepared);
                self.held.insert(doc, plan);
            }
            Err(_) => state.failed = true,
        }
        if state.failed {
            self.plan_end(plan, None);
        }
    }

    /// The plans every document of which has been prepared.
    pub fn finishable(&self) -> Vec<PlanId> {
        self.plans
            .iter()
            .filter(|(_, state)| !state.failed && state.prepared.len() == state.docs.len())
            .map(|(plan, _)| *plan)
            .collect()
    }

    pub fn plan_finish(&mut self, pick: usize, commit: bool) {
        let ready = self.finishable();
        if ready.is_empty() {
            return;
        }
        let plan = ready[pick % ready.len()];
        let batch = commit.then(|| {
            let state = &self.plans[&plan];
            state
                .docs
                .iter()
                .map(|doc| {
                    let prepared = &state.prepared[doc];
                    assert!(!prepared.changes.is_empty(), "a plan writes");
                    (
                        *doc,
                        parsed(
                            &prepared
                                .changes
                                .iter()
                                .map(|draft| draft.bytes.clone())
                                .collect::<Vec<_>>(),
                            prepared
                                .changes
                                .iter()
                                .map(|draft| draft.fragment.is_some()),
                        ),
                        prepared.frontier.clone(),
                    )
                })
                .collect()
        });
        let landed = batch.map(|batch| self.land(batch));
        self.plan_end(plan, landed);
    }

    /// The coordinator resolves `plan`: apply to every document it holds if it committed (with
    /// what each commit reported), abort otherwise.
    fn plan_end(&mut self, plan: PlanId, landed: Option<Vec<Landed>>) {
        let state = self.plans.remove(&plan).expect("a plan in flight");
        for (at, doc) in state.docs.iter().copied().enumerate() {
            if self.held.get(&doc) == Some(&plan) {
                self.held.remove(&doc);
            }
            let Some(machine) = self.machines[doc].as_mut() else {
                continue;
            };
            match &landed {
                Some(landed) => machine.doc.apply(plan, landed[at]),
                None => machine.doc.abort(plan),
            }
            self.flush(doc);
        }
    }

    // ── faults and time ─────────────────────────────────────────────────────────────────────

    /// The process dies. Bit `i` of `landed` says whether the `i`th commit in flight had
    /// landed. Every machine is rebuilt from the world, as the Hub would.
    pub fn crash(&mut self, landed: usize) {
        // A document's storage writes ran in order, so those that had landed are a prefix.
        let mut batch = vec![];
        let mut stopped = BTreeSet::new();
        let mut publishes = vec![];
        for (bit, flight) in self
            .flights
            .iter()
            .filter(|flight| flight.ask.writes_storage())
            .enumerate()
        {
            if stopped.contains(&flight.doc) {
                continue;
            }
            if landed >> (bit % 8) & 1 == 0 {
                stopped.insert(flight.doc);
                continue;
            }
            match &flight.ask {
                Ask::Commit(plan) => {
                    // (a commit whose epoch moved was refused)
                    if plan
                        .if_epoch
                        .is_some_and(|e| e != self.world.docs[flight.doc].epoch)
                    {
                        continue;
                    }
                    let mut changes = parsed(
                        &plan.batch.ciphertexts,
                        plan.batch.fragments.iter().map(Option::is_some),
                    );
                    if self.plant == Some(Plant::PartialBurstLanding) {
                        changes.truncate(1);
                    }
                    batch.push((flight.doc, changes, plan.frontier.clone()));
                }
                Ask::Publish { heads, rev, epoch } => {
                    publishes.push((flight.doc, heads.clone(), *rev, *epoch));
                }
                _ => unreachable!("filtered"),
            }
        }
        for (doc, heads, rev, epoch) in publishes {
            self.world.publish(doc, heads, rev, epoch);
        }
        for item in batch {
            self.land(vec![item]);
        }
        for (doc, machine) in self.machines.iter_mut().enumerate() {
            if let Some(machine) = machine.take() {
                self.stale_handles
                    .extend(machine.handles.iter().map(|handle| (doc, *handle)));
            }
        }
        self.flights.clear();
        self.zombies.clear();
        self.mail.clear();
        self.plans.clear();
        self.held.clear();
        self.parked.clear();
        self.waiting.clear();
        self.hub();
    }

    pub fn advance(&mut self, by: Duration) {
        self.now += by;
        self.flush_all();
    }

    /// Time moves to the next deadline of any machine.
    pub fn tick(&mut self) {
        let due = self
            .machines
            .iter()
            .flatten()
            .filter_map(|machine| machine.doc.next_due())
            .min();
        if let Some(due) = due {
            self.now = self.now.max(due);
            self.flush_all();
        }
    }

    /// The next deadline that is a backoff, which a drain must wait out.
    fn next_retry(&self) -> Option<Instant> {
        self.machines
            .iter()
            .flatten()
            .filter_map(|machine| machine.doc.retry.until)
            .min()
    }

    /// Drain: reliable calls, all mail delivered, plans finished, backoffs waited out, until
    /// nothing is left to do; then check the world.
    pub fn quiesce(&mut self) {
        for round in 0..10_000 {
            if self.trace && round > 9_900 {
                eprintln!("drain {round}: {}", self.snapshot());
            }
            if !self.mail.is_empty() {
                self.deliver(0);
            } else if !self.finishable().is_empty() {
                self.plan_finish(0, true);
            } else if !self.zombies.is_empty() {
                self.land_zombie(0);
            } else if !self.flights.is_empty() {
                self.complete(0, false);
            } else if self.hub() {
            } else if let Some(due) = self.next_retry() {
                self.now = self.now.max(due);
                self.flush_all();
            } else {
                self.check_quiet();
                return;
            }
            self.check();
        }
        panic!("the drain does not settle");
    }

    /// What the driver observes of the machines, as text: a trace line for the determinism test.
    pub fn snapshot(&self) -> String {
        let machines: Vec<String> = self
            .machines
            .iter()
            .map(|machine| match machine {
                None => "-".to_string(),
                Some(machine) => machine.doc.describe(),
            })
            .collect();
        format!(
            "machines={machines:?} flights={} mail={} plans={} now={:?} frontiers={:?} trees={:?}",
            self.flights.len(),
            self.mail.len(),
            self.plans.len(),
            self.now - self.start,
            (0..DOCS)
                .map(|doc| self.world.frontier_rev(doc))
                .collect::<Vec<_>>(),
            (0..DOCS)
                .map(|doc| self.world.tree_rev(doc))
                .collect::<Vec<_>>(),
        )
    }
}
