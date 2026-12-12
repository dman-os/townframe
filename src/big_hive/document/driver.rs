//! The Document driver: one loop that owns a [`Document`] machine and runs its commands against
//! the hive's storage ([`Backend`]) and the Keyhive boundary ([`Cipher`]). It is the first real
//! IO under the machine, and it follows the driver laws of [`big_automata::kit::calls`] and the
//! runtime doc's section 3.
//!
//! # The loop
//!
//! [`DocumentHandle::start`] returns the handle and the loop; the embedder spawns the loop
//! (`tokio::spawn` natively, `spawn_local` in the browser) and nothing runs until then. The loop
//! is `Send` exactly when the backend's and the cipher's futures are. Each pass:
//!
//! 1. **Flush.** First record any newly applied remote heads ([`Backend::record_content_heads`])
//!    once the live document is committed. The machine is then flushed. A command that
//!    expects an answer becomes one future in the call [`Pool`]; the rest are inline sends.
//! 2. **Report.** The Hub is told the machine's [`Status`] if it changed.
//! 3. **Wait** for the first of: a call's outcome, an input (a handle, the Hub's notice, the
//!    Write coordinator, a stop request) or the machine's `next_due`. The outcome or input goes
//!    to the machine, and the loop starts again.
//!
//! The machine is never borrowed across an await, and the driver adds no concurrency of its own:
//! everything in flight was issued by the machine, so its bounds are the driver's.
//!
//! # What each command does
//!
//! | Command | Execution |
//! |---|---|
//! | `Hydrate` | read the tree's commits and the frontier's revision ([`Backend::read`]), open them ([`Cipher::decrypt`]), answer the changes and the content that has no key yet |
//! | `Decrypt` | the same, for the commits not yet given to the machine (below) |
//! | `PrepareEncrypt` | each change's hash is its commit id, its dependencies are its parents ([`translate::encrypt`]), then [`Cipher::prepare_encrypt`] once for the whole batch |
//! | `Commit` | translate the plan into the batch's signed commits and the frontier row and run it in one transaction ([`Backend::commit`]) |
//! | `SettleEncrypt` | [`Cipher::settle`] |
//! | `PublishFrontier` | a frontier-only commit, conditional on the tree still being at the revision the heads were read at |
//! | `Cover` | read the tree's heads, ask [`Cipher::checkpoint`] whether one is due and, if so, write it as a commit of its own (`cover`); a checkpoint is no change of the document, so nothing else moves |
//! | `Audit` | [`Backend::retracted`]: whether the Keyline now rules out a change `seen` holds; a `true` answer makes the machine rebuild from storage, the driver keeps no state for it |
//! | `Reply`, `Ingested` | answer the caller's one-shot |
//! | `Notify` | broadcast to subscribers ([`DocumentHandle::subscribe`]) |
//! | `Prepared` | forward to the Write coordinator ([`CoordinatorHandle::prepared`]) |
//! | `NewActor`, `Evictable` | report to the Hub |
//! | `Cancel` | drop the call's future; it still reports `Cancelled` |
//!
//! # Not re-reading history
//!
//! `Decrypt` is asked whenever the tree moves, and the machine cannot say which commits it
//! already has: it names only its heads, and a commit's sedimentree parents are not its
//! automerge dependencies, so ancestry in the tree proves nothing about what the live document
//! holds. The driver instead remembers the ids of the commits it has *given* the machine since
//! the last hydration (`seen`) and reads and opens only the others. A hydration replaces the set
//! (the live document was rebuilt from what it returned); a landed commit of this node adds its
//! own id; an outcome the machine had cancelled changes nothing, because the machine did not
//! take it. A commit that was opened but never applied is the only way this goes wrong, and the
//! machine's own rule (a failed or undecided write hydrates again) is what repairs it.
//!
//! The set holds loose commits and fragments apart (a fragment and the commit at its head may share
//! an id).
//!
//! # Fragments and items that are not what they say
//!
//! A tree from a remote peer holds fragments as well as loose commits. A fragment's plaintext is
//! the automerge bundle of the changes it covers (as `big_repo` stored it), so a read returns the
//! changes of the loose commits and the bundles of the fragments, and the machine applies the
//! bundles first with `load_incremental`. An item that opens but is not what its kind says (a
//! commit that is not a change, a fragment that is not a loadable bundle) is external input from
//! a member with a key. It is skipped, never retried and never crashed on. It is warned about
//! once, and counted once per document however often the tree is read: [`DocumentHandle::skipped_items`]
//! is that count.
//!
//! Content that cannot be applied yet (a bundle or a change whose dependencies have not arrived,
//! given to a document that is still empty) is not lost and not re-read: it enters `seen` because
//! the *machine* now holds it, keeps it pending, and retries it with the content of every later
//! read (see `apply_found` in the Document machine). `seen` therefore means "in the machine's
//! hands", never "dropped".
//!
//! # Encryptions waiting for their commit
//!
//! The machine carries an encryption's ciphertext and epoch; the rest of what the encryption
//! left (the commit id, its parents, the keyhive rows) is [`Extras`], kept here by the
//! preparation's token. A `Commit` takes it, and a `SettleEncrypt` or the loop's end settles and
//! forgets any that remain, so every preparation is settled once.
//!
//! # Laws
//!
//! 1. **Every command executes once and every call's outcome is reported once**, including a
//!    cancelled call, which reports `Cancelled` ([`Aborts::track`]).
//! 2. **Every ticket is answered once**, by the machine's `Reply` or `Ingested`.
//! 3. **Every preparation is settled once**: by the machine's `SettleEncrypt`, or when the loop
//!    ends.
//! 4. **An outcome only the machine's own cancel made stale never moves `seen`.**
//! 5. **Errors.** A refusal by keyhive or a commit the backend declined is `Failed`, decided by
//!    the machine. A storage error in a read or a broken invariant panics the loop; one in a
//!    commit is the executor's trap.
//!
//! # Mailboxes
//!
//! The input channel is unbounded, as the outbox driver's is, until the windows are measured. The machines' windows (how many
//! writes a document accepts, how many plans the coordinator starts) bound it in practice; sizing
//! it from them is open (runtime doc, open question 3).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use automerge::ActorId;
use automerge::Change;
use automerge::ChangeHash;
use automerge::ReadDoc;
use big_automata::kit::Clock;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use futures::channel::oneshot;
use keyhive_core::principal::individual::id::IndividualId;
use sedimentree_core::loose_commit::id::CommitId;
use tokio::sync::broadcast;

use super::CallId;
use super::Command;
use super::Document;
use super::Draft;
use super::Edit;
use super::EncryptedBatch;
use super::Handle;
use super::Landed;
use super::Materialized;
use super::Origin;
use super::Outcome;
use super::PlanId;
use super::PlanPrepared;
use super::Read;
use super::ReadAtOp;
use super::ReadOp;
use super::Rejected;
use super::Start;
use super::Ticket;
use super::Work;
use super::Written;
use crate::backend::Backend;
use crate::backend::Seen;
use crate::cipher::Cipher;
use crate::cipher::Kind as ItemKind;
use crate::cipher::SealedId;
use crate::coordinator::DocId;
use crate::coordinator::driver::CoordinatorHandle;
use crate::document::FrontierRow;
use crate::executor::FrontierOutcome;
use crate::executor::Verdict;
use crate::hub::Notice;
use crate::hub::Report;
use crate::hub::Status;
use crate::translate;
use crate::translate::Extras;
use crate::translate::Write;

/// Where a read or a write's answer goes.
pub type Reply<O> = oneshot::Sender<Result<O, Rejected<O>>>;

/// Where a write's answer goes: the output and the heads its commit left.
pub type WriteReply<O> = oneshot::Sender<Result<Written<O>, Rejected<O>>>;

/// What reaches a Document's loop.
pub enum Input<O> {
    /// A handle asks to open the document: [`Document::opened`].
    Open(oneshot::Sender<Handle>),
    /// A handle was dropped.
    Close(Handle),
    Write {
        handle: Handle,
        /// The individual that writes: its actor, its signature and its standing.
        by: IndividualId,
        edit: Edit<O>,
        reply: WriteReply<O>,
    },
    Read {
        handle: Handle,
        read: Read<O>,
        /// Whether the read waits for a readable document ([`Document::read`]) or is refused
        /// at once ([`Document::try_read`]).
        wait: bool,
        reply: Reply<O>,
    },
    /// Changes an external author built, to commit as a write of their own.
    Ingest {
        /// The individual that commits the changes.
        by: IndividualId,
        changes: Vec<Change>,
        reply: oneshot::Sender<Result<Vec<ChangeHash>, Rejected<O>>>,
    },
    /// What the Hub knows, as one message.
    Notice(Notice),
    /// The Hub's answer to a `NeedsActor` report.
    ActorAssigned { call: CallId, actor: ActorId },
    /// From the Write coordinator: prepare `work` by `by` for `plan`.
    Prepare {
        plan: PlanId,
        by: IndividualId,
        work: Work<O>,
    },
    /// From the Write coordinator: the plan committed.
    Apply { plan: PlanId, landed: Landed },
    /// From the Write coordinator: the plan did not commit.
    Abort { plan: PlanId },
    /// From the Hub: stop if the machine is evictable now and nothing waits in the mailbox.
    Stop,
}

/// The live document's heads moved, as listeners are told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notified {
    pub origin: Origin,
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub machine: super::Config,
    /// How many notifications a slow subscriber may fall behind by before it loses the oldest.
    pub notifications: usize,
    /// Where the loop reports its inputs, commands and outcomes ([`crate::observe`]).
    pub observer: crate::Observer,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            machine: super::Config::default(),
            notifications: 64,
            observer: crate::Observer::default(),
        }
    }
}

/// Where a Document reports to the Hub: the document, the generation of the machine that is
/// reporting, and the report.
pub type Reports = async_channel::Sender<(DocId, u64, Report)>;

/// The way into a running Document loop. Clones share the loop, which ends when the last one
/// drops (or the Hub stops it).
pub struct DocumentHandle<O> {
    inputs: async_channel::Sender<Input<O>>,
    notified: broadcast::Sender<Notified>,
    skipped: Arc<AtomicUsize>,
}

impl<O> Clone for DocumentHandle<O> {
    fn clone(&self) -> Self {
        Self {
            inputs: self.inputs.clone(),
            notified: self.notified.clone(),
            skipped: Arc::clone(&self.skipped),
        }
    }
}

impl<O> DocumentHandle<O> {
    /// The handle and the loop, which the embedder spawns. `start` is what the Hub built from
    /// storage when it executed `StartDocument`.
    #[expect(clippy::too_many_arguments, reason = "the loop's wiring, named once")]
    pub fn start<B: Backend, C: Cipher>(
        config: Config,
        clock: Clock,
        doc: DocId,
        start: Start,
        backend: Arc<B>,
        cipher: Arc<C>,
        plans: CoordinatorHandle<O>,
        reports: Reports,
    ) -> (Self, impl Future<Output = ()> + use<B, C, O>) {
        let (inputs, receiver) = async_channel::unbounded();
        let (notified, _) = broadcast::channel(config.notifications);
        let skipped = Arc::new(AtomicUsize::new(0));
        let driver = Driver {
            doc,
            generation: start.generation,
            observer: config.observer,
            clock,
            backend,
            cipher,
            machine: Document::new(config.machine, start),
            aborts: Aborts::default(),
            cancelled: BTreeSet::new(),
            encryptions: BTreeMap::new(),
            seen: Arc::default(),
            remote_applied: false,
            skipped: BTreeSet::new(),
            skipped_count: Arc::clone(&skipped),
            plan_items: BTreeMap::new(),
            tickets: BTreeMap::new(),
            next_ticket: 0,
            plans,
            reports,
            notified: notified.clone(),
            consumed: 0,
            last_status: None,
            stopped: false,
        };
        (
            Self {
                inputs,
                notified,
                skipped,
            },
            driver.run(receiver),
        )
    }

    /// Hand the loop an input. The loop outlives every handle, so a closed channel is a bug.
    pub fn send(&self, input: Input<O>) {
        self.inputs
            .try_send(input)
            .expect("the document loop outlives its handles");
    }

    /// Open a handle on the document.
    pub async fn open(&self) -> Handle {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Open(reply));
        answer.await.expect("the loop answers every request")
    }

    pub fn close(&self, handle: Handle) {
        self.send(Input::Close(handle));
    }

    /// Run `op` in a transaction on the live document and commit it. Answered once the change is
    /// durable.
    pub async fn write(
        &self,
        handle: Handle,
        by: IndividualId,
        edit: Edit<O>,
    ) -> Result<Written<O>, Rejected<O>> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Write {
            handle,
            by,
            edit,
            reply,
        });
        answer.await.expect("the loop answers every request")
    }

    /// Read the live document, which only ever holds committed state.
    pub async fn read(&self, handle: Handle, op: ReadOp<O>) -> Result<O, Rejected<O>> {
        self.ask(handle, Read::Doc(op), true).await
    }

    /// [`read`](Self::read) that does not wait: [`Rejected::NotYet`] if the document is not
    /// readable at this moment.
    pub async fn try_read(&self, handle: Handle, op: ReadOp<O>) -> Result<O, Rejected<O>> {
        self.ask(handle, Read::Doc(op), false).await
    }

    /// Read the document as of `heads`, committing nothing ([`ReadAtOp`]); waits like
    /// [`read`](Self::read), or is refused like [`try_read`](Self::try_read).
    pub async fn read_at(
        &self,
        handle: Handle,
        heads: Vec<ChangeHash>,
        op: ReadAtOp<O>,
        wait: bool,
    ) -> Result<O, Rejected<O>> {
        self.ask(handle, Read::At { heads, op }, wait).await
    }

    async fn ask(&self, handle: Handle, read: Read<O>, wait: bool) -> Result<O, Rejected<O>> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Read {
            handle,
            read,
            wait,
            reply,
        });
        answer.await.expect("the loop answers every request")
    }

    /// Commit changes an external author built, as `by`.
    pub async fn ingest(
        &self,
        by: IndividualId,
        changes: Vec<Change>,
    ) -> Result<Vec<ChangeHash>, Rejected<O>> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Ingest { by, changes, reply });
        answer.await.expect("the loop answers every request")
    }

    /// How many of the document's stored items opened but were not what their kind says (not a
    /// change, not a loadable bundle) and were skipped. Each such item is counted once however many
    /// times the tree is read, and warned about once.
    pub fn skipped_items(&self) -> usize {
        self.skipped.load(Ordering::SeqCst)
    }

    /// Be told when the live document's heads move.
    pub fn subscribe(&self) -> broadcast::Receiver<Notified> {
        self.notified.subscribe()
    }
}

/// A call the machine issued, with what its future needs.
enum Call {
    Hydrate,
    Decrypt,
    Encrypt {
        by: IndividualId,
        changes: Vec<Draft>,
    },
    Commit {
        write: Write,
    },
    Publish {
        write: Write,
    },
    /// The machine's [`Command::Cover`]: whether the tree is due a checkpoint, and writing it if
    /// so (see [`cover`]).
    Cover,
    /// The machine's [`Command::Audit`]: whether anything in `seen` is no longer admissible.
    Audit {
        seen: Arc<Seen>,
    },
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Hydrate,
    Decrypt,
    Encrypt,
    Commit,
    Publish,
    Cover,
    Audit,
}

/// What a call came back with.
enum Done {
    Read {
        call: CallId,
        hydrate: bool,
        outcome: Outcome<Materialized>,
        delivered: Vec<SealedId>,
        skipped: Vec<SealedId>,
    },
    Encrypted {
        call: CallId,
        outcome: Outcome<(EncryptedBatch, Box<Extras>)>,
    },
    Committed {
        call: CallId,
        outcome: Outcome<Landed>,
        /// What the commit stores, which the machine already holds.
        items: Vec<SealedId>,
    },
    Published {
        call: CallId,
        outcome: Outcome<()>,
    },
    /// A [`Call::Cover`] ended: `Failed` if the cipher refused the question, else `Done` whether or
    /// not a checkpoint was due and written.
    Covered {
        call: CallId,
        outcome: Outcome<()>,
    },
    /// What an audit found: whether the machine must rebuild.
    Audited {
        call: CallId,
        retracted: bool,
    },
    Cancelled {
        call: CallId,
        kind: Kind,
    },
}

/// What the observer is told of an outcome: its call and how it ended, and the ids a read or a
/// commit moved. The content (the changes, the batch) is not reported; the commands and inputs
/// around it name it.
impl std::fmt::Debug for Done {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn ended<T>(outcome: &Outcome<T>) -> String {
            match outcome {
                Outcome::Done(_) => "Done".into(),
                Outcome::Failed => "Failed".into(),
                Outcome::Denied => "Denied".into(),
                Outcome::Cancelled => "Cancelled".into(),
                Outcome::Stale { doc } => format!("Stale({doc})"),
            }
        }
        match self {
            Done::Read {
                call,
                hydrate,
                outcome,
                delivered,
                skipped,
            } => write!(
                formatter,
                "Read(call {call}, hydrate {hydrate}, {}, delivered {delivered:?}, skipped {skipped:?})",
                ended(outcome)
            ),
            Done::Encrypted { call, outcome } => {
                write!(formatter, "Encrypted(call {call}, {})", ended(outcome))
            }
            Done::Committed {
                call,
                outcome,
                items,
            } => match outcome {
                Outcome::Done(landed) => write!(
                    formatter,
                    "Committed(call {call}, {landed:?}, items {items:?})"
                ),
                other => write!(formatter, "Committed(call {call}, {})", ended(other)),
            },
            Done::Published { call, outcome } => {
                write!(formatter, "Published(call {call}, {})", ended(outcome))
            }
            Done::Covered { call, outcome } => {
                write!(formatter, "Covered(call {call}, {})", ended(outcome))
            }
            Done::Audited { call, retracted } => {
                write!(formatter, "Audited(call {call}, retracted {retracted})")
            }
            Done::Cancelled { call, kind } => write!(formatter, "Cancelled(call {call}, {kind:?})"),
        }
    }
}

/// What the observer is told of an input: its variant and the ids it carries, not a caller's
/// closure or reply channel.
impl<O> std::fmt::Debug for Input<O> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Input::Open(_) => formatter.write_str("Open"),
            Input::Close(handle) => write!(formatter, "Close({handle:?})"),
            Input::Write { handle, by, .. } => write!(formatter, "Write({handle:?}, {by:?})"),
            Input::Read { handle, .. } => write!(formatter, "Read({handle:?})"),
            Input::Ingest { by, changes, .. } => write!(
                formatter,
                "Ingest({by:?}, {:?})",
                changes.iter().map(Change::hash).collect::<Vec<_>>()
            ),
            Input::Notice(notice) => write!(formatter, "{notice:?}"),
            Input::ActorAssigned { call, actor } => {
                write!(formatter, "ActorAssigned(call {call}, {actor:?})")
            }
            Input::Prepare { plan, by, work } => {
                write!(formatter, "Prepare({plan:?}, {by:?}, {work:?})")
            }
            Input::Apply { plan, landed } => write!(formatter, "Apply({plan:?}, {landed:?})"),
            Input::Abort { plan } => write!(formatter, "Abort({plan:?})"),
            Input::Stop => formatter.write_str("Stop"),
        }
    }
}

/// A [`Command`] as the observer is told of it: the machine's `Debug`, except that an answer
/// to a caller says whether it was an answer or a refusal and not what it carried, which is
/// the caller's type.
struct Shape<'a, O>(&'a Command<O>);

impl<O> std::fmt::Debug for Shape<'_, O> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn verdict<T, E>(result: &Result<T, E>) -> &'static str {
            if result.is_ok() { "Ok" } else { "Refused" }
        }
        match self.0 {
            Command::Prepared { plan, result } => {
                write!(formatter, "Prepared({plan:?}, {})", verdict(result))
            }
            Command::Reply { ticket, result } => {
                write!(formatter, "Reply({ticket}, {})", verdict(result))
            }
            Command::Wrote { ticket, result } => {
                write!(formatter, "Wrote({ticket}, {})", verdict(result))
            }
            Command::Ingested { ticket, result } => {
                write!(formatter, "Ingested({ticket}, {})", verdict(result))
            }
            Command::Hydrate { call } => write!(formatter, "Hydrate({call})"),
            Command::Decrypt { call, heads, rev } => {
                write!(formatter, "Decrypt({call}, {heads:?}, {rev:?})")
            }
            Command::PrepareEncrypt { call, by, changes } => {
                write!(formatter, "PrepareEncrypt({call}, {by:?}, {changes:?})")
            }
            Command::Commit { call, plan } => write!(formatter, "Commit({call}, {plan:?})"),
            Command::SettleEncrypt { token, applied } => {
                write!(formatter, "SettleEncrypt({token}, {applied})")
            }
            Command::Notify { origin, heads } => write!(formatter, "Notify({origin:?}, {heads:?})"),
            Command::PublishFrontier {
                call,
                heads,
                rev,
                epoch,
            } => {
                write!(
                    formatter,
                    "PublishFrontier({call}, {heads:?}, {rev:?}, {epoch})"
                )
            }
            Command::Cancel { call } => write!(formatter, "Cancel({call})"),
            Command::NewActor { call, by } => write!(formatter, "NewActor({call}, {by:?})"),
            Command::Cover { call } => write!(formatter, "Cover({call})"),
            Command::Audit { call } => write!(formatter, "Audit({call})"),
            Command::Evictable => formatter.write_str("Evictable"),
        }
    }
}

/// The items a commit of the change `head` stores: the loose commit and, if the change heads a
/// fragment, the fragment (the two share an id, and are told apart by kind).
fn stored_by(head: CommitId, fragment: bool) -> Vec<SealedId> {
    let mut items = vec![SealedId {
        kind: ItemKind::Commit,
        head,
    }];
    if fragment {
        items.push(SealedId {
            kind: ItemKind::Fragment,
            head,
        });
    }
    items
}

/// The one function every call is run by, so the pool holds one future type.
async fn run_call<B: Backend, C: Cipher>(
    backend: Arc<B>,
    cipher: Arc<C>,
    doc: DocId,
    seen: Arc<Seen>,
    call: CallId,
    what: Call,
) -> Done {
    match what {
        Call::Hydrate => read(&*backend, &*cipher, doc, Arc::default(), call, true).await,
        Call::Decrypt => read(&*backend, &*cipher, doc, seen, call, false).await,
        Call::Cover => Done::Covered {
            call,
            outcome: cover(&*backend, &*cipher, doc).await,
        },
        Call::Encrypt { by, changes } => Done::Encrypted {
            call,
            outcome: translate::encrypt(&*cipher, doc, by, changes).await,
        },
        Call::Commit { write } => {
            let items = write
                .changes
                .as_ref()
                .map_or_else(Vec::new, |(encrypted, extras)| {
                    extras
                        .items
                        .iter()
                        .zip(&encrypted.fragments)
                        .flat_map(|(item, fragment)| stored_by(item.head, fragment.is_some()))
                        .collect()
                });
            Done::Committed {
                call,
                outcome: match translate::landed(backend.commit(vec![write], None).await) {
                    Outcome::Done(mut landed) => {
                        let (landed_doc, landed) =
                            landed.pop().expect("a commit reports its document");
                        assert_eq!(landed_doc, doc, "a commit reports the document it wrote");
                        Outcome::Done(landed)
                    }
                    Outcome::Failed => Outcome::Failed,
                    Outcome::Cancelled => Outcome::Cancelled,
                    Outcome::Denied => Outcome::Denied,
                    Outcome::Stale { doc } => Outcome::Stale { doc },
                },
                items,
            }
        }
        Call::Audit { seen } => Done::Audited {
            call,
            retracted: backend.retracted(doc, seen).await,
        },
        Call::Publish { write } => Done::Published {
            call,
            outcome: match backend.commit(vec![write], None).await {
                // The store refused the row: the document is out of the heads scope now, which
                // the machine is about to be told. Nothing was published, so the machine must not
                // take the frontier for current; a failure keeps it from asking again at once.
                Ok(Verdict::Committed(executed))
                    if executed
                        .docs
                        .iter()
                        .any(|doc| doc.frontier == FrontierOutcome::OutOfScope) =>
                {
                    Outcome::Failed
                }
                verdict => match translate::landed(verdict) {
                    Outcome::Done(_) => Outcome::Done(()),
                    Outcome::Failed => Outcome::Failed,
                    Outcome::Cancelled => Outcome::Cancelled,
                    Outcome::Denied => unreachable!("only an encryption is denied"),
                    Outcome::Stale { .. } => {
                        unreachable!("a frontier-only commit checks no epoch")
                    }
                },
            },
        },
    }
}

/// Execute the machine's [`Command::Cover`]: ask the cipher, with the tree's heads and the epoch
/// each was made under, whether a member added beside the epoch of a head cannot derive it (the
/// rule is the cipher's, over keyhive's operation graph). If so the checkpoint is a commit of its
/// own: no change of the document, so it goes through no machine, and it moves neither the
/// document's heads nor its frontier. Writing it is the ordinary write: a reader cannot (keyhive
/// refuses, and nothing is written), and an editor that holds the heads can. When to ask is the
/// machine's (once per applied tree revision and per epoch move); nothing is remembered here.
/// `Failed` is the cipher refusing the question.
async fn cover<B: Backend, C: Cipher>(backend: &B, cipher: &C, doc: DocId) -> Outcome<()> {
    let mut heads = backend.tree_heads(doc).await;
    heads.sort();
    if heads.is_empty() {
        return Outcome::Done(());
    }
    let head_count = heads.len();
    let due = cipher.checkpoint(doc, heads).await;
    tracing::debug!(heads = head_count, due = ?due.as_ref().map(|due| due.is_some()), "checkpoint asked");
    let Ok(due) = due else {
        return Outcome::Failed;
    };
    let Some((by, plain)) = due else {
        return Outcome::Done(());
    };
    let Outcome::Done((batch, extras)) = translate::checkpoint(cipher, doc, by, plain).await else {
        tracing::debug!("a checkpoint is due and could not be written");
        return Outcome::Done(());
    };
    let token = batch.token;
    let write = Write {
        doc,
        if_epoch: Some(batch.epoch),
        changes: Some((batch, extras)),
        frontier: None,
        // a checkpoint's plaintext is no change: it applies no content, so the content heads
        // keep the heads of the last content write or remote apply
        applied: None,
    };
    let landed = matches!(
        backend.commit(vec![write], None).await,
        Ok(crate::executor::Verdict::Committed(_))
    );
    // a commit that went stale or whose outcome was lost is dropped, as the machine's would be
    cipher.settle(token, landed);
    Outcome::Done(())
}

/// Read the commits of the tree not in `seen` and open them.
async fn read<B: Backend, C: Cipher>(
    backend: &B,
    cipher: &C,
    doc: DocId,
    seen: Arc<Seen>,
    call: CallId,
    hydrate: bool,
) -> Done {
    let crate::backend::Read {
        rev,
        frontier_rev,
        frontier_epoch,
        sealed,
        withheld,
    } = backend.read(doc, seen).await;
    let ids: Vec<_> = sealed.iter().map(crate::cipher::Sealed::id).collect();
    let opened = if sealed.is_empty() {
        Ok(Vec::new())
    } else {
        cipher.decrypt(doc, sealed).await
    };
    match opened {
        Err(crate::cipher::Refused) => Done::Read {
            call,
            hydrate,
            outcome: Outcome::Failed,
            delivered: Vec::new(),
            skipped: Vec::new(),
        },
        Ok(opened) => {
            let no_key = opened
                .iter()
                .filter(|item| matches!(item, crate::cipher::Opened::NoKey))
                .count(); // INSTR
            let read_items = opened.len(); // INSTR
            let mut found = translate::materialize(rev, frontier_rev, frontier_epoch, &ids, opened);
            found.materialized.withheld = withheld > 0;
            tracing::info!(
                hydrate,
                rev = ?rev,
                read = read_items,
                no_key,
                opened = read_items - no_key,
                delivered = found.delivered.len(),
                skipped = found.skipped.len(),
                withheld,
                "INSTR document tree read"
            ); // INSTR
            Done::Read {
                call,
                hydrate,
                outcome: Outcome::Done(found.materialized),
                delivered: found.delivered,
                skipped: found.skipped,
            }
        }
    }
}

/// What a ticket's caller waits on.
enum Answer<O> {
    Output(Reply<O>),
    Write(WriteReply<O>),
    Ingest(oneshot::Sender<Result<Vec<ChangeHash>, Rejected<O>>>),
}

struct Driver<B, C, O> {
    doc: DocId,
    generation: u64,
    observer: crate::Observer,
    clock: Clock,
    backend: Arc<B>,
    cipher: Arc<C>,
    machine: Document<O>,
    aborts: Aborts<CallId>,
    /// Calls the machine cancelled whose outcomes have not been reported.
    cancelled: BTreeSet<CallId>,
    /// What encryptions left for their commits, by preparation token.
    encryptions: BTreeMap<u64, Box<Extras>>,
    /// The commits given to the machine since the last hydration.
    seen: Arc<Seen>,
    /// A read added changes whose heads the driver has yet to record. Local writes already
    /// record their draft heads in the commit, but not changes applied after drafting.
    remote_applied: bool,
    /// Items that opened but were not what their kind says, each counted once.
    skipped: BTreeSet<SealedId>,
    skipped_count: Arc<AtomicUsize>,
    /// What the changes a plan prepared on this document will store, until the plan is decided.
    plan_items: BTreeMap<PlanId, Vec<SealedId>>,
    tickets: BTreeMap<Ticket, Answer<O>>,
    next_ticket: Ticket,
    plans: CoordinatorHandle<O>,
    reports: Reports,
    notified: broadcast::Sender<Notified>,
    /// Notices and actor replies taken in, for the Hub's status.
    consumed: u64,
    last_status: Option<Status>,
    stopped: bool,
}

impl<B: Backend, C: Cipher, O> Driver<B, C, O> {
    async fn run(mut self, inputs: async_channel::Receiver<Input<O>>) {
        let mut calls = Pool::default();
        let mut finished = std::collections::VecDeque::new();
        loop {
            if self.stopped {
                break;
            }
            // Before flush: it can both serve reads and start another speculative write.
            // Wait through a held write or plan. If it failed, the machine discarded the
            // live document, and the next hydration will supply the committed heads instead.
            if self.remote_applied && matches!(self.machine.writes, super::Writes::Idle) {
                self.remote_applied = false;
                if let super::Phase::Live(live) = &self.machine.phase {
                    let heads = live.doc.get_heads();
                    // A pooled call can already hold the database turn this write needs.
                    // Keep polling it, but deliver its outcome only after the flush (law 9).
                    let record = self.backend.record_content_heads(self.doc, heads);
                    let ((), done) = calls.drive(record).await;
                    finished.extend(done);
                }
            }
            calls.extend(self.flush());
            self.report_status();
            if let Some(done) = finished.pop_front() {
                self.feed(done);
                continue;
            }
            let now = (self.clock)();
            let due = self.machine.next_due();
            match calls
                .wait(&inputs, std::future::pending::<Infallible>(), now, due)
                .await
            {
                Event::Done(done) => self.feed(done),
                Event::Input(Some(input)) => self.input(input, &inputs),
                // every handle is gone: nothing can ask for this document any more
                Event::Input(None) => break,
                Event::Extra(never) => match never {},
                Event::Timer => {}
            }
        }
        // law 3: a preparation nobody committed or settled is dropped
        for token in std::mem::take(&mut self.encryptions).into_keys() {
            self.cipher.settle(token, false);
        }
    }

    fn report(&self, report: Report) {
        self.reports
            .try_send((self.doc, self.generation, report))
            .expect("the Hub outlives its documents");
    }

    fn report_status(&mut self) {
        let status = Status {
            consumed: self.consumed,
            catching_up: self.machine.catching_up(),
            blocked: Some(self.machine.missing())
                .filter(|missing| !missing.is_empty())
                .map(Arc::from),
            evictable: self.machine.evictable(),
        };
        if self.last_status.as_ref() != Some(&status) {
            self.last_status = Some(status.clone());
            self.report(Report::Status(status));
        }
    }

    fn ticket(&mut self, answer: Answer<O>) -> Ticket {
        self.next_ticket += 1;
        self.tickets.insert(self.next_ticket, answer);
        self.next_ticket
    }

    fn input(&mut self, input: Input<O>, inputs: &async_channel::Receiver<Input<O>>) {
        self.observer.record("document.input", &(self.doc, &input));
        match input {
            Input::Open(reply) => {
                let handle = self.machine.opened();
                // A caller that stopped waiting (its future was dropped after the request was
                // sent) never receives the handle, so nobody will close it: it would count
                // against the machine's evictability for good. Close it here.
                if let Err(unclaimed) = reply.send(handle) {
                    self.machine.handle_dropped(unclaimed);
                }
            }
            Input::Close(handle) => self.machine.handle_dropped(handle),
            Input::Write {
                handle,
                by,
                edit,
                reply,
            } => {
                let ticket = self.ticket(Answer::Write(reply));
                self.machine.write(ticket, handle, by, edit);
            }
            Input::Read {
                handle,
                read,
                wait,
                reply,
            } => {
                let ticket = self.ticket(Answer::Output(reply));
                self.machine.ask(ticket, handle, read, wait);
            }
            Input::Ingest { by, changes, reply } => {
                let ticket = self.ticket(Answer::Ingest(reply));
                self.machine.ingest(ticket, by, changes);
            }
            Input::Notice(notice) => {
                self.consumed += 1;
                if let Some(heads) = notice.heads {
                    self.machine.heads_moved(heads);
                }
                if let Some(rev) = notice.tree {
                    self.machine.tree_changed(rev);
                }
                if let Some(readable) = notice.readable {
                    self.machine.epoch_moved(
                        readable,
                        notice
                            .epoch
                            .expect("a notice that moves readability names the epoch"),
                    );
                }
                for _ in 0..notice.acquired {
                    self.machine.interest_acquired();
                }
                for _ in 0..notice.released {
                    self.machine.interest_released();
                }
            }
            Input::ActorAssigned { call, actor } => {
                self.consumed += 1;
                self.machine.actor_assigned(call, actor);
            }
            Input::Prepare { plan, by, work } => self.machine.prepare_work(plan, by, work),
            Input::Apply { plan, landed } => {
                if let Some(items) = self.plan_items.remove(&plan) {
                    Arc::make_mut(&mut self.seen).extend(items);
                }
                self.machine.apply(plan, landed);
            }
            Input::Abort { plan } => {
                self.plan_items.remove(&plan);
                self.machine.abort(plan);
            }
            Input::Stop => {
                if self.machine.evictable() && inputs.is_empty() {
                    self.report(Report::Stopped);
                    self.stopped = true;
                } else {
                    self.report(Report::StopRefused);
                    // the refusal is followed by a status, whatever it was
                    self.last_status = None;
                }
            }
        }
    }

    /// An outcome goes to the machine once.
    fn feed(&mut self, done: Done) {
        self.observer.record("document.done", &(self.doc, &done));
        match done {
            Done::Read {
                call,
                hydrate,
                outcome,
                delivered,
                skipped,
            } => {
                self.aborts.finish(&call);
                tracing::info!(
                    hydrate,
                    done = matches!(outcome, Outcome::Done(_)),
                    delivered = delivered.len(),
                    skipped = skipped.len(),
                    "INSTR document read"
                ); // INSTR
                for id in skipped {
                    if self.skipped.insert(id) {
                        tracing::warn!(
                            kind = ?id.kind,
                            head = %id.head,
                            "a stored item opened but is not what its kind says; skipped"
                        );
                        self.skipped_count
                            .store(self.skipped.len(), Ordering::SeqCst);
                    }
                }
                // law 4: an outcome the machine cancelled is not one it took
                if !self.cancelled.remove(&call) && matches!(outcome, Outcome::Done(_)) {
                    if hydrate {
                        self.seen = Arc::new(delivered.into_iter().collect::<Seen>());
                    } else {
                        Arc::make_mut(&mut self.seen).extend(delivered);
                    }
                }
                // Only growth of the applied graph counts, not delivery (duplicates, pending
                // dependencies) or notification (suppressed while a write holds the document).
                let before = match &self.machine.phase {
                    super::Phase::Live(live) => live.doc.stats().num_changes,
                    _ => 0,
                };
                if hydrate {
                    self.machine.hydrated(call, outcome);
                } else {
                    self.machine.decrypted(call, outcome);
                }
                if let super::Phase::Live(live) = &self.machine.phase {
                    self.remote_applied |= live.doc.stats().num_changes > before;
                }
            }
            Done::Encrypted { call, outcome } => {
                self.aborts.finish(&call);
                self.cancelled.remove(&call);
                let outcome = match outcome {
                    Outcome::Done((encrypted, extras)) => {
                        self.encryptions.insert(encrypted.token, extras);
                        Outcome::Done(encrypted)
                    }
                    Outcome::Failed => Outcome::Failed,
                    Outcome::Cancelled => Outcome::Cancelled,
                    Outcome::Denied => Outcome::Denied,
                    Outcome::Stale { doc } => Outcome::Stale { doc },
                };
                self.machine.encrypted(call, outcome);
            }
            Done::Committed {
                call,
                outcome,
                items,
            } => {
                self.aborts.finish(&call);
                self.cancelled.remove(&call);
                if matches!(outcome, Outcome::Done(_)) {
                    Arc::make_mut(&mut self.seen).extend(items);
                }
                self.machine.committed(call, outcome);
            }
            Done::Published { call, outcome } => {
                self.aborts.finish(&call);
                self.cancelled.remove(&call);
                self.machine.published(call, outcome);
            }
            Done::Covered { call, outcome } => {
                self.aborts.finish(&call);
                self.machine.covered(call, outcome);
            }
            Done::Audited { call, retracted } => {
                self.aborts.finish(&call);
                self.machine.audited(call, Outcome::Done(retracted));
            }
            Done::Cancelled { call, kind } => {
                self.aborts.finish(&call);
                match kind {
                    Kind::Cover => self.machine.covered(call, Outcome::Cancelled),
                    Kind::Audit => self.machine.audited(call, Outcome::Cancelled),
                    Kind::Hydrate => {
                        self.cancelled.remove(&call);
                        self.machine.hydrated(call, Outcome::Cancelled);
                    }
                    Kind::Decrypt => {
                        self.cancelled.remove(&call);
                        self.machine.decrypted(call, Outcome::Cancelled);
                    }
                    Kind::Encrypt => self.machine.encrypted(call, Outcome::Cancelled),
                    Kind::Commit => self.machine.committed(call, Outcome::Cancelled),
                    Kind::Publish => self.machine.published(call, Outcome::Cancelled),
                }
            }
        }
    }

    /// The future of one call, tracked so a `Cancel` can stop it.
    fn issue(
        &mut self,
        call: CallId,
        kind: Kind,
        what: Call,
    ) -> impl Future<Output = Done> + use<B, C, O> {
        let run = run_call(
            Arc::clone(&self.backend),
            Arc::clone(&self.cipher),
            self.doc,
            Arc::clone(&self.seen),
            call,
            what,
        );
        self.aborts.track(call, run, Done::Cancelled { call, kind })
    }

    /// Flush the machine and execute what it owes: the futures of the calls it issued.
    fn flush(&mut self) -> Vec<impl Future<Output = Done> + use<B, C, O>> {
        let mut commands = Vec::new();
        self.machine.flush((self.clock)(), &mut commands);
        let mut issued = Vec::new();
        for command in commands {
            self.observer
                .record("document.command", &(self.doc, Shape(&command)));
            match command {
                Command::Hydrate { call } => {
                    issued.push(self.issue(call, Kind::Hydrate, Call::Hydrate))
                }
                Command::Decrypt { call, .. } => {
                    issued.push(self.issue(call, Kind::Decrypt, Call::Decrypt));
                }
                Command::PrepareEncrypt { call, by, changes } => {
                    issued.push(self.issue(call, Kind::Encrypt, Call::Encrypt { by, changes }));
                }
                Command::Commit { call, plan } => {
                    let extras = self
                        .encryptions
                        .remove(&plan.batch.token)
                        .expect("a commit names an encryption this driver holds");
                    let write = Write {
                        doc: self.doc,
                        changes: Some((plan.batch, extras)),
                        frontier: plan.frontier,
                        if_epoch: plan.if_epoch,
                        applied: Some(plan.heads),
                    };
                    issued.push(self.issue(call, Kind::Commit, Call::Commit { write }));
                }
                Command::PublishFrontier {
                    call,
                    heads,
                    rev,
                    epoch,
                } => {
                    let write = Write {
                        doc: self.doc,
                        changes: None,
                        // the heads are the document's at `rev`, so the row is only true while
                        // the tree is still there
                        frontier: Some(FrontierRow {
                            heads,
                            if_prior_rev: rev,
                            epoch,
                        }),
                        if_epoch: None,
                        // A newer read can apply before this publication lands. Never overwrite
                        // its watermark with the older frontier, even if the revision matches.
                        applied: None,
                    };
                    issued.push(self.issue(call, Kind::Publish, Call::Publish { write }));
                }
                Command::Cancel { call } => {
                    self.aborts.cancel(&call);
                    self.cancelled.insert(call);
                }
                Command::SettleEncrypt { token, applied } => {
                    self.encryptions.remove(&token);
                    self.cipher.settle(token, applied);
                }
                Command::Prepared { plan, result } => {
                    if let Ok(PlanPrepared { changes, .. }) = &result
                        && !changes.is_empty()
                    {
                        let items = changes
                            .iter()
                            .flat_map(|draft| {
                                let change = Change::from_bytes(draft.bytes.clone())
                                    .expect("a prepared change is one the machine made");
                                stored_by(CommitId::new(change.hash().0), draft.fragment.is_some())
                            })
                            .collect();
                        self.plan_items.insert(plan, items);
                    }
                    self.plans.prepared(self.doc, plan, result);
                }
                Command::Reply { ticket, result } => match self.tickets.remove(&ticket) {
                    Some(Answer::Output(reply)) => {
                        // a caller that stopped waiting needs no answer
                        reply.send(result).ok();
                    }
                    _ => unreachable!("a reply names a write or a read that is waiting"),
                },
                Command::Wrote { ticket, result } => match self.tickets.remove(&ticket) {
                    Some(Answer::Write(reply)) => {
                        // as for a read: a caller that dropped its future has no use for the answer (the write
                        // itself already happened or failed)
                        reply.send(result).ok();
                    }
                    _ => unreachable!("a write answer names a write that is waiting"),
                },
                Command::Ingested { ticket, result } => match self.tickets.remove(&ticket) {
                    Some(Answer::Ingest(reply)) => {
                        reply.send(result).ok();
                    }
                    _ => unreachable!("an ingest answer names an ingest that is waiting"),
                },
                Command::Notify { origin, heads } => {
                    // subscribers come and go; a broadcast with none is not a lifecycle error
                    self.notified.send(Notified { origin, heads }).ok();
                }
                Command::Cover { call } => issued.push(self.issue(call, Kind::Cover, Call::Cover)),
                Command::Audit { call } => {
                    let seen = Arc::clone(&self.seen);
                    issued.push(self.issue(call, Kind::Audit, Call::Audit { seen }));
                }
                Command::NewActor { call, by } => self.report(Report::NeedsActor { call, by }),
                Command::Evictable => self.report(Report::Evictable),
            }
        }
        issued
    }
}
