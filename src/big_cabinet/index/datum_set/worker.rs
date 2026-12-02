//! The datum-set worker: a [`Walk`] over the hive's automerge-heads part (ADR 071).
//!
//! The part ([`big_hive::heads::all_part`] of `BigHive::automerge_heads_part_store`) lists the
//! heads of every document the node holds, as one object per document whose row moves when the
//! heads or the key epoch do. The walk reads it a page at a time and yields the documents a page
//! touched; the job of a document **reads its row as it stands** (a hint is not the thing
//! applied) and projects the document at those heads, as [`DatumSetStore::prepare`] always has.
//! A document that is not held yet, or does not carry the heads yet, is a job that failed: the
//! walk runs it again after a backoff, which is the whole of the parking the worker used to do.
//!
//! The walk's position is the one row of `big_cabinet_datum_set_walk`. A batch of finished jobs
//! is settled one document per transaction ([`DatumSetStore::settle`]), and the position is
//! stored after them, never before: a crash between repeats the batch's jobs, which is sound
//! because a projection from the same heads and epoch is a no-op (`prepare` compares them with
//! the stored state).
//!
//! Hand-rolled over [`kit::calls`](big_automata::kit::calls), as the hive's own workers are: one
//! loop owns the machine, and reads, jobs and writes are calls of one pool.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use big_automata::kit::Instant;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use big_automata::kit::walk::Batch;
use big_automata::kit::walk::CallId;
use big_automata::kit::walk::Command;
use big_automata::kit::walk::Config;
use big_automata::kit::walk::Done;
use big_automata::kit::walk::Page;
use big_automata::kit::walk::Pos;
use big_automata::kit::walk::Start;
use big_automata::kit::walk::Walk;
use big_automata::kit::walk::WriteBatch;
use big_automata::part_store::LogKey;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreRead;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page as RevPage;
use big_automata::rev::RevSource;
use big_automata_rpc_core::ObjKey;
use big_hive::HivePartStore;
use big_hive::executor::Frontier;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;
use utils_rs::prelude::Res;

use super::DatumSetStore;
use super::DocState;
use super::Prepared;
use super::Work;
use super::queries;
use crate::hive::Acting;
use crate::hive::Hive;

/// What a call needs, shared.
struct Env {
    store: DatumSetStore,
    hive: Arc<Hive>,
    acting: Acting,
    parts: HivePartStore<Database>,
}

enum Call {
    /// Wait for a part-store commit past this revision.
    Await(Pos),
    Read {
        call: CallId,
        after: Pos,
        limit: NonZeroUsize,
        until: Pos,
    },
    Run {
        call: CallId,
        key: DocumentId,
    },
    /// Settle the jobs' projections, then store the position.
    Write {
        batch: Option<WriteBatch<DocumentId>>,
        jobs: Vec<Prepared>,
        position: Option<Pos>,
    },
}

enum Outcome {
    Head(Pos),
    Read {
        call: CallId,
        through: Pos,
        jobs: Vec<DocumentId>,
    },
    Run {
        call: CallId,
        key: DocumentId,
        prepared: Option<Prepared>,
    },
    Wrote {
        batch: Option<WriteBatch<DocumentId>>,
        position: Option<Pos>,
    },
}

/// The prefix of a document's row in the heads part ([`big_hive::heads::key`]). The facade names
/// the key of a document and not the document of a key, so the walk's reading of a page repeats
/// the prefix here.
const HEADS_KEY_PREFIX: &[u8] = b"frontier/";

fn document_of(obj: &ObjKey) -> DocumentId {
    let bytes = obj
        .as_bytes()
        .strip_prefix(HEADS_KEY_PREFIX)
        .expect("the heads part lists only heads objects");
    DocumentId::from(
        Identifier::from_bytes(bytes.try_into().expect("a document id is 32 bytes"))
            .expect("a document id is an identifier"),
    )
}

impl Env {
    /// The state `key`'s heads row says now: its heads and epoch, or none if the row is gone.
    async fn state_of(&self, key: DocumentId) -> Res<DocState> {
        let row = self
            .parts
            .obj_states(&[big_hive::heads::key(key)])
            .await?
            .remove(0)
            .and_then(|state| state.content);
        Ok(match row {
            Some((payload, _)) => {
                let frontier = Frontier::from_payload(&payload);
                let mut heads = frontier.heads;
                heads.sort_unstable();
                heads.dedup();
                DocState {
                    heads: Some(heads),
                    epoch: Some(frontier.epoch),
                }
            }
            None => DocState {
                heads: None,
                epoch: None,
            },
        })
    }
}

async fn call(env: Arc<Env>, call: Call) -> Res<Outcome> {
    Ok(match call {
        Call::Await(after) => {
            let mut watch = RevSource::watch(&env.parts);
            Outcome::Head(watch.wait_past(after).await)
        }
        Call::Read {
            call,
            after,
            limit,
            until,
        } => {
            let mut page = RevPage::default();
            env.parts
                .read(
                    &LogSelector::Routes(LogRoutes {
                        parts: [(big_hive::heads::all_part(), Cursor::whole(0))]
                            .into_iter()
                            .collect(),
                        objects: Default::default(),
                    }),
                    &Cursor::whole(after),
                    until,
                    Limits {
                        max_entries: limit,
                        max_bytes: None,
                    },
                    &mut page,
                )
                .await?;
            // A removal of a row is a hint too: the document's job finds no row.
            let jobs = page
                .entries
                .iter()
                .map(|entry| {
                    let LogKey::Member { obj, .. } = &entry.key;
                    document_of(obj)
                })
                .collect();
            Outcome::Read {
                call,
                through: page.through.settled_rev(),
                jobs,
            }
        }
        Call::Run { call, key } => {
            let work = Work {
                doc_id: crate::hive::doc_id(key),
                state: env.state_of(key).await?,
            };
            let prepared = env.store.prepare(&env.hive, &env.acting, work).await?;
            Outcome::Run {
                call,
                key,
                prepared,
            }
        }
        Call::Write {
            batch,
            jobs,
            position,
        } => {
            for prepared in jobs {
                env.store.settle(prepared).await?;
            }
            if let Some(position) = position {
                queries::put_walk_position(
                    &env.store.sql,
                    i64::try_from(position).expect("a revision fits a stored position"),
                )
                .await?;
            }
            Outcome::Wrote { batch, position }
        }
    })
}

fn walk_config(concurrency: NonZeroUsize) -> Config {
    Config {
        limit: NonZeroUsize::new(256).expect("positive page"),
        window: 4,
        max_jobs: concurrency.get(),
        batch: Batch {
            max_jobs: 8,
            max_rows: 4_000,
        },
        // reads and projections that cannot run yet (the hive does not carry the heads) are
        // retried; a failure of the store is an error and ends the worker
        min_backoff: std::time::Duration::from_millis(100),
        max_backoff: std::time::Duration::from_secs(30),
    }
}

/// The worker's loop: it ends when `shutdown` fires, or with the first error of a store.
pub(super) async fn drive(
    store: &DatumSetStore,
    hive: Arc<Hive>,
    acting: Acting,
    concurrency: NonZeroUsize,
    shutdown: impl std::future::Future<Output = ()> + Send,
    ready: &mut Option<tokio::sync::oneshot::Sender<Res<()>>>,
) -> Res<()> {
    let env = Arc::new(Env {
        store: store.clone(),
        parts: hive.automerge_heads_part_store(),
        hive,
        acting,
    });
    let start = store.source_revision().await?;
    let mut walk = Walk::<DocumentId>::new(Start::At(start), walk_config(concurrency));
    if let Some(ready) = ready.take() {
        ready.send(Ok(())).expect("index boot waits for readiness");
    }
    // The pool's input arm has no sender: the loop's only inputs are its calls and the stop.
    let (_inputs, wakes) = async_channel::bounded::<()>(1);
    let mut pool = Pool::default();
    // the part store's head as far as it was seen, and where the position is stored
    let mut head = start;
    let mut persisted = start;
    let mut awaiting_head = false;
    let mut writing = false;
    // what each finished job holds until its batch is written
    let mut held: BTreeMap<DocumentId, Prepared> = BTreeMap::new();
    tokio::pin!(shutdown);
    loop {
        if !awaiting_head {
            awaiting_head = true;
            pool.extend([call(Arc::clone(&env), Call::Await(head))]);
        }
        walk.head(head);
        let now = Instant::now();
        let mut commands = Vec::new();
        walk.flush(now, &mut commands);
        for command in commands {
            pool.extend([call(
                Arc::clone(&env),
                match command {
                    Command::Read { call, after, limit } => Call::Read {
                        call,
                        after,
                        limit,
                        until: head,
                    },
                    Command::Run { call, key, .. } => Call::Run { call, key },
                },
            )]);
        }
        if !writing {
            if let Some(batch) = walk.next_batch() {
                writing = true;
                let jobs = batch
                    .jobs
                    .iter()
                    .map(|written| {
                        held.remove(&written.key)
                            .expect("a job of a batch finished with its projection held")
                    })
                    .collect();
                let position = batch.reaches;
                pool.extend([call(
                    Arc::clone(&env),
                    Call::Write {
                        batch: Some(batch),
                        jobs,
                        position,
                    },
                )]);
            } else if walk.durable() > persisted {
                // a page with no jobs moved the position with no batch to carry it
                writing = true;
                pool.extend([call(
                    Arc::clone(&env),
                    Call::Write {
                        batch: None,
                        jobs: Vec::new(),
                        position: Some(walk.durable()),
                    },
                )]);
            }
        }
        match pool.wait(&wakes, &mut shutdown, now, walk.next_due()).await {
            Event::Done(outcome) => match outcome? {
                Outcome::Head(rev) => {
                    head = head.max(rev);
                    awaiting_head = false;
                }
                Outcome::Read {
                    call,
                    through,
                    jobs,
                } => walk.page(call, Page { through, jobs }),
                Outcome::Run {
                    call,
                    key,
                    prepared,
                } => match prepared {
                    Some(prepared) => {
                        let rows = prepared.slots.len().max(1);
                        held.insert(key, prepared);
                        walk.job_done(call, Done { rows, more: false });
                    }
                    None => walk.job_failed(call, Instant::now()),
                },
                Outcome::Wrote { batch, position } => {
                    writing = false;
                    if let Some(position) = position {
                        persisted = persisted.max(position);
                    }
                    if let Some(batch) = batch {
                        walk.settled(batch);
                    }
                }
            },
            Event::Input(_) => unreachable!("the worker's input channel has no sender to use"),
            // what is in the pool is dropped: a read or a projection holds nothing, and a write
            // that did not commit is rolled back with its transaction
            Event::Extra(()) => return Ok(()),
            // a walk's backoff ended: its flush runs at the top of the loop
            Event::Timer => {}
        }
    }
}
