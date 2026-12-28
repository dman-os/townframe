//! Agreement projections are ephemeral. Boot replays the compact keyed frontier,
//! not the history of local requests. The same walk then consumes live revisions.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use big_automata::kit::Instant;
use big_automata::kit::calls::Pool;
use big_automata::kit::walk::Batch;
use big_automata::kit::walk::Command;
use big_automata::kit::walk::Config;
use big_automata::kit::walk::Done;
use big_automata::kit::walk::Page;
use big_automata::kit::walk::Start;
use big_automata::kit::walk::Walk;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Contact;
use big_cabinet_core::anchoring::NodeAddress;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::datum::DatumMember;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use tokio::sync::mpsc;

use super::Error;
use super::Store;
use crate::index::datum_ref::DatumRefQuery;
use crate::index::datum_set::DatumRoute;
use crate::keyline_drawers::host::KeylineDrawers;

#[derive(Debug)]
pub struct AgreementChange {
    pub id: [u8; 16],
    pub counterparty: [u8; 32],
    pub host: bool,
    pub record: Option<Anchorship>,
}

fn index_error(error: impl std::fmt::Display) -> Error {
    Error::Identity(format!("agreement index: {error}"))
}

// Edges are updated atomically with the source's frontier entry. A removed
// reference is thus covered by the origin move even if the target moves first.
async fn affected(
    drawers: &KeylineDrawers,
    private: &DocId,
    routes: impl Iterator<Item = DatumRoute>,
) -> Result<BTreeSet<DatumKey>, Error> {
    let mut keys = BTreeSet::new();
    let mut pending = routes.filter(|r| r.doc_id == *private).collect::<Vec<_>>();
    let mut seen = BTreeSet::new();
    while let Some(route) = pending.pop() {
        if Store::parse_key(&route.datum_key).is_some() {
            keys.insert(route.datum_key);
        } else if seen.insert(route.datum_key.clone()) {
            for edge in drawers
                .listing()
                .datum_set()
                .references
                .query(DatumRefQuery::Target(route))
                .await
                .map_err(index_error)?
            {
                if edge.origin.doc_id == *private {
                    pending.push(edge.origin);
                }
            }
        }
    }
    Ok(keys)
}

pub async fn observe_agreements(
    drawers: Arc<KeylineDrawers>,
    tx: mpsc::Sender<RevisionRead<u64, AgreementChange>>,
    stop: impl Future<Output = ()> + Send,
) -> Result<(), Error> {
    tokio::select! {
        () = stop => Ok(()),
        result = observe(drawers,tx) => result,
    }
}

async fn observe(
    drawers: Arc<KeylineDrawers>,
    tx: mpsc::Sender<RevisionRead<u64, AgreementChange>>,
) -> Result<(), Error> {
    let store = Store::for_drawers(&drawers);
    let mut private = None;
    let tags = [Anchorship::ID, Contact::ID, NodeAddress::ID];
    let mut reader = drawers
        .listing()
        .datum_set()
        .open_tags(tags.map(|tag| (DatumTag::new(tag).unwrap(), 0)))
        .await
        .map_err(index_error)?;
    let limit = NonZeroUsize::new(64).unwrap();
    let mut walk = Walk::<DatumKey>::new(
        Start::At(0),
        Config {
            limit,
            window: 1,
            max_jobs: 4,
            batch: Batch {
                max_jobs: 4,
                max_rows: 4,
            },
            min_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(10),
        },
    );
    let mut pool = Pool::default();
    let mut held = BTreeMap::new();
    let mut commands = Vec::new();
    loop {
        let (revision, entries) = match reader
            .next(RevisionReadLimits { max_entries: limit })
            .await
            .map_err(index_error)?
        {
            RevisionRead::Entries { revision, entries } => (revision, entries),
            RevisionRead::ReplayComplete { through } => {
                // A host must not shorten an announcement or retire a realm
                // based on just the first page of its sponsors.
                if tx
                    .send(RevisionRead::ReplayComplete { through })
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                continue;
            }
        };
        // A node with no agreements need not found a configuration drawer.
        // Earlier contact moves are covered by reading the current references
        // when the first agreement arrives, regardless of replay order.
        if private.is_none()
            && entries
                .iter()
                .any(|e| Store::parse_key(&e.key.datum_key).is_some())
        {
            private = Some(store.document().await?);
        }
        let Some(doc) = private.as_ref() else {
            continue;
        };
        let keys = affected(&drawers, doc, entries.into_iter().map(|e| e.key)).await?;
        // A single revision can span several reader pages; walk page positions
        // are local, never substituted for a durable datum or Hive revision.
        let mut jobs = keys.into_iter();
        while jobs.len() > 0 {
            let through = walk.issued() + 1;
            walk.head(through);
            while !walk.caught_up() {
                walk.flush(Instant::now(), &mut commands);
                let mut read = false;
                for cmd in commands.drain(..) {
                    match cmd {
                        Command::Read { call, limit, .. } => {
                            walk.page(
                                call,
                                Page {
                                    through,
                                    jobs: jobs.by_ref().take(limit.get()).collect(),
                                },
                            );
                            read = true;
                        }
                        Command::Run { call, key, .. } => {
                            let store = &store;
                            pool.extend([async move {
                                let (id, counterparty, side) = Store::parse_key(&key).unwrap();
                                let host = side == Side::Host;
                                let record = store.get(id, counterparty, side).await;
                                (
                                    call,
                                    key,
                                    record.map(|record| AgreementChange {
                                        id,
                                        counterparty,
                                        host,
                                        record,
                                    }),
                                )
                            }]);
                        }
                    }
                }
                if read {
                    continue;
                }
                let (call, key, change) = pool.next().await;
                held.insert(key, change?);
                walk.job_done(
                    call,
                    Done {
                        rows: 1,
                        more: false,
                    },
                );
                while let Some(batch) = walk.next_batch() {
                    let entries = batch
                        .jobs
                        .iter()
                        .map(|job| held.remove(&job.key).unwrap())
                        .collect();
                    if tx
                        .send(RevisionRead::Entries { revision, entries })
                        .await
                        .is_err()
                    {
                        // The projection owner has stopped.
                        return Ok(());
                    }
                    walk.settled(batch);
                }
            }
        }
    }
}
