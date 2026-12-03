//! What a job of the group-part worker does and what a batch writes: the database half of
//! [`crate::group_parts`], free of the walk and its driver so the oracle can run it by itself.
//!
//! A job is `(part, source, (from, through])`. Certificates and arrivals are **hints**: the job
//! names the documents the range *may* have moved, and judges each from the Keyline as it stands
//! in its read snapshot, so running it twice, or after later certificates committed, ends in the
//! same rows.
//!
//! Membership is local-only and effective: a document is a member of the declared part of
//! principal `P` iff this node holds a live tree of it and `P`'s effective standing over it is at
//! least Relay (any standing at all: `Some(_)`; revocations and disputes count). Candidates come
//! from positive reach, which is append-only and so never misses a row a revocation took away.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use big_automata::kit::walk::Pos;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_sqlite::keys::BlobKey as _;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline_sqlite::SqliteKeyline;
use keyline_sqlite::Touched;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;

use crate::declared::HiveNamespaces as _;
use crate::declared::HivePartStore;
use crate::declared::PartitionState;
use crate::executor::frontier_part;
use crate::facade::directory::object_key;
use crate::heads::key as automerge_heads_key;
use crate::scope::ScopeWatch;
use crate::scope::group_part;
use crate::sedimentree::arrivals_part;
use crate::sqlite::queries;

/// The two sources a part's membership is derived from. Each has its own position per part.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Source {
    /// Keyline certificates, by `seq`.
    Keyline,
    /// The local arrivals part, by part-store rev.
    Trees,
}

/// What a job holds until its batch commits: the rows to add and remove, in both namespaces (the
/// tree's object in the served docs namespace, which peers replay, and the frontier's in the
/// local-only heads namespace).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Intent {
    pub add: Vec<(ObjKey, PartKey)>,
    pub remove: Vec<(ObjKey, PartKey)>,
    /// The same, for the frontier objects in the heads namespace.
    pub heads_add: Vec<(ObjKey, PartKey)>,
    pub heads_remove: Vec<(ObjKey, PartKey)>,
    /// A change large enough to rescan: the part is `Rescanning` until its Keyline position
    /// reaches this.
    pub rescan_to: Option<Pos>,
}

impl Intent {
    pub(crate) fn rows(&self) -> usize {
        self.add.len() + self.remove.len() + self.heads_add.len() + self.heads_remove.len()
    }
}

/// What a worker is tuned by. The numbers are placeholders until the bench sets them (the design's
/// `T` and `b`).
#[derive(Debug, Clone, Copy)]
pub struct Tuning {
    /// Candidate documents a job judges per run; a job with more owes more and runs again.
    /// Each run is one write transaction, which holds SQLite's single writer for its whole length, so
    /// the chunk sets how long every other writer waits. 250 holds it about 100 ms where 1000 held it
    /// about 300 ms (the costs census); a shorter hold is worth a slower backfill.
    pub chunk: usize,
    /// A Keyline range that may move more documents than this puts the part in `Rescanning`.
    pub rescan_over: usize,
    /// Items a page of either source reads.
    pub page: NonZeroUsize,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            chunk: 250,
            rescan_over: 2_000,
            page: NonZeroUsize::new(256).expect("nonzero"),
        }
    }
}

/// The part-store rev of the arrivals part's latest member row: the head of the trees source. Zero
/// before any tree arrived.
pub(crate) async fn arrivals_head(x: &impl QueryExecutor, namespace_id: i64) -> u64 {
    let head = queries::part_latest_cursor(x, namespace_id, arrivals_part().blob())
        .await
        .expect("the arrivals head reads");
    head.map_or(0, |head| {
        u64::try_from(head).expect("a rev is not negative")
    })
}

/// The documents a Keyline range `(from, through]` may have moved: each certificate's subject,
/// and every subject that subject has standing over (a group governs the documents it is a member
/// of, and the groups those are members of).
pub(crate) async fn keyline_candidates<D: SqliteDb>(
    x: &impl QueryExecutor,
    from: Pos,
    through: Pos,
    page: NonZeroUsize,
) -> BTreeSet<DocumentId> {
    let mut subjects = BTreeSet::new();
    let mut cursor = from;
    while cursor < through {
        let read = SqliteKeyline::<(), D>::certificates_after_in(x, cursor, page.get())
            .await
            .expect("the certificates read");
        for entry in &read.entries {
            if entry.seq > through {
                break;
            }
            match entry.touched {
                Touched::Delegation { subject, .. } => {
                    subjects.insert(subject);
                }
                Touched::Revocation {
                    subject: Some(subject),
                    ..
                } => {
                    subjects.insert(subject);
                }
                Touched::Revocation { subject: None, .. } => {}
            }
        }
        match read.entries.last() {
            Some(last) if read.entries.len() == page.get() => cursor = last.seq,
            _ => break,
        }
    }
    let mut documents = BTreeSet::new();
    for subject in subjects {
        documents.insert(DocumentId::from(subject));
        let reached = keyline_sqlite::positive_reach_in(x, subject)
            .await
            .expect("the reach reads");
        documents.extend(reached.into_iter().map(DocumentId::from));
    }
    documents
}

/// The documents whose arrival marker moved in `(from, through]`, arrived or gone.
pub(crate) async fn trees_candidates<D: SqliteDb>(
    parts: &HivePartStore<D>,
    from: Pos,
    through: Pos,
    page: NonZeroUsize,
) -> BTreeSet<DocumentId> {
    let selector = arrivals_selector();
    let mut documents = BTreeSet::new();
    let mut cursor = Cursor::whole(from);
    let mut read = Page::default();
    while !cursor.is_past(through) {
        parts
            .read(
                &selector,
                &cursor,
                through,
                Limits {
                    max_entries: page,
                    max_bytes: None,
                },
                &mut read,
            )
            .await
            .expect("the arrivals read");
        for entry in &read.entries {
            let big_automata::part_store::LogKey::Member { obj, .. } = &entry.key;
            documents.insert(document_of_marker(obj));
        }
        cursor = read.through.clone();
    }
    documents
}

/// The selector of a walk over the arrivals part.
pub(crate) fn arrivals_selector() -> LogSelector {
    LogSelector::Routes(LogRoutes {
        parts: [(arrivals_part(), Cursor::whole(0))].into_iter().collect(),
        objects: Default::default(),
    })
}

/// The document a marker names: the tree's bytes are the keyhive document's.
pub(crate) fn document_of_marker(marker: &ObjKey) -> DocumentId {
    let tree = marker
        .as_bytes()
        .strip_prefix(b"arrival/")
        .expect("the arrivals part holds only markers");
    document_of_bytes(tree)
}

pub(crate) fn document_of_bytes(bytes: &[u8]) -> DocumentId {
    DocumentId::from(
        Identifier::from_bytes(bytes.try_into().expect("a document id is 32 bytes"))
            .expect("a document id is an identifier"),
    )
}

/// Judge `documents` for `principal`'s part: the rows to add for those it is a member of, and to
/// remove for those it is not (a removal of a non-member writes nothing).
///
/// Both payload families: the tree's object in the group part, which peers replay, and the
/// frontier's object in the frontier part, **pre-created** whether or not its payload exists
/// (its payload lands in a separate transaction, and the part store keeps a membership pending
/// until then), for the parts the heads scope admits.
pub(crate) async fn judge(
    x: &impl QueryExecutor,
    heads: &ScopeWatch,
    principal: Identifier,
    documents: impl IntoIterator<Item = DocumentId>,
) -> Intent {
    let part = group_part(principal);
    let admitted = heads.admits_part(&part);
    let mut intent = Intent::default();
    for document in documents {
        let subject = Identifier::from(document);
        let member = subject != principal && is_member(x, subject, principal).await;
        let (tree, frontier) = (object_key(document), automerge_heads_key(document));
        if member {
            intent.add.push((tree, part.clone()));
            if admitted {
                intent.heads_add.push((frontier, frontier_part(&part)));
            }
        } else {
            intent.remove.push((tree, part.clone()));
            intent.heads_remove.push((frontier, frontier_part(&part)));
        }
    }
    intent
}

/// Whether this node holds a live tree of `document` and `principal` has any effective standing
/// over it.
async fn is_member(x: &impl QueryExecutor, document: Identifier, principal: Identifier) -> bool {
    let held = queries::tree_state(x, document.to_bytes().to_vec())
        .await
        .expect("the tree state reads")
        .is_some_and(|state| state.live);
    held && keyline_sqlite::effective_power(x, document, principal)
        .await
        .expect("the standing reads")
        .is_some()
}

/// The generation of the part of `principal` in the part store: one life of a declaration (it is
/// minted when the declaration makes the part and ends when the part is dropped), which the worker
/// holds positions for. `None` when the store holds no such part.
pub(crate) async fn life_of(
    x: &impl QueryExecutor,
    namespace_id: i64,
    principal: Identifier,
) -> Option<Vec<u8>> {
    queries::part_generation(x, namespace_id, group_part(principal).blob())
        .await
        .expect("the generation reads")
}

/// One job's contribution to a write: its part, the intent it held, and the position it reaches in
/// its source if it is complete.
pub(crate) struct Settling {
    pub principal: Identifier,
    pub intent: Intent,
    pub complete: Option<Pos>,
}

/// One write transaction of the worker: the intents of the batch's jobs, each part's position in
/// the batch's source (a job's own `through` when complete, and the walk's position for every
/// member of the carrier it walks), and the state transitions those positions earn.
///
/// A part undeclared meanwhile (no row, or retiring) has its rows left out and its position
/// untouched: the declaration is read in this transaction, which holds the writer. So has a part
/// declared again meanwhile: `lives` is the generation each part had when the worker took the work
/// up, and a part whose generation is another one now belongs to a declaration whose positions this
/// work knows nothing of, so its rows and positions would corrupt the new backfill. A part that
/// reaches the heads it was declared against (or raised for a rescan) turns `Ready` in the same
/// transaction, and the polls over it are told once it commits.
pub(crate) async fn write<D: SqliteDb>(
    parts: &HivePartStore<D>,
    source: Source,
    jobs: Vec<Settling>,
    carried: &[(Identifier, Pos)],
    lives: &BTreeMap<Identifier, Vec<u8>>,
) -> Res<()> {
    let mut tx = parts.begin().await?;
    let mut stale = BTreeSet::new();
    for principal in jobs
        .iter()
        .map(|job| job.principal)
        .chain(carried.iter().map(|(p, _)| *p))
    {
        if let Some(expected) = lives.get(&principal)
            && life_of(tx.executor(), parts.namespace_id(), principal)
                .await
                .as_ref()
                != Some(expected)
        {
            stale.insert(principal);
        }
    }
    let mut touched = BTreeSet::new();
    let (mut add, mut remove) = (Vec::new(), Vec::new());
    let (mut heads_add, mut heads_remove) = (Vec::new(), Vec::new());
    for job in &jobs {
        let live = queries::declared_state(tx.executor(), job.principal.to_bytes().to_vec())
            .await?
            .map(PartitionState::from_sql);
        if matches!(live, None | Some(PartitionState::Retiring)) || stale.contains(&job.principal) {
            continue;
        }
        add.extend(job.intent.add.iter().cloned());
        remove.extend(job.intent.remove.iter().cloned());
        heads_add.extend(job.intent.heads_add.iter().cloned());
        heads_remove.extend(job.intent.heads_remove.iter().cloned());
        if let Some(to) = job.intent.rescan_to {
            queries::declared_raise_keyline_head(
                tx.executor(),
                to_sql(to),
                job.principal.to_bytes().to_vec(),
            )
            .await?;
        }
        touched.insert(job.principal);
    }
    if !add.is_empty() {
        parts.add_members(&mut tx, &add).await?;
    }
    if !remove.is_empty() {
        parts.remove_members(&mut tx, &remove).await?;
    }
    let heads = parts.heads();
    if !heads_add.is_empty() {
        heads.add_members(&mut tx, &heads_add).await?;
    }
    if !heads_remove.is_empty() {
        heads.remove_members(&mut tx, &heads_remove).await?;
    }
    let positions = jobs
        .iter()
        .filter_map(|job| job.complete.map(|through| (job.principal, through)))
        .chain(carried.iter().copied())
        .filter(|(principal, _)| !stale.contains(principal));
    for (principal, through) in positions {
        let bytes = principal.to_bytes().to_vec();
        match source {
            Source::Keyline => {
                queries::declared_keyline_through(tx.executor(), to_sql(through), bytes).await?;
            }
            Source::Trees => {
                queries::declared_trees_through(tx.executor(), to_sql(through), bytes).await?;
            }
        }
        touched.insert(principal);
    }
    let mut changed = Vec::new();
    for principal in touched {
        let bytes = principal.to_bytes().to_vec();
        let Some(row) = queries::declared_one(tx.executor(), bytes.clone()).await? else {
            continue;
        };
        let state = PartitionState::from_sql(row.state);
        let reached =
            row.keyline_through >= row.keyline_head && row.trees_through >= row.trees_head;
        if matches!(
            state,
            PartitionState::Backfilling | PartitionState::Rescanning
        ) && reached
        {
            queries::declared_set_state(tx.executor(), PartitionState::Ready.to_sql(), bytes)
                .await?;
            changed.push(group_part(principal));
        } else if state == PartitionState::Rescanning {
            changed.push(group_part(principal));
        }
    }
    if !changed.is_empty() {
        tx.policy_changed(
            parts.namespace(),
            big_automata::part_store::PolicyChange::Parts(changed),
        );
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) fn to_sql(position: Pos) -> i64 {
    i64::try_from(position).expect("a position fits an integer")
}
