//! The keyhive access feed: a durable, local-only log of how each keyhive subject's access set
//! changed, kept in its own local-only namespace of the hive's part store ([`HIVE_ACCESS`](crate::HIVE_ACCESS))
//! and written in the very transaction that admits the change.
//!
//! It replaces `big_repo`'s `KeyhiveAccessRevisionStore` (ADR 013), which mapped an admission log
//! to deltas at read time. Here there is no admission log to map: the keyhive driver already
//! computes who stood over each subject before and after every locked operation (it needs the
//! diff for the group-part rows), so it writes the *result* next to them. There is no broadcast
//! and no worker; a consumer depends only on the feed's durability.
//!
//! # The namespace
//!
//! One part, [`access_part`], and one object per subject, [`access_key`] (the subject's 32 id bytes),
//! in [`HIVE_ACCESS`](crate::HIVE_ACCESS). The namespace is local-only: the part store refuses
//! every remote's request naming it before any policy runs, so no peer is served the feed
//! and no key of another family can collide with a subject's. The part is **hive-wide, not per
//! individual**: Keyline, which answers who stands over a subject, is one store shared by every
//! individual the hive acts as, so there is one answer per subject and a per-individual feed
//! would be N copies of it. A consumer that only cares about one individual filters
//! [`AccessDelta::agents`] for it.
//!
//! # What an entry is
//!
//! A subject is a keyhive membered identity: a document, or a group that governs documents.
//! Keyline does not tell the two apart (they share one identifier space), so the driver resolves
//! the [`SubjectKind`] when it writes the entry: a subject the store holds CGKA operations for
//! (a key epoch of at least 1) is a document, and one it holds none for is a group. A document
//! whose operations arrive in a later admission than its delegations is first written as a group
//! and rewritten as a document, in the admission that brings its first operation. An entry is the
//! object [`access_key`]`(subject)` whose payload is the [`AccessDelta`]: the subject, its kind,
//! and its *whole resulting* access set, `agents`, as `principal -> `[`Power`]. It is
//! a snapshot, not a diff, as the old stream's delta was, and for the same reason: a consumer
//! that was offline across several changes must not have to replay them in order to be right.
//! What changed and for whom is the difference between the snapshot and what the consumer last
//! held for the subject (its sink, or a row of its own); a principal that lost access is one the
//! previous snapshot named and this one does not. A subject whose last principal is revoked keeps
//! its entry with an empty `agents`, so a consumer hears of it.
//!
//! `agents` holds the principals the hive *serves*: those whose effective power over the subject
//! is at least `Relay` ([`serves`](crate::sync::serves)), the same set the group-part rows follow,
//! so the feed and the parts cannot disagree about who stands over a document. `Relay` is kept
//! with its level, because a relay retains what it cannot read.
//!
//! # Which admissions write entries
//!
//! Every locked operation of the keyhive driver: a membership change, an ingest of a peer's
//! events (including the waiting events it releases), a founding. For each it works out the
//! subjects it can have changed (the ones the group-part rows already work out, see the driver's
//! `affected`): the subjects the operation concerns, and every document or group any of them has
//! standing over, however far up the chain of memberships and whether or not the hive has
//! registered it (adding a principal to a group that governs a document the operation never
//! names writes that document's entry and its group-part rows). It reads each one's access set
//! before and after, and writes an entry for each whose set is different. An operation that changes nothing writes nothing, and re-admitting an event
//! writes nothing (an unchanged payload stamps no revision, see the part store's laws), so the
//! feed carries real changes only and a consumer need not de-duplicate.
//!
//! The entries are written **in the admission's own transaction**, the one that holds the
//! certificates keyhive inserted and the group-part rows: they commit together or not at all, so
//! a consumer never sees an entry for an admission that rolled back and never misses one for an
//! admission that committed, including across a crash between the steps of the operation.
//!
//! # Walking it
//!
//! The part store is a `RevSource` over its log, and the log keeps the latest row per key, stamped
//! with the revision of the transaction that wrote it. A consumer opens a `RevStream` over
//! [`BigHive::access_part_store`](crate::BigHive::access_part_store) with [`access_selector`]
//! and its own persisted revision, and for each member row of a page reads the payload
//! ([`PartStoreRead::obj_states`](big_automata::part_store::PartStoreRead::obj_states)) and
//! decodes it ([`AccessDelta::from_payload`]). The consumer owns the cursor (the page's `through`,
//! persisted after it has applied the page) and the acknowledgement; the feed owns neither, as the
//! old stream did not.
//!
//! # Replay safety
//!
//! A delta is the subject's access set as of a revision, and the log keeps one row per subject:
//! reading a row later than the revision a consumer asked for can only give it a newer snapshot of
//! that subject, which it applies, and the row at the newer revision, which it will meet later,
//! carries the same snapshot again. Applying a snapshot is idempotent and a newer snapshot
//! supersedes an older one, so a consumer that crashes between applying a page and persisting its
//! cursor re-reads the page and arrives where it was, and **a restart delivers every change at
//! least once and never a stale one over a fresh one**. Exactly-once is the consumer's cursor:
//! persisting `through` in the transaction that applies the page makes the pair atomic.
//!
//! Because the log is last-write-wins per subject, a consumer that polls less often than a
//! subject changes sees its latest state and not each intermediate one (a grant and the revoke
//! that followed it, between two walks, are one entry: the revoked state). That is the right
//! reading of "access", and the reason entries are snapshots.
//!
//! # Local-only
//!
//! The feed's part is never granted to anyone, and a peer is served exactly what it has an access
//! row for (executor law 6): a part summary, a replay or an object route for the access scope
//! answers as an unknown part. The hive never writes an access row for it, and the keyhive driver
//! is the only writer of the scope. Nothing here is ingested from a peer: a peer's contribution
//! reaches the feed only as the keyhive events the driver admits and recomputes the sets from.
//!
//! # How the old consumers would walk it
//!
//! Neither is migrated here (both still run on `big_repo`).
//!
//! - `big_blobs`' permission worker keys a walker by subject and, per delta, enqueues the document
//!   (or re-seeds every known one, for a group). It would run a `RevStream` over the feed, key
//!   each page's entries by [`AccessDelta::subject`], apply them, and persist `through` in the
//!   walker-state transaction that acks them. Its `AccessSubject::Document` / `Group` split is
//!   not in the feed (see the open question in the lane report); a consumer decides it from the
//!   part store (a document's tree object is in group parts).
//! - `big_node`'s peers `access_changed` reapplies the parts of the connected peers a delta can
//!   change: those that watch the subject or are in [`AccessDelta::agents`]. It would take the same
//!   pages and ask [`AccessDelta::names`] of each connected peer's keyhive principal; a peer that
//!   just lost access is not in the new snapshot, so it also keeps the previous snapshot of each
//!   subject (or recomputes every peer, as it already does for a group).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::HivePartStore;
use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::Cursor;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_sqlite::SqlitePartTx;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;

use crate::keyhive_driver::Partitions;
use crate::keyhive_driver::Ref;
use keyline::power::Power;

const ACCESS_SCOPE: &[u8] = b"access-scope";

/// The one part of the access namespace, in
/// [`access_part_store`](crate::BigHive::access_part_store): every subject's entry is a member.
/// The namespace is local-only, so no peer is served the feed (executor law 6).
pub fn access_part() -> PartKey {
    PartKey::new(ACCESS_SCOPE)
}

/// The object that holds `subject`'s entry. Its payload is the subject's [`AccessDelta`].
pub fn access_key(subject: Identifier) -> ObjKey {
    ObjKey::new(&subject.to_bytes())
}

/// The subject an entry's object names, or `None` for a key that is not a subject's id.
pub fn access_subject(obj: &ObjKey) -> Option<Identifier> {
    let bytes: [u8; Identifier::LEN] = obj.as_bytes().try_into().ok()?;
    Some(Identifier::from_bytes(bytes).expect("the feed is only written with identifiers"))
}

/// The selector of a walk over the feed: every member row of [`access_part`] past the walk's own
/// revision, which the caller gives the stream.
pub fn access_selector() -> LogSelector {
    LogSelector::Routes(LogRoutes {
        parts: [(access_part(), Cursor::whole(0))].into_iter().collect(),
        objects: BTreeMap::new(),
    })
}

/// What a subject is: a document, or a group that governs documents. See the
/// [module docs](self) for how the driver resolves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Document,
    Group,
}

/// One entry of the feed: the access set of one subject, in full, as of the admission that wrote
/// it. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessDelta {
    pub subject: Identifier,
    pub kind: SubjectKind,
    /// Every principal the hive serves the subject to, with its power. Empty once the last is
    /// revoked.
    pub agents: BTreeMap<Identifier, Power>,
}

impl AccessDelta {
    /// Whether `principal` stands over the subject in this snapshot.
    pub fn names(&self, principal: &Identifier) -> bool {
        self.agents.contains_key(principal)
    }

    /// The payload the driver writes for the entry.
    pub(crate) fn to_payload(&self) -> ObjPayload {
        let agents: serde_json::Map<String, serde_json::Value> = self
            .agents
            .iter()
            .map(|(principal, power)| (format!("{principal:x}"), power_name(*power).into()))
            .collect();
        let kind = match self.kind {
            SubjectKind::Document => "document",
            SubjectKind::Group => "group",
        };
        serde_json::json!({
            "subject": format!("{:x}", self.subject),
            "kind": kind,
            "agents": agents,
        })
    }

    /// Decode an entry's payload. The feed is written only by the driver, so a payload that does
    /// not decode is a corrupted store and panics.
    pub fn from_payload(payload: &ObjPayload) -> Self {
        let identifier = |hex: &str| {
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
                .collect();
            Identifier::from_bytes(bytes.try_into().expect("an identifier is 32 bytes"))
                .expect("the feed is only written with identifiers")
        };
        Self {
            subject: identifier(payload["subject"].as_str().expect("a subject")),
            kind: match payload["kind"].as_str().expect("a kind") {
                "document" => SubjectKind::Document,
                "group" => SubjectKind::Group,
                other => panic!("a kind the feed wrote: {other}"),
            },
            agents: payload["agents"]
                .as_object()
                .expect("an agents object")
                .iter()
                .map(|(principal, power)| {
                    (
                        identifier(principal),
                        power_of(power.as_str().expect("a power name")),
                    )
                })
                .collect(),
        }
    }
}

/// Which of the subjects an operation changed, and of the documents it brought CGKA operations
/// for (`cgka_docs`), are documents: the ones the store holds a key epoch for in `session`'s
/// transaction. The documents `cgka_docs` names have one by construction. See the
/// [module docs](self) for why an epoch is what makes a subject a document.
pub(crate) async fn documents<D: SqliteDb>(
    session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
    [before, after]: [&BTreeMap<DocumentId, BTreeMap<Identifier, Power>>; 2],
    cgka_docs: &BTreeSet<DocumentId>,
) -> Res<BTreeSet<DocumentId>> {
    let mut documents = cgka_docs.clone();
    for subject in changed(before, after).map(|(subject, _)| subject) {
        if !documents.contains(&subject) && session.doc_epoch(subject).await? > 0 {
            documents.insert(subject);
        }
    }
    Ok(documents)
}

/// The subjects whose access set differs between `before` and `after`, with the set after.
/// A subject `before` does not hold and `after` holds empty is unchanged. An operation that moved
/// no certificate passes `after == before` and changes nothing.
fn changed<'a>(
    before: &'a BTreeMap<DocumentId, BTreeMap<Identifier, Power>>,
    after: &'a BTreeMap<DocumentId, BTreeMap<Identifier, Power>>,
) -> impl Iterator<Item = (DocumentId, &'a BTreeMap<Identifier, Power>)> {
    after.iter().filter_map(|(subject, agents)| {
        let unchanged = match before.get(subject) {
            Some(was) => was == agents,
            None => agents.is_empty(),
        };
        (!unchanged).then_some((*subject, agents))
    })
}

/// Write the entries for the subjects whose access set differs between `before` and `after`, in
/// the open transaction `tx`: each one's full resulting set as its object's payload, the object a
/// member of the feed's one part. The caller is the keyhive driver's locked operation, so this
/// is the transaction that holds the certificates and the group-part rows. `documents` are the
/// subjects known to be documents ([`documents`]); a subject it holds whose entry says group
/// (its first CGKA operation arrived after its delegations) is rewritten as a document with the
/// set the entry already holds.
pub(crate) async fn write<D: SqliteDb>(
    access: &HivePartStore<D>,
    tx: &mut SqlitePartTx<D>,
    partitions: &Partitions,
    [before, after]: [&BTreeMap<DocumentId, BTreeMap<Identifier, Power>>; 2],
    documents: &BTreeSet<DocumentId>,
) -> Res<()> {
    let kind_of = |subject: &DocumentId| {
        if documents.contains(subject) {
            SubjectKind::Document
        } else {
            SubjectKind::Group
        }
    };
    let mut written = BTreeSet::new();
    let mut payloads = Vec::new();
    for (subject, agents) in changed(before, after) {
        written.insert(subject);
        let delta = AccessDelta {
            subject: Identifier::from(subject),
            kind: kind_of(&subject),
            agents: agents.clone(),
        };
        payloads.push(((partitions.access)(delta.subject), delta.to_payload()));
    }
    // a document whose entry was written before the store held its operations
    let flips: Vec<(DocumentId, ObjKey)> = documents
        .difference(&written)
        .map(|doc| (*doc, (partitions.access)(Identifier::from(*doc))))
        .collect();
    let keys: Vec<ObjKey> = flips.iter().map(|(_, key)| key.clone()).collect();
    let stored = access.obj_states_in(tx, &keys).await?;
    for ((doc, key), state) in flips.into_iter().zip(stored) {
        let Some((payload, _)) = state.and_then(|state| state.content) else {
            continue;
        };
        let mut delta = AccessDelta::from_payload(&payload);
        if delta.kind != SubjectKind::Document {
            delta.kind = kind_of(&doc);
            payloads.push((key, delta.to_payload()));
        }
    }
    if payloads.is_empty() {
        return Ok(());
    }
    let part = (partitions.access_part)();
    let members: Vec<_> = payloads
        .iter()
        .map(|(object, _)| (object.clone(), part.clone()))
        .collect();
    access.set_payloads(tx, payloads).await?;
    access.add_members(tx, &members).await
}

fn power_name(power: Power) -> &'static str {
    match power {
        Power::Relay => "relay",
        Power::Read => "read",
        Power::Edit => "edit",
        Power::Admin => "admin",
    }
}

fn power_of(name: &str) -> Power {
    Power::ALL
        .into_iter()
        .find(|power| power_name(*power) == name)
        .expect("a power name the feed wrote")
}
