//! The part store: objects and their payloads, their membership in parts, the bucket index over
//! each part's members, and peers' cursors, all stamped by one log. Who may read a part is not
//! here: it is an [`AccessPolicy`] the store asks at read time (see [`policy`]).
//!
//! **A store holds namespaces** ([`Namespace`]): hard partitions of its parts, objects,
//! memberships, buckets and grants, so the same key in two namespaces is two things. The traits
//! below are implemented by a handle on exactly one namespace (`store.ns(&NAMESPACE)`), which
//! is why they take no namespace argument and a component handed a namespace cannot touch
//! another. Transactions are the store's, so one transaction can write through several handles
//! and commits them at one rev: the rev is one counter per store, shared by its namespaces (a
//! namespace's log has gaps where another namespace wrote, which no reader notices, every read
//! going through a part or object range of its own namespace). What is per namespace: the
//! parts and their [generations](PartStoreWrite::remint_generations), the part-less objects,
//! the stats, the policy, the log watch and the long-poll hub, so a write in one namespace
//! wakes no waiter of another. A namespace is held [served or local-only](Holding): a local-only
//! one refuses every remote read itself, before any policy runs, and so does a name the store
//! does not hold ([`PartStoreHost`]).
//!
//! **The log is the global cursor.** It is an okv-shaped table of [`LogKey`] → [`LogEntry`]:
//! one row per membership (`Member { obj, part }`), collapsed to the latest write, with removals
//! kept as tombstones. Every committed write transaction that changes a row stamps all its rows
//! with one new [`Rev`], and that rev is the cursor peers resume from, so how far a principal is
//! behind on a part is a count of log rows in a rev window
//! ([`PartStoreServe::part_summaries`]). The log, the dirt counts and the summaries are
//! membership-only: a change of policy stamps nothing and is told to parked polls by
//! [`PartStoreServe::policy_changed`].
//!
//! - **A payload change re-stamps the object's member rows** at the new rev, so a part's replay
//!   carries content changes as row changes and an object route is the key range of the
//!   object's rows. There is no separate object lane; the cost is one row write per part the
//!   object is in.
//! - **Membership before payload is pending.** Adding an object that has no payload yet writes
//!   no log row and no bucket entry; when the payload arrives, every pending membership goes
//!   live in that transaction, stamped once. A live membership always has a payload; payload
//!   removal is explicit: remove the object from every part, then drop the payload
//!   ([`PartStoreWrite::drop_payloads`]). [`PartStoreRead::partless_objects`] lists the objects
//!   that are ready for it.
//! - **Dropping a payload** (laws 1 to 4 below). It changes no log row, so it stamps nothing.
//! - **A write that changes nothing stamps nothing:** re-writing the payload an object holds,
//!   adding a live member, removing a non-member.
//!
//! # Payload laws
//!
//! 1. **A dropped payload is gone.** After the transaction that drops an object's payload
//!    commits, [`obj_states`](PartStoreRead::obj_states) and
//!    [`readable_obj_states`](PartStoreServe::readable_obj_states) answer `None` for it and no
//!    authorized read carries it (it has no live row to carry it for). Its tombstones stay in
//!    the log, so removals still reach routes. Dropping a payload an object does not hold (never
//!    set, already dropped, or an object with only pending memberships) is a no-op.
//! 2. **Only a part-less object's payload may be dropped.** Dropping the payload of an object
//!    that holds one and is a live member of any part is a caller bug and panics, the same
//!    panic in every backend. It is not an `Err`: the order (remove from every part, then
//!    drop) is the embedder's own sequencing, a store that returned an error could not be
//!    recovered from by anything but fixing the caller, and an `Err` at commit time could not be
//!    rolled back by the memory store. The check sees the transaction's own earlier batches, so
//!    `remove_members` then `drop_payloads` in one transaction is valid and the reverse order
//!    is the bug. A backend must not commit a transaction after its drop panicked.
//! 3. **A part-less object is listed until its payload is dropped.**
//!    [`partless_objects`](PartStoreRead::partless_objects) lists, in key order, exactly the
//!    objects that hold a payload and are a live member of no part: an object whose memberships
//!    were all removed, and nothing else (a live member is not listed; an object with no payload
//!    is not listed, pending memberships included). It leaves the list when its payload is
//!    dropped, and when it is added to a part again.
//! 4. **Dropping is a batch of its transaction.** It is invisible before commit, gone with a
//!    rollback, and after commit it has happened in order with the transaction's other batches
//!    (a payload set after the drop in the same transaction survives; a membership added after
//!    the drop is pending).
//!
//! # Generation laws
//!
//! A part has a [`Generation`], the identity of one life of the part: minted when the part
//! comes into existence, ended when it is dropped ([`PartStoreWrite::drop_part`]). A client's
//! cursor is a position among the rows of one life of the part. Revs are store-wide, so a part
//! that was dropped and declared again has new rows at revs above every cursor a client holds,
//! and nothing in a cursor alone tells that the removals it never saw (a drop leaves no
//! tombstone) happened.
//!
//! There is no identity of the store's whole log: data loss is covered per part. A recreated
//! store creates its parts, each with a fresh generation, so no cursor of the old store matches
//! one; and a store restored from a backup keeps the generations of the files, so the operator
//! runs [`PartStoreWrite::remint_generations`] after a restore, which gives every part a new
//! one in a single operation.
//!
//! 1. **A part has a generation from the moment it exists**, minted then: by
//!    [`ensure_parts`](PartStoreWrite::ensure_parts), by a first membership (live or pending) or
//!    by a grant of the stock policy. No two lives of a part share one, and it is never
//!    [`Generation::default`].
//! 2. **It is stable for the life.** Writes, rollbacks, reads and restarts of the store do not
//!    change it (only a re-mint does: [`PartStoreWrite::remint_generations`], which changes every
//!    part's, stamps no rev, wakes no watch and changes no row), and nor does removing every member: a part
//!    with no members is still the same part.
//! 3. **A drop ends it and a recreation mints a new one.** Between the end of a drop and the
//!    next `ensure_parts`, the part has no summary at all (it is unknown to the stock policy).
//! 4. **Every part summary carries it** ([`PartSummary::generation`]). A client compares it
//!    with the one its cursor was stored under, and a different one restarts the part
//!    (`PartLifecycle` law 10).
//! 5. **A read names the generation of each part it reads.** [`AuthorizedPage::generations`]
//!    holds, from the snapshot of the rows, the generation of each permitted part route's part
//!    ([`Generation::default`] for a route not permitted, or a part with no row). A replay target
//!    that stated the generation its cursor is under is answered `GenerationChanged` by the very read
//!    whose rows it would have taken, so a drop and a recreation with no refusal between are seen
//!    (replay law 15).
//! 6. **A client keeps what it has while the part is unknown.** A dropped part answers
//!    `UnknownPart` (to a route, `Refused` on the wire; to a summary, nothing), which says
//!    nothing of whether the part will return, or as which life. The client therefore keeps the
//!    cursor and the generation it stored and forgets nothing it holds. The part that returns is
//!    compared by generation: by the decision that gets a summary, or by the round of its route,
//!    which is answered `GenerationChanged`; either restarts it from 0 (`PartLifecycle` law 10). A
//!    refusal does not tell a dropped part from one not served yet or not granted, so nothing is
//!    forgotten on it, and a part that returns as it was resumes, not replays.
//!
//! # Drop laws
//!
//! [`PartStoreWrite::drop_part`] hard-deletes a part: every row the store keeps for it, with no
//! tombstone and no rev.
//!
//! 1. **A dropped part is gone.** Its member rows (live and removed), its pending memberships and
//!    its bucket summaries are deleted; its objects stay (a payload is dropped separately), and an
//!    object left with no live membership is [part-less](PartStoreRead::partless_objects). Other
//!    parts are untouched. Grants are the policy's, not the part's, and a drop deletes none:
//!    the stock rows are kept by the embedder's own `revoke`, in the same transaction, or they
//!    apply to the next life of the part.
//! 2. **A drop stamps nothing and tells no poll**: no rev is consumed, the watch stays put, and
//!    a parked poll over the part learns that it is unknown at its next re-judge, as for any
//!    change from served to not served. An embedder that wants it sooner tells
//!    [`policy_changed`](PartStoreServe::policy_changed) over the part.
//! 3. **It is one transaction's batch**, invisible before commit and gone with a rollback. It is
//!    a set-based delete over the part's rows with the writer held, so its cost is the part's
//!    size: an embedder keeps the part unserved while it is dropping it, as the group-part
//!    declarations do while retiring.
//!
//! Three traits, one per audience: [`PartStoreWrite`] for the embedder that owns the data,
//! [`PartStoreRead`] for the sync client, [`PartStoreServe`] for the responder (which assembles
//! pages, sessions and budgets on top; none of that is here).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Cursor;
pub use big_automata_rpc_core::LogKey;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use structstruck::strike;
use utils_rs::prelude::Res;

use crate::long_poll::LongPollHub;
use crate::rev::Limits;
use crate::rev::Page;
use crate::rev::RevWatch;

pub mod memory;

pub mod policy;
pub use policy::AccessPolicy;
pub use policy::DynAccessPolicy;
pub use policy::Judge;
pub use policy::PolicyChange;
pub use policy::Verdict;
pub use policy::downcast_policy;

#[cfg(any(test, feature = "test-support"))]
pub mod laws;
#[cfg(any(test, feature = "test-support"))]
pub mod oracle;

#[cfg(test)]
mod tests;

/// What a principal may do with a part. Every level may read (fetch) the part; the finer
/// levels are recorded for the embedder and not interpreted here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AccessLevel {
    Pull,
    Read,
    Write,
    Admin,
}

/// What a long-poll on the log can watch: the unit a commit reports its changes in
/// ([`PartStoreServe::long_poll`]), and the unit a change of policy wakes polls by
/// ([`PolicyChange`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogInterest {
    /// A part's member rows, and a change of policy over the part.
    Part(PartKey),
    /// An object's member rows in every part.
    Object(ObjKey),
    /// A change of policy over a principal. Commits never change it: it is told by
    /// [`PolicyChange::Principals`] only.
    Principal(PeerKey),
    /// Any change of policy ([`PolicyChange::Any`]). Commits never change it.
    Policy,
}

impl LogInterest {
    /// The interests a row of `key` is a change of.
    pub fn of_row(key: &LogKey) -> [Self; 2] {
        match key {
            LogKey::Member { obj, part } => [Self::Part(part.clone()), Self::Object(obj.clone())],
        }
    }
}

impl LogRoutes {
    /// What a poll of `principal` on these routes watches, appended to `out`: each route's own
    /// interest, and the policy that decides the poll's verdicts: its principal's, and any.
    pub fn interests_into(&self, principal: &PeerKey, out: &mut Vec<LogInterest>) {
        out.extend(self.parts.keys().cloned().map(LogInterest::Part));
        out.extend(self.objects.keys().cloned().map(LogInterest::Object));
        out.push(LogInterest::Principal(principal.clone()));
        out.push(LogInterest::Policy);
    }
}

strike! {
    #[structstruck::each[derive(Debug, Clone, PartialEq, Eq)]]
    /// A live log row's value. Removals are tombstones (`None`).
    pub enum LogEntry {
        Member(pub struct Membership {
            /// The rev at which the membership went live; re-stamps keep it.
            pub added_at: Rev,
        }),
    }
}

strike! {
    #[structstruck::each[derive(Debug, Clone, PartialEq, Eq)]]
    /// Which log rows a read is about.
    pub enum LogSelector {
        /// Every row: a full replay of the store.
        All,
        /// Member rows by route. A row is selected when a route it is on has a bound below the
        /// row's rev: a part route covers the part's member rows, an object route the object's
        /// member rows in every part.
        ///
        /// Removals are never filtered: a removal after a route's bound is delivered whatever
        /// rev the membership went live at. A reader's persisted cursor only passes settled
        /// work, so it may already hold a membership that went live above that cursor;
        /// skipping the removal for want of a cursor that "saw" the membership would strand
        /// it there.
        Routes(pub struct LogRoutes {
            pub parts: BTreeMap<PartKey, Cursor<LogKey>>,
            pub objects: BTreeMap<ObjKey, Cursor<LogKey>>,
        }),
    }
}

impl LogSelector {
    /// Whether a read hands out `key`'s row at `rev`.
    pub fn selects(&self, key: &LogKey, rev: Rev) -> bool {
        match (self, key) {
            (Self::All, _) => true,
            (Self::Routes(routes), LogKey::Member { obj, part }) => {
                let (on_part, on_object) = routes.carriers(obj, part, rev);
                on_part || on_object
            }
        }
    }
}

impl LogRoutes {
    /// Which routes carry the member row `(obj, part)` at `rev`: `(part route, object route)`.
    /// A route carries the row when its bound (a cursor in `(rev, key)` order) is before it. The two answers are kept apart
    /// because an [authorized read](PartStoreServe::read_authorized) admits them on different
    /// grounds.
    pub fn carriers(&self, obj: &ObjKey, part: &PartKey, rev: Rev) -> (bool, bool) {
        // The row is after a bound when it has a later rev, or the bound is inside its rev and
        // before the row'"'"'s key: compared in parts, so no `LogKey` is built per row.
        let after = |bound: &Cursor<LogKey>| {
            rev > bound.rev
                || (rev == bound.rev
                    && bound.key.as_ref().is_some_and(
                        |LogKey::Member {
                             obj: bound_obj,
                             part: bound_part,
                         }| { (obj, part) > (bound_obj, bound_part) },
                    ))
        };
        (
            self.parts.get(part).is_some_and(after),
            self.objects.get(obj).is_some_and(after),
        )
    }
}

/// What a log row costs against [`Limits::max_bytes`](crate::rev::Limits): its key bytes, plus
/// 8 for a membership (a tombstone's value costs nothing).
pub fn log_row_bytes(key: &LogKey, value: Option<&LogEntry>) -> usize {
    let key_bytes = match key {
        LogKey::Member { obj, part } => obj.0.as_bytes().len() + part.0.as_bytes().len(),
    };
    let value_bytes = match value {
        None => 0,
        Some(LogEntry::Member(_)) => 8,
    };
    key_bytes + value_bytes
}

/// An object as the sync client sees it.
///
/// A payload promotes every pending membership in the transaction it arrives, so an
/// object's memberships are either all live (it has content) or all pending (it has none), and
/// `parts` names them either way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjState {
    /// The payload and its stored digest; `None` while the object only has pending memberships.
    pub content: Option<(ObjPayload, PayloadDigest)>,
    /// The parts the object is a member of: live with content, pending without.
    pub parts: BTreeSet<PartKey>,
}

/// Whether a principal may read a route, as the [policy](AccessPolicy) judged it. Each answer is
/// distinct: a part the policy does not know is not a denial, and a denial is not an empty read.
///
/// An object route is `Permitted` while the object is a live member of a part the principal
/// may read, and `Denied` otherwise. `UnknownPart` does not occur for an object route: an object
/// the store does not know is `Denied` like one it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadVerdict {
    Permitted,
    Denied,
    UnknownPart,
}

/// One [authorized read](PartStoreServe::read_authorized): each route's verdict, the rows
/// they let through and the content of those rows' objects, all taken from one snapshot of the
/// store. The caller owns it and reuses it across reads like a [`Page`]: a read clears and
/// refills every field.
///
/// `rows.through` is the progress of the permitted routes only. A route answered `Denied` or
/// `UnknownPart` read nothing, so its reader keeps its cursor where it was: should access be
/// granted later, reading from that cursor returns the backlog (a parked poll is told by
/// [`PartStoreServe::policy_changed`]).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AuthorizedPage {
    /// Each part route's verdict, in the routes' key order.
    pub parts: Vec<ReadVerdict>,
    /// The generation each part route's part has in this snapshot, in the routes' key order:
    /// [`Generation::default`] for a route that is not `Permitted`, and for a part the store
    /// holds no row of. It is what lets a responder tell a target whose cursor is under another
    /// life of the part from one that is current, atomically with the rows it reads (replay law
    /// 15).
    pub generations: Vec<Generation>,
    /// Each object route's verdict, in the routes' key order.
    pub objects: Vec<ReadVerdict>,
    pub rows: Page<LogKey, LogEntry>,
    /// The payload of every object with a live member row in `rows`, sorted by object and one
    /// entry per object, so a payload is copied out once however many rows name its object.
    ///
    /// It is read in the same snapshot as the rows, so it is the content those rows stand for:
    /// a payload change re-stamps every member row of its object, so a newer payload would have
    /// moved the rows past the snapshot's `until` and out of the page with it. A live row
    /// always has a payload (membership before payload is pending, and pending writes no row).
    pub payloads: Vec<(ObjKey, ObjPayload)>,
}

impl AuthorizedPage {
    /// The payload of `obj`, which has a live member row in the page.
    pub fn payload_slot(&self, obj: &ObjKey) -> usize {
        self.payloads
            .binary_search_by(|(key, _)| key.cmp(obj))
            .expect("an authorized page carries the payload of every live row's object")
    }

    /// The page of a read that is refused whole, as a namespace the store does not serve (unknown
    /// or local-only) refuses every read: every part route `UnknownPart`, every object route
    /// `Denied`, no row, no payload, and the window consumed to `until`. It is what the normal
    /// read answers for routes none of which the policy knows, without asking any policy.
    pub fn refuse(&mut self, routes: &LogRoutes, until: Rev) {
        self.parts.clear();
        self.parts
            .resize(routes.parts.len(), ReadVerdict::UnknownPart);
        self.generations.clear();
        self.generations
            .resize(routes.parts.len(), Generation::default());
        self.objects.clear();
        self.objects
            .resize(routes.objects.len(), ReadVerdict::Denied);
        self.rows.entries.clear();
        self.rows.through = Cursor::whole(until);
        self.payloads.clear();
    }
}

/// One entry of a bucket leaf: a member of the part in that bucket, live with its digest or
/// removed (dead).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafEntry {
    pub obj: ObjKey,
    pub live: Option<PayloadDigest>,
}

/// Ceiling on the encoded size of one leaf page's entries, whatever the hint.
///
/// The entry cap alone leaves a page's cost unbounded: an object key is any byte string
/// (`ByteKey` has no length limit), so a page of long keys is as large as the asker's keys are
/// wide, and the page is remote input to the walk's buffer. At 64 KiB the protocol's entry cap
/// ([`MAX_LEAF_PAGE`](big_automata_rpc_core::sync_rpc::MAX_LEAF_PAGE)) still binds for ordinary keys (about
/// 1560 entries of 32-byte keys fit, against a cap of 1024) and the budget binds once a page
/// averages wider than about 50 bytes a key.
///
/// A page is never empty for want of room: [`PartStoreServe::bucket_leaves`] returns its first
/// entry even when it alone is over the budget, because a page with no entries reads as the
/// bucket's end, which would strand the tail. A responder may be built with a smaller budget
/// (`RpcResponder::with_leaf_byte_budget`); this is the default and the largest.
pub const LEAF_PAGE_BYTE_BUDGET: usize = 64 * 1024;

impl LeafEntry {
    /// The most bytes a fingerprint takes on the wire: postcard frames a `u64` as a varint of up
    /// to ten bytes, and the fingerprint is a hash, so a fixed ten is the bound that does not
    /// depend on its value.
    const FP_WIRE_BYTES: usize = 10;

    /// The most bytes one entry adds to a leaf page on the wire, from its key's width alone:
    /// the cost [`PartStoreServe::bucket_leaves`] charges against its byte budget.
    ///
    /// An entry is the key (postcard frames a byte string as a varint length and the bytes), the
    /// `Option` tag of the fingerprint, and the fingerprint. The key is the only variable part
    /// (identity is the byte string, any length is a key), and the fingerprint is counted at its
    /// widest, so the cost of a page is decided from the keys without reading a payload or
    /// hashing, and a dead entry (no fingerprint) is charged as if it carried one.
    #[must_use]
    pub const fn wire_bytes(key_len: usize) -> usize {
        // Base-128 groups, and one byte even for zero.
        let length_prefix = if key_len == 0 {
            1
        } else {
            (usize::BITS - key_len.leading_zeros()).div_ceil(7) as usize
        };
        length_prefix + key_len + 1 + Self::FP_WIRE_BYTES
    }
}

/// One bucket's page of leaf entries, as [`PartStoreServe::bucket_leaves`] answers it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LeafPage {
    pub entries: Vec<LeafEntry>,
    /// Whether the bucket has entries after the last of `entries`: a page that stopped at the
    /// limit or the byte budget, told from one that finished the bucket.
    pub more: bool,
}

impl LeafPage {
    /// The page `entries` (the bucket's members after the cursor, in order) make under `limit`
    /// and `byte_budget`: the law of [`PartStoreServe::bucket_leaves`] over an iterator that is
    /// read no further than it must be (the entry that ends the page, to know there is more).
    /// A store that reads lazily collects its rows through this.
    pub fn collect(
        entries: impl IntoIterator<Item = LeafEntry>,
        limit: usize,
        byte_budget: usize,
    ) -> Self {
        let mut fill = LeafPageFill::new(limit, byte_budget);
        for entry in entries {
            if !fill.push(entry) {
                break;
            }
        }
        fill.finish()
    }
}

/// A [`LeafPage`] being filled one entry at a time: the one place the prefix rule of
/// [`PartStoreServe::bucket_leaves`] is written. [`LeafPage::collect`] runs it over an
/// iterator; a store that reads in chunks across `await`s keeps one and pushes rows as they
/// arrive, so the page's entry count and byte sum are carried, never recomputed.
#[derive(Debug)]
pub struct LeafPageFill {
    page: LeafPage,
    bytes: usize,
    limit: usize,
    byte_budget: usize,
}

impl LeafPageFill {
    pub fn new(limit: usize, byte_budget: usize) -> Self {
        assert!(limit >= 1, "a leaf page limit is at least 1");
        Self {
            page: LeafPage::default(),
            bytes: 0,
            limit,
            byte_budget,
        }
    }

    /// Offer the next entry of the bucket. `true` if it joined the page and the next may be
    /// offered; `false` if it ended the page (it is dropped and `more` is set): read no
    /// further. The first entry always joins, however wide.
    pub fn push(&mut self, entry: LeafEntry) -> bool {
        assert!(!self.page.more, "an entry was offered to a finished page");
        let bytes = self.bytes + LeafEntry::wire_bytes(entry.obj.as_bytes().len());
        if !self.page.entries.is_empty()
            && (self.page.entries.len() == self.limit || bytes > self.byte_budget)
        {
            self.page.more = true;
            return false;
        }
        self.bytes = bytes;
        self.page.entries.push(entry);
        true
    }

    /// The page: complete if an entry ended it or the bucket ran out.
    pub fn finish(self) -> LeafPage {
        self.page
    }
}

/// The embedder's writes. Every method stages one batch in the caller's transaction, and the
/// transaction commits all of them at once: nothing is visible before commit, and everything
/// is after. A committed transaction that changed any log row stamps them all with one new rev.
///
/// Batches are slices of keys (cheap to clone) or owned payloads; there is no per-key call.
pub trait PartStoreWrite {
    type Tx;

    /// Make sure the parts exist. Membership creates its part too.
    fn ensure_parts(
        &self,
        tx: &mut Self::Tx,
        parts: &[PartKey],
    ) -> impl Future<Output = Res<()>> + Send;
    /// Set objects' payloads. A changed payload re-stamps the object's member rows and promotes
    /// its pending memberships; an unchanged one is a no-op. Unchanged means the same canonical
    /// content (equal [`PayloadDigest`]), so `1` and `1.0` are the same payload and the stored
    /// form is kept.
    fn set_payloads(
        &self,
        tx: &mut Self::Tx,
        payloads: Vec<(ObjKey, ObjPayload)>,
    ) -> impl Future<Output = Res<()>> + Send;
    /// Add objects to parts, `(obj, part)`. An object without a payload is pending in the part.
    fn add_members(
        &self,
        tx: &mut Self::Tx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send;
    /// Remove objects from parts, `(obj, part)`. A live membership leaves a tombstone; a pending
    /// one leaves nothing. The payload stays.
    fn remove_members(
        &self,
        tx: &mut Self::Tx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send;
    /// Drop the payloads of objects that are members of no part (payload laws 1, 2 and 4). An
    /// object with no payload is skipped; one that holds a payload and is a live member of a
    /// part panics, see law 2. Stamps nothing: a part-less object has no live log row, and its
    /// tombstones stay.
    fn drop_payloads(
        &self,
        tx: &mut Self::Tx,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<()>> + Send;
    /// Hard-delete `part`: every row the store keeps for it, with no tombstone and no rev (see
    /// the drop laws in the module docs), ending its [generation](Generation). Dropping a part
    /// the store does not know changes nothing.
    fn drop_part(&self, tx: &mut Self::Tx, part: &PartKey) -> impl Future<Output = Res<()>> + Send;
    /// Mint a new [generation](Generation) for every part the store holds, in one operation, and
    /// change nothing else. An admin operation, not part of a transaction: it takes effect at once
    /// and durably, and changes no log row, so it stamps nothing. Run it after restoring the store
    /// from a backup, whose files carry the generations they had; a store cannot tell a restored
    /// file from a live one by itself, and every client's cursor for every part would otherwise
    /// resume from a position in a log that went back. Clients then restart each part from 0
    /// (`PartLifecycle` law 10).
    fn remint_generations(&self) -> impl Future<Output = Res<()>> + Send;
}

/// The sync client's reads, batched, and its cursor writes.
pub trait PartStoreRead {
    /// The objects' states, in the order asked; `None` for an object with no payload (unknown,
    /// or only pending).
    fn obj_states(
        &self,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send;
    /// The part's bucket summaries, in the order asked; a bucket with no members is the empty
    /// summary.
    fn bucket_summaries(
        &self,
        part: &PartKey,
        ids: &[BuckId],
    ) -> impl Future<Output = Res<Vec<BucketSummary>>> + Send;
    /// The part's live members.
    fn member_count(&self, part: &PartKey) -> impl Future<Output = Res<u64>> + Send;
    /// Objects that hold a payload and are a live member of no part (payload law 3), in key
    /// order, at most `limit`, strictly after `after`: pass the last key returned to page. The
    /// candidates for [`PartStoreWrite::drop_payloads`].
    fn partless_objects(
        &self,
        limit: usize,
        after: Option<&ObjKey>,
    ) -> impl Future<Output = Res<Vec<ObjKey>>> + Send;
}

/// The responder's reads. Every one answers a principal, and every one asks the store's
/// [`AccessPolicy`] and reads under one snapshot (one lock in memory, one read transaction in
/// SQLite), so no change of policy can commit between deciding and reading.
///
/// Access is the policy's *current* verdict, never history: a verdict is not a record of the
/// rows written before it. A revocation cuts the principal off everything of the part at once,
/// rows, buckets and leaves it had not read yet included, and a grant opens the part's whole
/// backlog from the reader's cursor.
///
/// A part the principal may not read and a part the policy does not know answer alike (`None`)
/// wherever the answer goes on the wire, so a refusal never confirms that a part exists; only
/// [`read_authorized`](Self::read_authorized)'s verdicts tell them apart.
///
/// The log as a [`RevSource`](crate::rev::RevSource) is not here: that read is unauthorized and belongs to the store's
/// local consumers (its embedder, indexes, replays), never to a peer. Its rev and its watch
/// are, because they disclose nothing per principal: a responder picks a read's `until` from
/// [`latest_rev`](Self::latest_rev) and waits on [`watch`](Self::watch) for a held round.
pub trait PartStoreServe {
    /// The rev of the last committed transaction: a valid `until` for
    /// [`read_authorized`](Self::read_authorized).
    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send;
    /// A handle on the latest committed rev, moved from the commit path after the commit is
    /// visible to reads (as [`RevSource::watch`](crate::rev::RevSource::watch)).
    fn watch(&self) -> RevWatch;
    /// The store's long-poll hub: polls park on it by [`LogInterest`] and are woken only by
    /// commits that changed one of their interests.
    ///
    /// The store calls [`LongPollHub::committed`] from its commit path, once per commit that
    /// stamped rows and after the commit is visible to reads (as for [`watch`](Self::watch)):
    /// the commit's rev, and for each interest the number of log rows the commit stamped on it
    /// (a member row is one on its part and one on its object). Exactly [`LogKey::interests`] of
    /// the rows stamped, summed; a commit that stamps nothing tells nothing. Every clone is the
    /// same hub.
    fn long_poll(&self) -> LongPollHub<LogInterest>;
    /// The store's [policy](AccessPolicy) changed in a way that may move verdicts of `change`'s
    /// polls from not-served to served (or the other way): every parked poll it concerns wakes
    /// and re-judges. Call it after the change is visible to reads; a write transaction's own
    /// `policy_changed` tells it after the commit. Waking too much is harmless.
    fn policy_changed(&self, change: PolicyChange) {
        self.long_poll().poked(change.interests());
    }
    /// The log rows `principal` may read on `routes` after the `after` cursor and up to `until`, with each route's
    /// verdict and the payloads of the rows' objects, into `page`.
    ///
    /// - A part route is `Permitted` while the policy grants the principal the part, and
    ///   carries the part's member rows only then.
    /// - An object route is `Permitted` while the object is a live member of a part the
    ///   principal may read ([`ReadVerdict`]). It then carries the object's member rows in the
    ///   parts the principal may read, and no others: a row names its part, so handing out a
    ///   row of an unreadable part would disclose that membership. A denied object route
    ///   carries nothing, not even the removal from its last readable part; that part's own
    ///   route carries it.
    /// - [`AuthorizedPage::payloads`] holds the payload of each object with a live row in the
    ///   page, from the same snapshot.
    ///
    /// `after`, `until`, `limits` and the page's shape are
    /// [`RevSource::read`](crate::rev::RevSource::read)'s, except that the window may be empty:
    /// `after` at the end of `until` decides every verdict and reads no row (`rows.through` is the end of `until`). A
    /// responder whose targets are all caught up still owes the client their verdicts (law 7 of
    /// [`replay`](crate::replay)).
    fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> impl Future<Output = Res<()>> + Send;
    /// For each `(part, since)`, the part's summary as `principal` sees it from `since`, in the
    /// order asked; `None` for a part it may not read or the store does not know.
    fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> impl Future<Output = Res<Vec<Option<PartSummary>>>> + Send;
    /// The objects' states as `principal` may see them, in the order asked: the content, and
    /// the live parts it may read. `None` for an object that is not a live member of any part
    /// it may read: content is only ever readable through a part.
    fn readable_obj_states(
        &self,
        principal: &PeerKey,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send;
    /// The part's non-empty buckets changed past `since`, in bucket order, from `from` up to
    /// `to_level`, at most `limit`; `None` for a part `principal` may not read.
    fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> impl Future<Output = Res<Option<Vec<BucketSummary>>>> + Send;
    /// For each `(bucket, after)`, one [`LeafPage`] of the part's members (live and dead) in
    /// that bucket in (deepest bucket, key) order after `after`, in the order asked; a bucket
    /// unchanged past `since` has an empty page. `None` for a part `principal` may not read. One
    /// call answers a whole leaf request, so all its buckets come from one snapshot.
    ///
    /// A page is the **longest prefix** of those members that holds at most `limit` entries
    /// (`limit` is at least 1) and whose entries' [`LeafEntry::wire_bytes`] sum to at most
    /// `byte_budget`, with these two edges. The first entry is always included, however wide
    /// (an empty page reads as the bucket's end). And the page **stops** before the entry that
    /// does not fit instead of skipping it for a narrower one (the next page resumes after the
    /// last entry taken, so a skipped entry would never be read). `more` says whether the
    /// bucket has entries past the page. A store stops reading at the budget: it needs the one
    /// entry that ended the page, to set `more`, and no further.
    fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> impl Future<Output = Res<Option<Vec<LeafPage>>>> + Send;
}

/// How a store holds one [namespace](Namespace) it was opened with.
#[derive(Debug, Clone)]
pub enum Holding<P> {
    /// Remote peers may read the namespace, as `P` decides.
    Served(P),
    /// No remote may read it. The store itself refuses every serving read of it, before any
    /// policy would run, so a local-only namespace has no policy at all.
    LocalOnly,
}

/// A registered namespace's policy: shared, and of any type ([`DynAccessPolicy`]) over the store's
/// snapshot type `Tx`.
pub type SharedPolicy<Tx> = Arc<dyn DynAccessPolicy<Tx>>;

impl<Tx: ?Sized + 'static> Holding<SharedPolicy<Tx>> {
    /// Served under `policy`, whatever its type.
    pub fn served(policy: impl AccessPolicy<Tx> + 'static) -> Self {
        Self::Served(Arc::new(policy))
    }
}

/// A store that holds several [namespaces](Namespace) and answers a serving read of any of them:
/// what `big_automata_rpc`'s service and the in-process servers are built over, one per
/// store however many namespaces it holds.
///
/// A remote request names the namespace it is about, and the host answers with that namespace's
/// serving handle. The answer is total, because a refusal never confirms what a store holds: a
/// namespace the store does not hold, and one it holds local-only, both answer a handle that
/// refuses every read exactly as the store refuses a part it does not know ([`ReadVerdict::UnknownPart`]
/// for a part route, `None` from each of the summary and bucket reads), without asking any policy.
pub trait PartStoreHost: Clone + Send + Sync + 'static {
    type Serve: PartStoreServe + Clone + Send + Sync + 'static;

    fn serve(&self, namespace: &Namespace) -> Self::Serve;
}
