//! The naive part store the laws check backends against.
//!
//! It keeps what was asked for (payloads, intended memberships, grants) and derives the log by
//! brute force: after each write element it recomputes every live log row from scratch and
//! diffs that against the rows before, stamping what changed. Bucket summaries, dirt counts and
//! authorization are recomputed from the log on every question. Small enough to be obviously
//! right, and slow.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::BuckLevel;
use big_automata_rpc_core::Cursor;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::bucket_summary::BucketMemberKind;
use big_automata_rpc_core::bucket_summary::BucketSummary;
use big_automata_rpc_core::bucket_summary::BucketSummaryState;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartDirtyCount;
use big_automata_rpc_core::part::PartSummary;
use big_automata_rpc_core::part::PayloadDigest;
use structstruck::strike;
use utils_rs::default;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::prelude::Res;

use crate::part_store::AccessLevel;
use crate::part_store::AuthorizedPage;
use crate::part_store::LeafEntry;
use crate::part_store::LeafPage;
use crate::part_store::LogEntry;
use crate::part_store::LogKey;
use crate::part_store::LogRoutes;
use crate::part_store::LogSelector;
use crate::part_store::Membership;
use crate::part_store::ObjState;
use crate::part_store::ReadVerdict;
use crate::part_store::log_row_bytes;
use crate::rev::Entry;
use crate::rev::Limits;
use crate::rev::Page;

strike! {
    #[structstruck::each[derive(Debug, Clone, PartialEq, Eq)]]
    /// One batch of a write transaction, as [`PartStoreWrite`](crate::part_store::PartStoreWrite)
    /// takes it.
    pub enum PartWrite {
        EnsureParts(Vec<PartKey>),
        SetPayloads(Vec<(ObjKey, ObjPayload)>),
        AddMembers(Vec<(ObjKey, PartKey)>),
        RemoveMembers(Vec<(ObjKey, PartKey)>),
        DropPayloads(Vec<ObjKey>),
        /// Hard-delete a part ([`PartStoreWrite::drop_part`](crate::part_store::PartStoreWrite)).
        DropPart(PartKey),
        GrantAccess(Vec<(PartKey, PeerKey, AccessLevel)>),
        RevokeAccess(Vec<(PartKey, PeerKey)>),
    }
}

#[derive(Debug, Clone, Default)]
pub struct PartOracle {
    rev: Rev,
    parts: BTreeSet<PartKey>,
    /// The generation of each part the oracle has seen the store answer for, learned by
    /// [`Self::observe_generation`]: the oracle cannot predict a random id, only follow it.
    generations: BTreeMap<PartKey, Generation>,
    /// Every generation a drop or a re-mint ended: a part recreated never takes one back.
    ended: BTreeSet<Generation>,
    payloads: BTreeMap<ObjKey, ObjPayload>,
    /// Memberships asked for and not removed, live or pending.
    intended: BTreeSet<(ObjKey, PartKey)>,
    access: BTreeMap<(PartKey, PeerKey), AccessLevel>,
    /// The collapsed log: each key's last stamp.
    log: BTreeMap<LogKey, (Rev, Option<LogEntry>)>,
}

impl PartOracle {
    /// The store re-minted the generation of every part ([`PartStoreWrite::remint_generations`]).
    pub fn remint(&mut self) {
        // every part has a new generation now, which the store reveals in its summaries
        self.ended
            .extend(std::mem::take(&mut self.generations).into_values());
    }

    pub fn latest_rev(&self) -> Rev {
        self.rev
    }

    /// Whether the oracle holds the part: a membership or a grant made it, and no drop has
    /// ended it since.
    pub fn knows_part(&self, part: &PartKey) -> bool {
        self.parts.contains(part)
    }

    /// Whether the policy grants `principal` the part now: a summary is answered only then.
    pub fn may_read(&self, principal: &PeerKey, part: &PartKey) -> bool {
        self.permits(principal, part)
    }

    /// The store answered that `part` is on `generation`: it must be the one it was on, or a
    /// new one that no earlier life of any part had (generation laws 1 to 3).
    pub fn observe_generation(&mut self, part: &PartKey, generation: Generation) {
        assert_ne!(
            generation,
            Generation::default(),
            "{part} has no generation"
        );
        match self.generations.get(part) {
            Some(known) => assert_eq!(
                *known, generation,
                "{part} changed its generation within one life"
            ),
            None => {
                assert!(
                    !self.ended.contains(&generation),
                    "{part} took a generation a drop ended"
                );
                assert!(
                    !self.generations.values().any(|held| *held == generation),
                    "{part} shares its generation with another part"
                );
                self.generations.insert(part.clone(), generation);
            }
        }
    }

    /// Teach the oracle the generation of every part it holds that some principal may read (the
    /// store reveals it only in a summary), which checks generation laws 1 to 3 as it goes: one
    /// life keeps its generation, and a new life never repeats an ended one. A mirror calls it
    /// after each commit it mirrors, before it compares summaries.
    pub async fn learn_generations<S: crate::part_store::PartStoreServe>(
        &mut self,
        store: &S,
    ) -> Res<()> {
        for part in self.parts.clone() {
            let Some((_, principal)) = self.access.keys().find(|(held, _)| *held == part) else {
                continue;
            };
            let principal = principal.clone();
            let [summary] = store
                .part_summaries(&principal, &[(part.clone(), 0)])
                .await?
                .try_into()
                .expect("one summary per part asked");
            let summary = summary.expect("the oracle grants the part, so the store answers for it");
            self.observe_generation(&part, summary.generation);
        }
        Ok(())
    }

    /// The part's generation, if the store has been seen answering for it in this life.
    pub fn generation(&self, part: &PartKey) -> Option<Generation> {
        self.generations.get(part).copied()
    }

    /// The live rows the asked-for state implies, with the membership values the log holds
    /// (a membership that is not live yet goes live at `rev`).
    fn live_rows(&self, rev: Rev) -> BTreeMap<LogKey, LogEntry> {
        let mut rows = BTreeMap::new();
        for (obj, part) in &self.intended {
            if self.payloads.contains_key(obj) {
                let key = LogKey::Member {
                    obj: obj.clone(),
                    part: part.clone(),
                };
                let added_at = match self.log.get(&key) {
                    Some((_, Some(LogEntry::Member(membership)))) => membership.added_at,
                    _ => rev,
                };
                rows.insert(key, LogEntry::Member(Membership { added_at }));
            }
        }
        rows
    }

    /// Apply one write element at `rev` and stamp the rows it changed. `content` names an
    /// object whose payload changed, whose live rows are re-stamped even though their values
    /// stay.
    fn step(&mut self, rev: Rev, change: impl FnOnce(&mut Self) -> Option<ObjKey>) -> bool {
        let before = self.live_rows(rev);
        let content = change(self);
        let after = self.live_rows(rev);
        let mut stamped = false;
        for (key, value) in &after {
            let restamp = matches!(
                (key, &content),
                (LogKey::Member { obj, .. }, Some(changed)) if obj == changed
            );
            if before.get(key) != Some(value) || restamp {
                self.log.insert(key.clone(), (rev, Some(value.clone())));
                stamped = true;
            }
        }
        for key in before.keys() {
            if !after.contains_key(key) {
                self.log.insert(key.clone(), (rev, None));
                stamped = true;
            }
        }
        if stamped {
            for key in after.keys().chain(before.keys()) {
                let LogKey::Member { part, .. } = key;
                self.parts.insert(part.clone());
            }
        }
        stamped
    }

    /// Record a committed transaction and return the rev it stamped, if any row changed.
    pub fn commit(&mut self, writes: Vec<PartWrite>) -> Option<Rev> {
        let rev = self.rev + 1;
        let mut stamped = false;
        for write in writes {
            match write {
                PartWrite::EnsureParts(parts) => self.parts.extend(parts),
                PartWrite::SetPayloads(payloads) => {
                    for (obj, payload) in payloads {
                        stamped |= self.step(rev, |oracle| {
                            // unchanged means the same canonical content, as the digest sees it
                            let digest = |payload: &ObjPayload| {
                                PayloadDigest::of(payload)
                                    .expect("generated payloads are canonical")
                            };
                            if oracle.payloads.get(&obj).map(digest) == Some(digest(&payload)) {
                                return None;
                            }
                            oracle.payloads.insert(obj.clone(), payload);
                            Some(obj)
                        });
                    }
                }
                PartWrite::AddMembers(members) => {
                    for (obj, part) in members {
                        stamped |= self.step(rev, |oracle| {
                            oracle.parts.insert(part.clone());
                            oracle.intended.insert((obj, part));
                            None
                        });
                    }
                }
                PartWrite::RemoveMembers(members) => {
                    for member in members {
                        stamped |= self.step(rev, |oracle| {
                            oracle.intended.remove(&member);
                            None
                        });
                    }
                }
                PartWrite::DropPayloads(objs) => {
                    for obj in objs {
                        // no payload to drop; a stamp is never the result: a part-less object
                        // has no live row
                        stamped |= self.step(rev, |oracle| {
                            if oracle.payloads.contains_key(&obj) {
                                assert!(
                                    oracle.live_parts_of(&obj).is_empty(),
                                    "dropped the payload of {obj}, which is still a live member \
                                     of a part: remove it from every part first"
                                );
                                oracle.payloads.remove(&obj);
                            }
                            None
                        });
                    }
                }
                PartWrite::DropPart(part) => {
                    // No tombstone and no rev: every row of the part is forgotten, and the
                    // objects stay. Grants are the policy's and stay too.
                    self.intended
                        .retain(|(_, member_part)| *member_part != part);
                    self.log
                        .retain(|LogKey::Member { part: row_part, .. }, _| *row_part != part);
                    self.parts.remove(&part);
                    if let Some(ended) = self.generations.remove(&part) {
                        self.ended.insert(ended);
                    }
                }
                // The policy's writes stamp no row: the log is membership only.
                PartWrite::GrantAccess(grants) => {
                    for (part, principal, level) in grants {
                        self.parts.insert(part.clone());
                        self.access.insert((part, principal), level);
                    }
                }
                PartWrite::RevokeAccess(revokes) => {
                    for revoke in revokes {
                        self.access.remove(&revoke);
                    }
                }
            }
        }
        // A transaction that dropped a part after stamping rows of it stamped nothing of them.
        let stamped = stamped && self.log.values().any(|(row_rev, _)| *row_rev == rev);
        if stamped {
            self.rev = rev;
        }
        stamped.then_some(rev)
    }

    /// With a payload, the content and the live parts; without, the parts it was added to,
    /// which are all still pending.
    pub fn obj_state(&self, obj: &ObjKey) -> Option<ObjState> {
        match self.payloads.get(obj) {
            Some(payload) => Some(ObjState {
                content: Some((
                    payload.clone(),
                    PayloadDigest::of(payload).expect("generated payloads are canonical"),
                )),
                parts: self.live_parts_of(obj),
            }),
            None => {
                let pending = self
                    .intended
                    .iter()
                    .filter(|(intended_obj, _)| intended_obj == obj)
                    .map(|(_, part)| part.clone())
                    .collect::<BTreeSet<_>>();
                (!pending.is_empty()).then_some(ObjState {
                    content: None,
                    parts: pending,
                })
            }
        }
    }

    /// Objects with a payload and no live member row, after `after`, at most `limit`.
    pub fn partless_objects(&self, limit: usize, after: Option<&ObjKey>) -> Vec<ObjKey> {
        self.payloads
            .keys()
            .filter(|obj| after.is_none_or(|after| *obj > after))
            .filter(|obj| self.live_parts_of(obj).is_empty())
            .take(limit)
            .cloned()
            .collect()
    }

    /// `writes` with the drops that would be a caller bug removed (law 2): an object that
    /// holds a payload and is still a member when its drop comes, in the transaction's order.
    pub fn without_member_drops(&self, writes: Vec<PartWrite>) -> Vec<PartWrite> {
        let mut probe = self.clone();
        writes
            .into_iter()
            .map(|write| {
                let write = match write {
                    PartWrite::DropPayloads(objs) => PartWrite::DropPayloads(
                        objs.into_iter()
                            .filter(|obj| {
                                !probe.payloads.contains_key(obj)
                                    || probe.live_parts_of(obj).is_empty()
                            })
                            .collect(),
                    ),
                    other => other,
                };
                probe.commit(vec![write.clone()]);
                write
            })
            .collect()
    }

    /// The object's state cut down to the live parts `principal` may read; `None` without one.
    pub fn readable_obj_state(&self, principal: &PeerKey, obj: &ObjKey) -> Option<ObjState> {
        let mut state = self.obj_state(obj)?;
        state.content.as_ref()?;
        state.parts.retain(|part| self.permits(principal, part));
        (!state.parts.is_empty()).then_some(state)
    }

    fn live_parts_of(&self, obj: &ObjKey) -> BTreeSet<PartKey> {
        self.log
            .iter()
            .filter_map(|(key, (_, value))| match (key, value) {
                (LogKey::Member { obj: row_obj, part }, Some(_)) if row_obj == obj => {
                    Some(part.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// Every member row of `part`, live or removed, with its rev.
    fn member_rows<'a>(
        &'a self,
        part: &'a PartKey,
    ) -> impl Iterator<Item = (&'a ObjKey, Rev, bool)> + 'a {
        self.log
            .iter()
            .filter_map(move |(key, (rev, value))| match key {
                LogKey::Member {
                    obj,
                    part: row_part,
                } if row_part == part => Some((obj, *rev, value.is_some())),
                _ => None,
            })
    }

    /// Every bucket of `part` recomputed from the log: each member row added from nothing, in
    /// rev order, so a bucket's `changed_at` is its latest member row.
    pub fn buckets(&self, part: &PartKey) -> BTreeMap<BuckId, BucketSummaryState> {
        let mut rows = self.member_rows(part).collect::<Vec<_>>();
        rows.sort_by_key(|(obj, rev, _)| (*rev, (*obj).clone()));
        let mut buckets = BTreeMap::<BuckId, BucketSummaryState>::new();
        for (obj, rev, live) in rows {
            let kind = if live {
                BucketMemberKind::Live(
                    PayloadDigest::of(&self.payloads[obj]).expect(ERROR_IMPOSSIBLE),
                )
            } else {
                BucketMemberKind::Dead
            };
            let deepest = BuckId::deepest_from_obj_key(obj);
            for level in 0..=BuckId::MAX_LEVEL {
                let buck = deepest.to_level(level);
                buckets.entry(buck).or_default().apply_transition(
                    buck,
                    obj.clone(),
                    rev,
                    BucketMemberKind::Absent,
                    kind,
                );
            }
        }
        buckets
    }

    pub fn bucket_summary(&self, part: &PartKey, id: BuckId) -> BucketSummary {
        self.buckets(part)
            .get(&id)
            .cloned()
            .unwrap_or_default()
            .summary(id)
    }

    pub fn member_count(&self, part: &PartKey) -> u64 {
        self.member_rows(part).filter(|(_, _, live)| *live).count() as u64
    }

    /// `None` when `principal` may not read the part.
    pub fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> Option<Vec<BucketSummary>> {
        self.permits(principal, part).then(|| {
            self.buckets(part)
                .into_iter()
                .filter(|(id, state)| {
                    *id >= from && id.level() <= to_level && state.changed_at() > since
                })
                .map(|(id, state)| state.summary(id))
                .take(limit)
                .collect()
        })
    }

    /// `None` when `principal` may not read the part.
    pub fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> Option<Vec<LeafPage>> {
        self.permits(principal, part).then(|| {
            bucks
                .iter()
                .map(|(buck, after)| {
                    if self.bucket_summary(part, *buck).changed_at <= since {
                        return default();
                    }
                    // Every member, then the prefix by the law's words: take entries one by one
                    // until the limit or the entry that would take the page past the budget,
                    // and never fewer than one.
                    let all = self.members_of(part, *buck, after.as_ref(), usize::MAX);
                    let mut len = 0;
                    let mut bytes = 0;
                    while len < all.len() && len < limit {
                        bytes += LeafEntry::wire_bytes(all[len].obj.as_bytes().len());
                        if len > 0 && bytes > byte_budget {
                            break;
                        }
                        len += 1;
                    }
                    LeafPage {
                        more: len < all.len(),
                        entries: all[..len].to_vec(),
                    }
                })
                .collect()
        })
    }

    /// The part's members (live and dead) in `buck` after `after`, at most `limit`, whoever
    /// asks.
    pub fn members_of(
        &self,
        part: &PartKey,
        buck: BuckId,
        after: Option<&ObjKey>,
        limit: usize,
    ) -> Vec<LeafEntry> {
        let mut rows = self
            .member_rows(part)
            .filter(|(obj, _, _)| BuckId::deepest_from_obj_key(obj).to_level(buck.level()) == buck)
            .map(|(obj, _, live)| (BuckId::deepest_from_obj_key(obj).index(), obj.clone(), live))
            .collect::<Vec<_>>();
        rows.sort();
        let after = after.map(|after| (BuckId::deepest_from_obj_key(after).index(), after.clone()));
        rows.into_iter()
            .filter(|(index, obj, _)| {
                after
                    .as_ref()
                    .is_none_or(|after| (*index, obj) > (after.0, &after.1))
            })
            .take(limit)
            .map(|(_, obj, live)| LeafEntry {
                live: live
                    .then(|| PayloadDigest::of(&self.payloads[&obj]).expect(ERROR_IMPOSSIBLE)),
                obj,
            })
            .collect()
    }

    /// Whether the stock policy grants the part: a grant on a part the store holds. Grants
    /// outlive a drop (they are the policy's, not the part's) but a dropped part is unknown.
    fn permits(&self, principal: &PeerKey, part: &PartKey) -> bool {
        self.parts.contains(part) && self.access.contains_key(&(part.clone(), principal.clone()))
    }

    fn read_verdict(&self, principal: &PeerKey, part: &PartKey) -> ReadVerdict {
        if !self.parts.contains(part) {
            ReadVerdict::UnknownPart
        } else if self.permits(principal, part) {
            ReadVerdict::Permitted
        } else {
            ReadVerdict::Denied
        }
    }

    fn readable_parts_of(&self, principal: &PeerKey, obj: &ObjKey) -> Vec<PartKey> {
        self.live_parts_of(obj)
            .into_iter()
            .filter(|part| self.permits(principal, part))
            .collect()
    }

    /// `None` when `principal` may not read the part.
    pub fn part_summary(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        since: Rev,
    ) -> Option<PartSummary> {
        self.may_read(principal, part).then(|| PartSummary {
            generation: self.generation(part).unwrap_or_default(),
            latest_cursor: self
                .member_rows(part)
                .map(|(_, rev, _)| rev)
                .max()
                .unwrap_or(0),
            member_count: self.member_count(part),
            deepest_bucket_level: BuckId::MAX_LEVEL,
            dirty: PartDirtyCount {
                member_changes: self
                    .member_rows(part)
                    .filter(|(_, rev, _)| *rev > since)
                    .count() as u64,
            },
        })
    }

    /// The current live memberships.
    pub fn live_members(&self) -> BTreeSet<(ObjKey, PartKey)> {
        self.intended
            .iter()
            .filter(|(obj, _)| self.payloads.contains_key(obj))
            .cloned()
            .collect()
    }

    /// The current grants.
    pub fn grants(&self) -> &BTreeMap<(PartKey, PeerKey), AccessLevel> {
        &self.access
    }

    /// What a read of the log must return: the selected rows after `after` and up to `until`, in
    /// `(rev, key)` order, cut after the last row that fits the limits.
    pub fn read(
        &self,
        selector: &LogSelector,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> Page<LogKey, LogEntry> {
        self.read_where(after, until, limits, |key, rev| selector.selects(key, rev))
    }

    /// What an authorized read must return, by brute force: the verdicts from current access,
    /// then the plain read of only the routes those verdicts permit, with every row of a part
    /// the principal cannot read now filtered out, and the current payload of each object with
    /// a live row. An empty window (`after` the end of `until`) reads the verdicts and no row.
    pub fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> AuthorizedPage {
        let object_permitted = |obj: &ObjKey| !self.readable_parts_of(principal, obj).is_empty();
        let permitted = LogSelector::Routes(LogRoutes {
            parts: routes
                .parts
                .iter()
                .filter(|(part, _)| self.permits(principal, part))
                .map(|(part, bound)| (part.clone(), bound.clone()))
                .collect(),
            objects: routes
                .objects
                .iter()
                .filter(|(obj, _)| object_permitted(obj))
                .map(|(obj, bound)| (obj.clone(), bound.clone()))
                .collect(),
        });
        let rows = self.read_where(after, until, limits, |key, rev| {
            let LogKey::Member { part, .. } = key;
            let readable_part = self.permits(principal, part);
            readable_part && permitted.selects(key, rev)
        });
        let payloads = rows
            .entries
            .iter()
            .filter(|entry| entry.value.is_some())
            .map(|entry| match &entry.key {
                LogKey::Member { obj, .. } => (obj.clone(), self.payloads[obj].clone()),
            })
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .collect();
        AuthorizedPage {
            parts: routes
                .parts
                .keys()
                .map(|part| self.read_verdict(principal, part))
                .collect(),
            generations: routes
                .parts
                .keys()
                .map(|part| match self.read_verdict(principal, part) {
                    ReadVerdict::Permitted => self.generation(part).unwrap_or_default(),
                    _ => Generation::default(),
                })
                .collect(),
            objects: routes
                .objects
                .keys()
                .map(|obj| {
                    if object_permitted(obj) {
                        ReadVerdict::Permitted
                    } else {
                        ReadVerdict::Denied
                    }
                })
                .collect(),
            rows,
            payloads,
        }
    }

    /// The rows `selects(key, rev)` keeps after `after` and up to `until`, in `(rev, key)` order,
    /// cut after the last row that fits the limits.
    fn read_where(
        &self,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        selects: impl Fn(&LogKey, Rev) -> bool,
    ) -> Page<LogKey, LogEntry> {
        let mut window = self
            .log
            .iter()
            .filter(|(key, (rev, _))| {
                *rev <= until && after.precedes(*rev, key) && selects(key, *rev)
            })
            .map(|(key, (rev, value))| Entry {
                key: key.clone(),
                rev: *rev,
                value: value.clone(),
            })
            .collect::<Vec<_>>();
        window.sort_by(|left, right| (left.rev, &left.key).cmp(&(right.rev, &right.key)));
        let max_bytes = limits.max_bytes.map_or(usize::MAX, NonZeroUsize::get);
        let mut taken = 0;
        let mut bytes = 0usize;
        for entry in &window {
            let cost = log_row_bytes(&entry.key, entry.value.as_ref());
            if taken > 0
                && (taken == limits.max_entries.get() || bytes.saturating_add(cost) > max_bytes)
            {
                break;
            }
            taken += 1;
            bytes = bytes.saturating_add(cost);
        }
        let through = match window.get(taken) {
            None => Cursor::whole(until),
            Some(next) => {
                let last = &window[taken - 1];
                if next.rev == last.rev {
                    Cursor::within(last.rev, last.key.clone())
                } else {
                    Cursor::whole(last.rev)
                }
            }
        };
        window.truncate(taken);
        Page {
            entries: window,
            through,
        }
    }
}
