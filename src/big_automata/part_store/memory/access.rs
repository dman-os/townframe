//! Authorization against the store's [policy](AccessPolicy), and [`MemoryAccessRows`], the stock
//! policy: grants kept in a table of their own.
//!
//! The store judges inside its critical section, with a [`MemoryRead`] of the state it is about
//! to read, so a verdict and the page it guards are one snapshot. A policy answers without
//! suspending (see [`AccessPolicy`]); the future of its verdict is polled once.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata_rpc_core::BuckId;
use big_automata_rpc_core::Cursor;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::Generation;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartDirtyCount;
use big_automata_rpc_core::part::PartSummary;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::prelude::Res;

use super::MemoryPartTx;
use super::MemoryRead;
use super::Staged;
use super::State;
use crate::part_store::AccessLevel;
use crate::part_store::AccessPolicy;
use crate::part_store::AuthorizedPage;
use crate::part_store::Judge;
use crate::part_store::LogEntry;
use crate::part_store::LogKey;
use crate::part_store::LogRoutes;
use crate::part_store::PolicyChange;
use crate::part_store::ReadVerdict;
use crate::part_store::Verdict;
use crate::part_store::log_row_bytes;
use crate::rev::Limits;

/// The stock access policy of one namespace: grants as rows of a table of its own, written in the
/// store's write transactions ([`grant`](Self::grant), [`revoke`](Self::revoke)) and applied when
/// the transaction commits, so a rolled-back transaction grants nothing. A grant or revocation
/// that changes a row tells the namespace's parked polls ([`PolicyChange::Principals`]) once it
/// is in place. Clones share the rows.
///
/// A part is `UnknownPart` while the store does not know it; a known part is `Granted` at the
/// level the principal holds or `Denied`.
#[derive(Clone)]
pub struct MemoryAccessRows {
    /// The namespace whose parts these grants are over: one instance per namespace.
    namespace: Namespace,
    /// A `std` mutex, not the store's `surelock` one: a verdict is asked inside the store's
    /// critical section, which a second `surelock` lock cannot be taken in.
    rows: Arc<std::sync::Mutex<BTreeMap<(PartKey, PeerKey), AccessLevel>>>,
}

impl MemoryAccessRows {
    /// No grants yet, over `namespace`'s parts.
    pub fn new(namespace: Namespace) -> Self {
        Self {
            namespace,
            rows: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
        }
    }

    /// Stage granting principals access to parts, `(part, principal, level)`, in `tx`. The parts
    /// become known to the store, as a membership would make them. Granting the level a
    /// principal holds changes nothing.
    pub fn grant(&self, tx: &mut MemoryPartTx, grants: &[(PartKey, PeerKey, AccessLevel)]) {
        tx.staged.push((
            self.namespace.clone(),
            Staged::EnsureParts(grants.iter().map(|(part, ..)| part.clone()).collect()),
        ));
        let (rows, grants) = (self.clone(), grants.to_vec());
        tx.stage_policy(&self.namespace, move || {
            let mut changed = BTreeSet::new();
            rows.with(|rows| {
                for (part, principal, level) in grants {
                    let old = rows.insert((part, principal.clone()), level);
                    if old != Some(level) {
                        changed.insert(principal);
                    }
                }
            });
            (!changed.is_empty()).then(|| PolicyChange::Principals(changed.into_iter().collect()))
        });
    }

    /// Stage revoking principals' access to parts, `(part, principal)`, in `tx`. Revoking
    /// nothing changes nothing.
    pub fn revoke(&self, tx: &mut MemoryPartTx, revokes: &[(PartKey, PeerKey)]) {
        let (rows, revokes) = (self.clone(), revokes.to_vec());
        tx.stage_policy(&self.namespace, move || {
            let mut changed = BTreeSet::new();
            rows.with(|rows| {
                for (part, principal) in revokes {
                    if rows.remove(&(part, principal.clone())).is_some() {
                        changed.insert(principal);
                    }
                }
            });
            (!changed.is_empty()).then(|| PolicyChange::Principals(changed.into_iter().collect()))
        });
    }

    /// A copy that shares nothing with the rows: the access half of a backup.
    pub fn snapshot(&self) -> Self {
        Self {
            namespace: self.namespace.clone(),
            rows: Arc::new(std::sync::Mutex::new(self.with(|rows| rows.clone()))),
        }
    }

    fn with<R>(
        &self,
        inspect: impl FnOnce(&mut BTreeMap<(PartKey, PeerKey), AccessLevel>) -> R,
    ) -> R {
        inspect(&mut self.rows.lock().expect("never held across a panic"))
    }
}

impl<'a> AccessPolicy<MemoryRead<'a>> for MemoryAccessRows {
    fn verdict(
        &self,
        tx: &MemoryRead<'a>,
        part: &PartKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send {
        let verdict = if !tx.knows_part(part) {
            Verdict::UnknownPart
        } else {
            self.with(|rows| rows.get(&(part.clone(), principal.clone())).copied())
                .map_or(Verdict::Denied, Verdict::Granted)
        };
        std::future::ready(Ok(verdict))
    }

    /// The stock rows grant parts, never an object on its own.
    fn object_verdict(
        &self,
        _tx: &MemoryRead<'a>,
        _obj: &ObjKey,
        _principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send {
        std::future::ready(Ok(Verdict::Denied))
    }
}

impl State {
    /// The part's summary as a principal granted it sees it from `since`.
    ///
    /// Counts the part's member rows through the member index (every member with a row, live
    /// or removed), not by scanning the log window.
    pub(super) fn part_summary(&self, part: &PartKey, since: Rev) -> PartSummary {
        let member_changes = self
            .members
            .range((part.clone(), 0, ObjKey::new(&[]))..)
            .take_while(|(member_part, _, _)| member_part == part)
            .filter(|(_, _, obj)| {
                let key = LogKey::Member {
                    obj: obj.clone(),
                    part: part.clone(),
                };
                let (rev, _) = self.log.get(&key).expect(ERROR_IMPOSSIBLE);
                rev > since
            })
            .count() as u64;
        PartSummary {
            generation: self
                .parts
                .get(part)
                .map_or_else(Generation::default, |row| row.generation),
            latest_cursor: self.parts.get(part).map_or(0, |row| row.latest_cursor),
            member_count: self.member_count(part),
            deepest_bucket_level: BuckId::MAX_LEVEL,
            dirty: PartDirtyCount { member_changes },
        }
    }

    /// Every route's verdict first, then the log rows they let through, all against this one
    /// state. A member row passes when the policy grants its part *now*, and it rides a
    /// permitted route: its part's route (permitted exactly when its part is granted), or its
    /// object's route when that route is permitted.
    pub(super) fn read_authorized<'s, P: AccessPolicy<MemoryRead<'s>> + ?Sized>(
        &self,
        judge: &mut Judge<'_, P, MemoryRead<'s>>,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> Res<()> {
        let AuthorizedPage {
            parts,
            generations,
            objects,
            rows,
            payloads,
        } = page;
        parts.clear();
        generations.clear();
        for part in routes.parts.keys() {
            let verdict = ReadVerdict::from(judge.verdict_now(part)?);
            parts.push(verdict);
            generations.push(match (verdict, self.parts.get(part)) {
                (ReadVerdict::Permitted, Some(row)) => row.generation,
                _ => Generation::default(),
            });
        }
        // An object route is permitted by the object's own grant, or by a live part, and the
        // latter carries its rows in every granted part, a removal included: so every part it
        // has a row in is judged, and `judge` holds each verdict for the row filter below. The
        // object's own grant carries its rows in every part.
        objects.clear();
        let mut owned_objects = BTreeSet::new();
        for obj in routes.objects.keys() {
            let owned = judge.object_verdict_now(obj)?.is_granted();
            if owned {
                owned_objects.insert(obj);
            }
            let mut permitted = owned;
            for (part, live) in self.member_rows(obj) {
                permitted |= judge.grants_now(part)? && live;
            }
            objects.push(if permitted {
                ReadVerdict::Permitted
            } else {
                ReadVerdict::Denied
            });
        }
        let readable_objects = routes
            .objects
            .keys()
            .zip(objects.iter())
            .filter(|(_, verdict)| **verdict == ReadVerdict::Permitted)
            .map(|(obj, _)| obj)
            .collect::<BTreeSet<_>>();
        assert!(
            after.rev <= until,
            "read window after {after:?} until {until} runs backwards"
        );
        if after.rev == until && after.key.is_none() {
            // The empty window: verdicts only. The okv read asserts a non-empty window, and
            // there is nothing for it to read anyway.
            assert!(
                until <= self.log.rev(),
                "read until {until} past the committed rev"
            );
            rows.entries.clear();
            rows.through = Cursor::whole(until);
        } else {
            self.log.read_into(
                |key, rev, _value| match key {
                    LogKey::Member { obj, part } => {
                        let (on_part, on_object) = routes.carriers(obj, part, rev);
                        (on_part && judge.judged_grant(part))
                            || (on_object
                                && (owned_objects.contains(obj)
                                    || (readable_objects.contains(obj)
                                        && judge.judged_grant(part))))
                    }
                },
                log_row_bytes,
                after,
                until,
                limits,
                rows,
            );
        }
        self.page_payloads(&rows.entries, payloads);
        Ok(())
    }

    /// The payload of every object with a live row in `entries`, into `payloads` sorted by
    /// object. The keys are gathered and deduplicated first, so each payload is cloned once
    /// however many of the page's rows name its object.
    fn page_payloads(
        &self,
        entries: &[crate::rev::Entry<LogKey, LogEntry>],
        payloads: &mut Vec<(ObjKey, ObjPayload)>,
    ) {
        payloads.clear();
        payloads.extend(
            entries
                .iter()
                .filter(|entry| entry.value.is_some())
                .map(|entry| match &entry.key {
                    LogKey::Member { obj, .. } => (obj.clone(), ObjPayload::Null),
                }),
        );
        payloads.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        payloads.dedup_by(|(left, _), (right, _)| left == right);
        for (obj, payload) in payloads.iter_mut() {
            let row = self
                .objs
                .get(obj)
                .expect("a live membership always has a payload");
            payload.clone_from(&row.payload);
        }
    }
}
