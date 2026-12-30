//! Offline editorial laws, assuming both editors are authorized. No authority cut or wire format.
//!
//! 1. Each delist adds a distinct veto, even if already hidden. The positive entry survives.
//! 2. Add reverses just the observed vetoes for its target. A signed removal identifies both
//!    the reversing editor and the veto signature it supersedes.
//! 3. Merge order and redelivery don't matter. Occurrences follow the history, not the source ID.

use big_cabinet_core::dmeta::ClaimOperation;
use big_cabinet_core::dmeta::signature_id;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use ed25519_dalek::Signer;
use ed25519_dalek::SigningKey;

use super::*;

#[test]
fn signed_add_removes_only_observed_veto_slots() {
    let mut alice = Replica::new();
    alice.add(ALICE, DOC);
    alice.add(ALICE, OTHER);
    alice.hide(ALICE, FIRST);
    let mut bob = alice.fork();

    alice.hide(ALICE, AGAIN);
    alice.hide(ALICE, UNRELATED);
    alice.add(ALICE, DOC);
    assert!(alice.oracle.listed(DOC));
    assert!(!alice.oracle.listed(OTHER));

    bob.hide(BOB, OFFLINE);
    let mut merged = alice.merge_both_ways(&bob);
    assert_eq!(merged.oracle.active(DOC), BTreeSet::from([OFFLINE]));
    assert!(!merged.oracle.listed(DOC));

    // A new source carries the old history. Reversing Bob's veto there must still
    // name that very occurrence; replaying Bob's old history cannot resurrect it.
    merged.source = DocId::new([42; 32]);
    merged.add(ALICE, DOC);
    let replayed = merged.merge_both_ways(&bob);
    assert!(replayed.oracle.listed(DOC));
    assert_eq!(replayed.oracle.active(OTHER), BTreeSet::from([UNRELATED]));
}

#[test]
fn concurrent_adds_reverse_a_common_veto_but_not_a_later_hide() {
    let mut alice = Replica::new();
    alice.add(ALICE, DOC);
    alice.hide(ALICE, FIRST);
    let mut bob = alice.fork();
    alice.add(ALICE, DOC);
    bob.add(BOB, DOC);
    bob.hide(BOB, OFFLINE);
    alice.hide(ALICE, AGAIN);

    let mut merged = alice.merge_both_ways(&bob);
    assert_eq!(merged.oracle.active(DOC), BTreeSet::from([AGAIN, OFFLINE]));
    let heads = merged.doc.get_heads();
    let gate = Gate::new(&merged.doc, &heads);
    assert!(matches!(
        gate.verify(&veto(FIRST)),
        Verdict::Accepted { native: None, authors, .. } if authors.len() == 2
    ));
    merged.add(BOB, DOC);
    assert!(merged.oracle.listed(DOC));
    let heads = merged.doc.get_heads();
    merged.add(ALICE, DOC);
    assert_eq!(merged.doc.get_heads(), heads, "nothing left to reverse");
}

type Target = &'static str;
type Veto = (Target, u8);
const DOC: Target = "doc";
const OTHER: Target = "other";
const ALICE: u8 = 1;
const BOB: u8 = 2;

// The entire test alphabet, including slots unseen on either fork. Nonces are
// supplied by the trace, not allocated by counting a replica's current vetoes.
const FIRST: Veto = (DOC, 1);
const AGAIN: Veto = (DOC, 2);
const OFFLINE: Veto = (DOC, 3);
const UNRELATED: Veto = (OTHER, 1);
const VETOES: [Veto; 4] = [FIRST, AGAIN, OFFLINE, UNRELATED];

#[derive(Clone, Default)]
struct Oracle {
    entries: BTreeSet<Target>,
    hides: BTreeSet<Veto>,
    reversed: BTreeSet<Veto>,
}

impl Oracle {
    fn active(&self, target: Target) -> BTreeSet<Veto> {
        self.hides
            .difference(&self.reversed)
            .copied()
            .filter(|&(doc, _)| doc == target)
            .collect()
    }

    fn listed(&self, target: Target) -> bool {
        self.entries.contains(target) && self.active(target).is_empty()
    }

    fn hide(&mut self, occurrence: Veto) {
        assert!(self.hides.insert(occurrence), "delist needs a fresh ID");
    }

    fn add(&mut self, target: Target) {
        self.entries.insert(target);
        self.reversed.extend(self.active(target));
    }

    fn merge(&mut self, other: &Self) {
        self.entries.extend(&other.entries);
        self.hides.extend(&other.hides);
        self.reversed.extend(&other.reversed);
    }
}

struct Replica {
    doc: Automerge,
    source: DocId,
    oracle: Oracle,
}

// Like the original experiment, borrow an existing signed payload for every
// slot. Only the key and Set/Remove matter here, not the stated access.
fn entry(target: Target) -> DatumKey {
    DatumKey::from_text(DrawerDocEntry::ID, target).unwrap()
}

fn veto((target, nonce): Veto) -> DatumKey {
    DatumKey::from_text(DrawerDocEntry::ID, format!("{target}-veto-{nonce}")).unwrap()
}

impl Replica {
    fn new() -> Self {
        Self {
            doc: Automerge::new(),
            source: DocId::new([41; 32]),
            oracle: Oracle::default(),
        }
    }

    fn fork(&self) -> Self {
        Self {
            doc: self.doc.fork(),
            source: self.source.clone(),
            oracle: self.oracle.clone(),
        }
    }

    fn hide(&mut self, by: u8, occurrence: Veto) {
        assert!(VETOES.contains(&occurrence), "outside the test alphabet");
        self.oracle.hide(occurrence);
        self.write(by, veto(occurrence), BTreeSet::new());
        self.check();
    }

    fn add(&mut self, by: u8, target: Target) {
        let observed = VETOES
            .into_iter()
            .filter(|&(doc, _)| doc == target)
            .map(veto)
            .filter(|key| self.read(key) == Some(ClaimOperation::Set))
            .collect();
        self.write(by, entry(target), observed);
        self.oracle.add(target);
        self.check();
    }

    fn read(&self, key: &DatumKey) -> Option<ClaimOperation> {
        match Gate::new(&self.doc, &self.doc.get_heads()).verify(key) {
            Verdict::Accepted {
                native: Some(_), ..
            } => Some(ClaimOperation::Set),
            Verdict::Accepted { datum_heads, .. } => {
                (!datum_heads.is_empty()).then_some(ClaimOperation::Remove)
            }
            other => panic!("{key}: {other:?}"),
        }
    }

    fn check(&self) {
        for target in [DOC, OTHER] {
            let expected = self
                .oracle
                .entries
                .contains(target)
                .then_some(ClaimOperation::Set);
            assert_eq!(self.read(&entry(target)), expected, "{target}");
        }
        for occurrence in VETOES {
            let expected = if self.oracle.reversed.contains(&occurrence) {
                Some(ClaimOperation::Remove)
            } else {
                self.oracle
                    .hides
                    .contains(&occurrence)
                    .then_some(ClaimOperation::Set)
            };
            assert_eq!(self.read(&veto(occurrence)), expected, "{occurrence:?}");
        }
    }

    // The production draft, codec and gate, but local test keys instead of a Hive.
    fn write(&mut self, by: u8, key: DatumKey, remove: BTreeSet<DatumKey>) {
        let device = SigningKey::from_bytes(&[by; 32]);
        let id = IndividualId::try_from(device.verifying_key()).unwrap();
        let sign = |bytes: &[u8]| {
            SignatureBytes::try_from(device.sign(bytes).to_bytes().as_slice()).unwrap()
        };
        self.doc.set_actor(doc_actor(&id.to_bytes(), &self.source));
        let value = serde_json::to_value(DrawerDocEntry::new(DrawerAccess::Read)).unwrap();
        let draft = Draft::new(id, id, vec![(key, value)], remove)
            .unwrap()
            .against(&self.doc)
            .unwrap();
        if draft.set.is_empty() && draft.remove.is_empty() {
            return;
        }
        let attribution = Attribution {
            issuer: draft.issuer,
            actor_uuid: draft.actor.unwrap_or_default(),
            pubkey: draft.public_key,
            actor_url: draft.url,
        };
        let certificate = attribution
            .certificate(sign(&attribution.signing_bytes().unwrap()))
            .unwrap();
        let actor = Actor {
            certificate,
            actor_id: attribution.actor_uuid,
            public_key: attribution.pubkey,
            url: attribution.actor_url,
            parent_actor_id: None,
        };
        let mut plan = Plan::change_datums(
            self.source.clone(),
            id,
            actor,
            draft.set,
            draft.remove,
            draft.predecessors,
        );
        let mut tx = self.doc.transaction();
        let claims = CODEC.stage(&mut tx, &mut plan, None).unwrap();
        tx.rollback();
        let signed = claims
            .iter()
            .map(|(key, claim)| (key.clone(), sign(&claim.signing_bytes().unwrap())))
            .collect();
        let mut tx = self.doc.transaction();
        CODEC
            .stage(&mut tx, &mut plan, Some((&claims, &signed)))
            .unwrap();
        tx.commit();

        // A deletion alone is not evidence of a reversal. Check each new claim
        // before concurrent edits can contribute additional signatures.
        for key in claims.keys() {
            let at = |heads: &[ChangeHash]| {
                let mut entries =
                    reconstruct_current_claims(&self.doc, key, heads, HistoryBudget::default())
                        .unwrap();
                assert_eq!(entries.len(), 1, "{key}");
                let ClaimHistoryResult::Accepted(claim) = entries.pop().unwrap().result else {
                    panic!("invalid signature on {key}")
                };
                claim
            };
            let current = at(&self.doc.get_heads());
            assert_eq!(current.actor_public_key.as_bytes(), &id.to_bytes());
            assert_eq!(current.claim.origin_document, self.source);
            if current.claim.operation == ClaimOperation::Remove {
                let observed = at(&current.introduction.parents);
                assert_eq!(observed.claim.operation, ClaimOperation::Set);
                let predecessor =
                    signature_id(&observed.actor_public_key, &observed.signature.signature);
                assert_eq!(current.claim.predecessors, [predecessor]);
            }
        }
    }

    fn merge_both_ways(&self, other: &Self) -> Self {
        let merge = |base: &Self, peer: &Self| {
            let mut merged = base.fork();
            merged.doc.merge(&mut peer.doc.fork()).unwrap();
            merged.oracle.merge(&peer.oracle);
            merged.check();

            let heads = merged.doc.get_heads();
            merged.doc.apply_changes(peer.doc.get_changes(&[])).unwrap();
            assert_eq!(merged.doc.get_heads(), heads);
            merged.check();
            merged
        };
        let left = merge(self, other);
        let right = merge(other, self);
        assert_eq!(left.doc.get_heads(), right.doc.get_heads());
        left
    }
}
