//! Ledger section 4: the listing replaces the Automerge roster, derived from the graph using the
//! current standing of each signer.
//!
//! Entries are owned docs (rooted in the Drawer) attested by a current contributor, plus shared
//! docs supplied into Shared by a current contributor, minus docs a current curator delegated to
//! Delisted. A contributor holds at least Edit over the Drawer; a curator has standing in
//! Curators (owners and member managers have it through nesting).

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyline::power::Power::Edit;
use keyline::power::Power::Read;
use keyline::power::Power::{self};

use super::scenario::P;
use super::scenario::Scenario;
use super::scenario::scenario;
use super::standard::Drawer;
use super::standard::owned_doc;
use super::standard::standard;

impl Scenario {
    /// The drawer's entries by the section 4 rule. Liveness comes from the evaluator, and each
    /// signer's standing from one standing query per distinct signer.
    pub(crate) fn listing(&self, d: &Drawer) -> BTreeSet<P> {
        let live: Vec<(P, P, P, Power)> = self.live_grants().collect();
        let mut standing = BTreeMap::new();
        let mut holds = |who: P, over: P, at_least: Power| {
            let held = standing
                .entry(who)
                .or_insert_with(|| self.graph.standing_over(keyline::test_utils::id(who.0)))
                .live
                .get(&keyline::test_utils::id(over.0))
                .copied();
            held.is_some_and(|held| held >= at_least)
        };
        let mut entries = BTreeSet::new();
        for &(signer, audience, doc, _) in &live {
            let attests_owned = audience == d.drawer
                && signer != doc
                && live
                    .iter()
                    .any(|&(i, a, s, _)| i == doc && a == d.drawer && s == doc);
            let supplies_shared = audience == d.shared && doc != d.shared;
            if (attests_owned || supplies_shared) && holds(signer, d.drawer, Edit) {
                entries.insert(doc);
            }
        }
        for &(curator, audience, doc, _) in &live {
            if audience == d.delisted && holds(curator, d.curators, Edit) {
                entries.remove(&doc);
            }
        }
        entries
    }

    #[track_caller]
    pub(crate) fn assert_listing(&self, d: &Drawer, expected: &[P], note: &str) {
        assert_eq!(
            self.listing(d),
            expected.iter().copied().collect::<BTreeSet<_>>(),
            "{note}"
        );
    }
}

/// Q7 under the rule: a stranger's doc is reached by members, and never listed.
#[test]
fn a_strangers_doc_is_reached_but_not_listed() {
    let mut s = scenario!("Listing: a stranger's doc is reached, not listed");
    let d = standard(&mut s);
    let [eve] = s.cast(["Eve"]);
    let (mine, _) = owned_doc(&mut s, &d, "OurDoc");
    s.grant(
        d.bob,
        d.drawer,
        mine,
        Read,
        "Bob attests OurDoc: he is a current contributor",
    );
    let (theirs, _) = owned_doc(&mut s, &d, "StrangerDoc");
    s.assert_power(
        theirs,
        d.carol,
        Some(Read),
        "members reach the stranger's doc (Q7)",
    );
    s.assert_listing(
        &d,
        &[mine],
        "attested by a contributor: listed; rooted by a stranger: not",
    );

    s.grant(
        theirs,
        eve,
        theirs,
        Edit,
        "the stranger also roots the doc in her own key",
    );
    let own = s.grant(
        eve,
        d.drawer,
        theirs,
        Read,
        "the stranger attests her own doc",
    );
    s.assert_live(
        own,
        "the attestation is grounded in her own standing over the doc",
    );
    s.assert_listing(
        &d,
        &[mine],
        "a stranger holds no standing in the drawer, so her attestation does not count",
    );

    s.grant(
        d.carol,
        d.drawer,
        theirs,
        Read,
        "Carol, a Read member, attests it",
    );
    s.assert_listing(&d, &[mine], "a Read member is not a contributor");

    s.grant(d.bob, d.drawer, theirs, Read, "Bob attests it");
    s.assert_listing(
        &d,
        &[mine, theirs],
        "a current contributor's attestation lists it",
    );
    s.finish();
}

/// A contributor's removal: their attestation of an owned doc lapses with their standing, and
/// their supply of a shared doc survives in the graph (Q1) but no longer counts. A survivor can
/// re-attest the owned doc. A re-supply of the shared doc rides Bob's supply, so it lists until Bob pulls it.
#[test]
fn a_removed_contributors_entries_leave_the_listing() {
    let mut s = scenario!("Listing: a contributor's removal");
    let d = standard(&mut s);
    let (owned, _) = owned_doc(&mut s, &d, "BobsOwnedDoc");
    let attestation = s.grant(
        d.bob,
        d.drawer,
        owned,
        Read,
        "Bob attests the doc he created",
    );
    let [bob_doc] = s.cast(["BobsOwnDoc"]);
    s.grant(
        bob_doc,
        d.bob,
        bob_doc,
        Edit,
        "root edge: a doc of Bob's own realm",
    );
    let supply = s.grant(d.bob, d.shared, bob_doc, Edit, "Bob shares it into Shared");
    s.assert_listing(
        &d,
        &[owned, bob_doc],
        "both entries count while Bob contributes",
    );

    s.revoke(d.alice, d.bob_in, "a member manager removes Bob");
    s.assert_dead(
        attestation,
        "the attestation rode Bob's standing in the drawer",
    );
    s.assert_live(
        supply,
        "the supply rides his standing over his own doc (Q1)",
    );
    s.assert_listing(
        &d,
        &[],
        "neither entry counts: its signer is no longer a contributor",
    );

    s.grant(
        d.alice,
        d.drawer,
        owned,
        Read,
        "a survivor re-attests the owned doc",
    );
    s.assert_listing(
        &d,
        &[owned],
        "owned docs recover: every member has an independent route",
    );
    s.assert_power(
        bob_doc,
        d.alice,
        Some(Edit),
        "Alice still reaches the shared doc, through Bob's supply",
    );
    let resupply = s.grant(
        d.alice,
        d.shared,
        bob_doc,
        Edit,
        "a survivor re-supplies it",
    );
    s.assert_listing(
        &d,
        &[owned, bob_doc],
        "listed again, signed by a current contributor",
    );
    s.revoke(d.bob, supply, "Bob pulls his supply");
    s.assert_dead(resupply, "the re-supply had no route but Bob's");
    s.assert_listing(&d, &[owned], "so the shared doc is gone for good (Q1)");
    s.finish();
}

/// A curator's removal: their de-listings lapse, and a surviving curator re-signs the ones worth
/// keeping. A plain member's de-listing never counts.
#[test]
fn a_removed_curators_delistings_lapse_until_a_survivor_resigns() {
    let mut s = scenario!("Listing: a curator's removal and re-signing");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    s.grant(d.olivia, d.drawer, doc, Read, "an owner attests the doc");
    s.assert_listing(&d, &[doc], "listed");

    s.grant(
        d.bob,
        d.delisted,
        doc,
        Read,
        "Bob, a plain Edit member, tries to de-list it",
    );
    s.assert_listing(&d, &[doc], "a member who is not a curator cannot de-list");

    let [frank] = s.cast(["Frank"]);
    let frank_in = s.grant(
        d.olivia,
        frank,
        d.curators,
        Edit,
        "an owner appoints Frank a content curator",
    );
    let delisting = s.grant(frank, d.delisted, doc, Read, "Frank de-lists the doc");
    s.assert_listing(&d, &[], "a curator's de-listing hides it");
    s.assert_power(doc, d.carol, Some(Read), "de-listing hides, access remains");

    s.revoke(d.olivia, frank_in, "an owner removes Frank");
    s.assert_dead(
        delisting,
        "Frank's de-listing rode his standing, which is gone",
    );
    s.assert_listing(&d, &[doc], "his de-listing lapses; the doc is listed again");

    s.grant(
        d.alice,
        d.delisted,
        doc,
        Read,
        "a surviving curator re-signs the de-listing",
    );
    s.assert_listing(&d, &[], "the doc is hidden again");
    s.finish();
}

/// A shared doc is listed while its supplier contributes and no curator hides it; re-sharing from
/// another drawer rides the sharer's standing there.
#[test]
fn a_shared_doc_is_listed_while_its_supplier_contributes() {
    let mut s = scenario!("Listing: shared docs");
    let d = standard(&mut s);
    let [dana_doc] = s.cast(["DanaDoc"]);
    let dana_supply_blocked = s.grant(
        d.dana,
        d.shared,
        dana_doc,
        Edit,
        "Dana shares a doc she has no standing over",
    );
    s.assert_dead(
        dana_supply_blocked,
        "ungrounded: nothing roots DanaDoc anywhere",
    );
    s.assert_listing(&d, &[], "a dead supply lists nothing");
    s.grant(
        dana_doc,
        d.dana,
        dana_doc,
        Edit,
        "root edge: DanaDoc is Dana's",
    );
    s.assert_live(dana_supply_blocked, "grounded now");
    s.assert_listing(
        &d,
        &[],
        "Dana is not a contributor of this drawer: her supply does not count",
    );

    s.grant(
        d.alice,
        d.dana,
        d.members,
        Edit,
        "Alice admits Dana at Edit",
    );
    s.assert_listing(
        &d,
        &[dana_doc],
        "a current contributor shares her own doc: listed",
    );

    s.grant(d.olivia, d.delisted, dana_doc, Read, "an owner de-lists it");
    s.assert_listing(&d, &[], "de-listed");
    s.finish();
}
