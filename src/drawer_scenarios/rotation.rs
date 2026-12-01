//! Ledger section 8: the rotation catalogue, one scenario per row Keyline can express. Costs are
//! counted in certificates (grants and revocations inserted).

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;
use keyline::power::Power::Read;
use keyline::power::Power::Relay;

use super::scenario::scenario;
use super::standard::Drawer;
use super::standard::owned_doc;
use super::standard::standard;

/// Add a member: one membership by a member manager, nothing rotates.
#[test]
fn adding_a_member_costs_one_certificate() {
    let mut s = scenario!("Add a member");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [eve] = s.cast(["Eve"]);
    let before = s.cost();
    s.grant(d.alice, eve, d.members, Edit, "a member manager admits Eve");
    assert_eq!(s.cost() - before, 1);
    s.assert_power(doc, eve, Some(Edit), "Eve reaches what the drawer owns");
    s.assert_power(doc, d.bob, Some(Edit), "nobody else is touched");
    s.finish();
}

/// Remove a plain member: one revocation, nothing rotates, their attestations lapse.
#[test]
fn removing_a_plain_member_costs_one_certificate_and_lapses_their_attestations() {
    let mut s = scenario!("Remove a plain member");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let attestation = s.grant(d.bob, d.drawer, doc, Read, "Bob attests the doc he created");
    s.assert_listing(&d, &[doc], "listed");

    let before = s.cost();
    s.revoke(d.alice, d.bob_in, "a member manager removes Bob");
    assert_eq!(s.cost() - before, 1);
    s.assert_power(doc, d.bob, None, "Bob is out");
    s.assert_dead(attestation, "his attestation lapsed with his standing");
    s.assert_listing(
        &d,
        &[],
        "so the doc is unlisted until a survivor re-attests",
    );
    s.assert_power(doc, d.carol, Some(Read), "the other members are untouched");
    s.finish();
}

/// Remove a member manager. Admin classes nest (Owners is an Admin member of MemberManagers, which
/// is an Admin member of Members and of Curators), so the ex-manager's admin reach covers
/// MemberManagers and every role below it. Before rotation his revocations bite there; the
/// rotation mints MemberManagers2, Members2 and Curators2, re-adds the survivors, and retires the
/// owner's grants of the old Members and Curators. After it his revocations are inert.
#[test]
fn removing_a_member_manager_rotates_member_managers_and_every_role_below() {
    let mut s = scenario!("Remove a member manager: rotate MemberManagers, Members and Curators");
    let d = standard(&mut s);
    let (doc, root) = owned_doc(&mut s, &d, "OwnedDoc");
    let [frank, curtis] = s.cast(["Frank", "Curtis"]);
    s.assert_power(
        d.members,
        d.olivia,
        Some(Admin),
        "an owner reaches Admin over Members through nesting",
    );
    s.assert_power(
        d.curators,
        d.alice,
        Some(Admin),
        "and a member manager over Curators",
    );
    let frank_in = s.grant(
        d.alice,
        frank,
        d.member_managers,
        Admin,
        "Alice makes Frank a co-manager",
    );
    let curtis_in = s.grant(
        frank,
        curtis,
        d.curators,
        Edit,
        "Frank appoints Curtis a content curator",
    );
    let frank_delisting = s.grant(
        frank,
        d.delisted,
        doc,
        Read,
        "Frank, a curator through nesting, de-lists the doc",
    );
    s.assert_live(
        frank_delisting,
        "a curator through nesting: Frank reaches the doc, so the de-listing is live",
    );
    s.revoke(d.alice, frank_in, "Frank is removed from MemberManagers");
    s.assert_dead(frank_delisting, "his de-listing lapsed with his standing");

    s.revoke(
        frank,
        d.bob_in,
        "the ex-manager keeps admin reach over Members and removes Bob",
    );
    s.revoke(frank, curtis_in, "and over Curators: he removes Curtis");
    s.revoke(
        frank,
        d.alice_manages,
        "and over MemberManagers: he removes Alice's seat",
    );
    s.assert_power(
        doc,
        d.bob,
        None,
        "without rotation the ex-manager bites in Members",
    );
    s.assert_power(d.curators, curtis, None, "in Curators");
    s.assert_power(
        d.members,
        d.alice,
        None,
        "and in MemberManagers: Alice lost her management",
    );

    let [mm2, members2, curators2] = s.cast(["MemberManagers2", "Members2", "Curators2"]);
    let before = s.cost();
    s.grant(
        mm2,
        d.owners,
        mm2,
        Admin,
        "creation: owners are an Admin member of MemberManagers2",
    );
    s.grant(
        mm2,
        d.alice,
        mm2,
        Admin,
        "creation: Alice manages MemberManagers2",
    );
    s.grant(
        members2,
        mm2,
        members2,
        Admin,
        "creation: MemberManagers2 administer Members2",
    );
    s.grant(curators2, mm2, curators2, Admin, "creation: and Curators2");
    s.grant(
        d.olivia,
        members2,
        d.drawer,
        Edit,
        "an owner adds Members2 to the Drawer",
    );
    s.grant(d.olivia, members2, d.meta, Read, "and to Meta");
    s.grant(
        d.olivia,
        curators2,
        d.drawer,
        Edit,
        "and Curators2 to the Drawer",
    );
    let bob_again = s.grant(
        d.alice,
        d.bob,
        members2,
        Edit,
        "Alice re-adds Bob at his level",
    );
    s.grant(d.alice, d.carol, members2, Read, "and Carol at hers");
    let curtis_again = s.grant(d.alice, curtis, curators2, Edit, "and Curtis to Curators2");
    s.revoke(
        d.olivia,
        d.members_in_drawer,
        "the owner retires her grant of the old Members",
    );
    s.revoke(d.olivia, d.members_in_meta, "in Drawer and in Meta");
    s.revoke(d.olivia, d.curators_in_drawer, "and of the old Curators");
    assert_eq!(
        s.cost() - before,
        13,
        "O(members): 4 creation + 3 owner grants + 3 re-adds + 3 retirements"
    );

    s.assert_power(doc, d.bob, Some(Edit), "Bob is back, at his level");
    s.assert_power(doc, d.carol, Some(Read), "so is Carol");
    s.assert_power(
        d.descriptor,
        d.carol,
        Some(Read),
        "members still read the metadata",
    );
    s.assert_power(members2, d.alice, Some(Admin), "Alice manages Members2");
    s.revoke(frank, bob_again, "the ex-manager tries again in Members2");
    s.revoke(frank, curtis_again, "and in Curators2");
    s.assert_live(bob_again, "inert: Members2 was never in his reach");
    s.assert_live(curtis_again, "inert: nor Curators2");
    s.assert_live(root, "no document changed: the root edge stands");
    s.assert_power(doc, d.bob, Some(Edit), "Bob stays");

    let rotated = Drawer {
        member_managers: mm2,
        members: members2,
        curators: curators2,
        ..d
    };
    s.assert_listing(&rotated, &[], "nothing is attested yet");
    s.grant(d.olivia, d.drawer, doc, Read, "an owner attests the doc");
    s.assert_listing(&rotated, &[doc], "listed");
    s.grant(
        curtis,
        d.delisted,
        doc,
        Read,
        "Curtis, a curator of the rotated role, de-lists it",
    );
    s.assert_listing(
        &rotated,
        &[],
        "his de-listing counts: standing in Curators2",
    );
    s.finish();
}

/// Remove a relay: one revocation; the relay keeps nothing but the ciphertext it already holds.
#[test]
fn removing_a_relay_costs_one_certificate() {
    let mut s = scenario!("Remove a relay");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [relay2] = s.cast(["SecondRelay"]);
    let relay2_in = s.grant(
        d.olivia,
        relay2,
        d.relays,
        Read,
        "an owner admits a second relay",
    );
    s.assert_power(doc, relay2, Some(Relay), "it holds ciphertext");
    let before = s.cost();
    s.revoke(d.olivia, relay2_in, "an owner removes it");
    assert_eq!(s.cost() - before, 1);
    s.assert_power(doc, relay2, None, "it holds nothing");
    s.assert_power(d.meta, relay2, None, "and reads no metadata");
    s.assert_power(
        doc,
        d.home_relay,
        Some(Relay),
        "the home relay is untouched",
    );
    s.finish();
}

/// Add a role: an owner mints it and grants it. A handful of certificates, nothing rotates.
#[test]
fn adding_a_role_costs_a_few_certificates() {
    let mut s = scenario!("Add a role");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [auditors, audrey] = s.cast(["Auditors", "Audrey"]);
    let before = s.cost();
    s.grant(
        auditors,
        d.owners,
        auditors,
        Admin,
        "creation: owners administer Auditors",
    );
    s.grant(
        d.olivia,
        auditors,
        d.drawer,
        Read,
        "an owner grants Auditors Read over the Drawer",
    );
    s.grant(d.olivia, audrey, auditors, Read, "and admits Audrey");
    assert_eq!(s.cost() - before, 3);
    s.assert_power(doc, audrey, Some(Read), "Audrey reads the owned docs");
    s.assert_power(d.descriptor, audrey, None, "and not the metadata");
    s.assert_power(doc, d.bob, Some(Edit), "nothing existing rotated");
    s.finish();
}

/// Add a doc: owned costs a root edge and an attestation; shared costs one supply.
#[test]
fn adding_a_doc_costs_one_or_two_certificates() {
    let mut s = scenario!("Add a doc");
    let d = standard(&mut s);
    let before = s.cost();
    let (owned, _) = owned_doc(&mut s, &d, "OwnedDoc");
    s.grant(d.bob, d.drawer, owned, Read, "Bob attests it");
    assert_eq!(s.cost() - before, 2, "owned: root edge + attestation");

    s.grant(
        d.alice,
        d.dana,
        d.members,
        Edit,
        "Alice admits Dana, so her shares count",
    );
    let [dana_doc] = s.cast(["DanaDoc"]);
    s.grant(
        dana_doc,
        d.dana,
        dana_doc,
        Edit,
        "root edge: DanaDoc is created in Dana's own realm",
    );
    let before = s.cost();
    s.grant(
        d.dana,
        d.shared,
        dana_doc,
        Edit,
        "Dana shares it into Shared",
    );
    assert_eq!(s.cost() - before, 1, "shared: one supply");
    s.assert_listing(&d, &[owned, dana_doc], "both are entries");
    s.assert_power(
        dana_doc,
        d.carol,
        Some(Read),
        "members reach the shared doc",
    );
    s.finish();
}

/// Remove a curator: a curator is a transit (Edit) member of Curators, so removal is one
/// revocation and rotates nothing. Their attestations and de-listings lapse, and no document's
/// root edge or supply changes.
#[test]
fn removing_a_curator_costs_one_certificate_and_rotates_nothing() {
    let mut s = scenario!("Remove a curator");
    let d = standard(&mut s);
    let (doc, root) = owned_doc(&mut s, &d, "OwnedDoc");
    let [curtis] = s.cast(["Curtis"]);
    let curtis_in = s.grant(
        d.alice,
        curtis,
        d.curators,
        Edit,
        "a member manager appoints Curtis, a transit member of Curators",
    );
    let attestation = s.grant(curtis, d.drawer, doc, Read, "Curtis attests the doc");
    let delisting = s.grant(curtis, d.delisted, doc, Read, "and de-lists it");
    s.assert_listing(&d, &[], "de-listed by a curator");

    let before = s.cost();
    s.revoke(d.alice, curtis_in, "a member manager removes Curtis");
    assert_eq!(s.cost() - before, 1, "one revocation");
    s.assert_dead(attestation, "his attestation lapsed");
    s.assert_dead(delisting, "and his de-listing");
    s.assert_listing(&d, &[], "nothing attested any more");
    s.assert_live(root, "no doc root edge changed");
    s.assert_power(
        d.curators,
        d.alice,
        Some(Admin),
        "no role was rotated: Alice still manages Curators",
    );
    s.assert_power(doc, d.bob, Some(Edit), "members are untouched");
    s.finish();
}

/// The cheaper partitioned option: each manager administers their own cohort role, an Edit
/// (transit) member of Members. Removing a manager rotates only their cohort, and the ex-manager's
/// reach covers only that cohort.
#[test]
fn partitioned_cohorts_rotate_only_the_removed_managers_cohort() {
    let mut s = scenario!("Partitioned managers: rotate one cohort");
    let d = standard(&mut s);
    let (doc, root) = owned_doc(&mut s, &d, "OwnedDoc");
    let [frank, cohort_a, cohort_b, cohort_b2, ann, ben, cleo, dev] = s.cast([
        "Frank", "CohortA", "CohortB", "CohortB2", "Ann", "Ben", "Cleo", "Dev",
    ]);
    s.grant(
        cohort_a,
        d.alice,
        cohort_a,
        Admin,
        "creation: Alice administers her own cohort",
    );
    s.grant(
        cohort_b,
        frank,
        cohort_b,
        Admin,
        "creation: Frank administers his own cohort",
    );
    s.grant(
        d.olivia,
        cohort_a,
        d.members,
        Edit,
        "an owner adds CohortA as a transit member of Members",
    );
    let b_in = s.grant(d.olivia, cohort_b, d.members, Edit, "and CohortB");
    s.grant(d.alice, ann, cohort_a, Edit, "Alice's cohort: Ann at Edit");
    s.grant(d.alice, ben, cohort_a, Read, "and Ben at Read");
    let cleo_in = s.grant(frank, cleo, cohort_b, Edit, "Frank's cohort: Cleo at Edit");
    let dev_in = s.grant(frank, dev, cohort_b, Read, "and Dev at Read");
    s.assert_power(doc, ann, Some(Edit), "cohort members reach the drawer");
    s.assert_power(doc, dev, Some(Read), "at their level");
    s.assert_power(
        d.members,
        frank,
        Some(Edit),
        "a cohort manager holds only Edit over Members",
    );

    s.revoke(
        d.olivia,
        b_in,
        "Frank is removed: an owner retires his cohort from Members",
    );
    s.revoke(
        frank,
        cleo_in,
        "the ex-manager keeps reach over his cohort and removes Cleo from it",
    );
    s.assert_power(
        doc,
        cleo,
        None,
        "inside the dead cohort, nothing to protect",
    );
    let before = s.cost();
    s.grant(
        cohort_b2,
        d.olivia,
        cohort_b2,
        Admin,
        "creation: an owner administers CohortB2",
    );
    s.grant(
        d.olivia,
        cohort_b2,
        d.members,
        Edit,
        "an owner adds CohortB2 to Members",
    );
    let cleo_again = s.grant(d.olivia, cleo, cohort_b2, Edit, "Cleo is re-added");
    s.grant(d.olivia, dev, cohort_b2, Read, "and Dev");
    assert_eq!(s.cost() - before, 4, "O(cohort size) + 2");
    s.assert_power(doc, cleo, Some(Edit), "the cohort is back");
    s.assert_power(doc, dev, Some(Read), "at its levels");
    s.assert_power(doc, ann, Some(Edit), "CohortA was never touched");
    s.revoke(frank, cleo_again, "the ex-manager tries again");
    s.assert_live(cleo_again, "inert: CohortB2 was never in his reach");
    s.revoke(
        frank,
        dev_in,
        "he also tries to remove Dev's old membership",
    );
    s.revoke(frank, d.bob_in, "and a member of the shared Members role");
    s.assert_power(
        doc,
        d.bob,
        Some(Edit),
        "Members itself was never in his reach",
    );
    s.assert_live(root, "no doc root edge changed");
    s.finish();
}
