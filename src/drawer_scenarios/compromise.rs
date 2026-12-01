//! Ledger sections 7, 8 and 10: what a compromise costs. A seat in the root role cannot be
//! rotated, so an owner compromise ends in a new drawer; a compromised realm proxy group is
//! replaced in every role it administered.
//!
//! Keyline answers who holds standing, not who can decrypt. CGKA is outside it: after a
//! revocation, content secrecy against the attacker depends on removing their devices' leaves from
//! each doc's CGKA, which these scenarios cannot test.

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;
use keyline::power::Power::Read;

use super::scenario::scenario;
use super::standard::owned_doc;
use super::standard::standard;

/// Owner compromise, end to end. An attacker holds an owner's realm proxy key.
///
/// The other owner revokes the seat: the attacker loses standing but keeps deny-only reach over
/// the root role. The attacker revokes the other owner back (mutual assured destruction): every
/// delegation that rode either seat dies, and no new delegation over the drawer can ever be live.
/// Sharers can still pull their own supplies (total, always possible). Owned docs' root edges
/// stay live with nobody standing behind them. The only escape is a new drawer with the owned
/// docs branched into it.
#[test]
fn a_compromised_owner_seat_ends_in_a_new_drawer() {
    let mut s = scenario!("Owner compromise: the escape is a new drawer");
    let d = standard(&mut s);
    let (doc, root) = owned_doc(&mut s, &d, "OwnedDoc");
    let [mallory, eve, dana_doc] = s.cast(["MalloryGroup", "Eve", "DanaDoc"]);
    s.grant(d.alice, d.dana, d.members, Edit, "Alice admits Dana");
    s.grant(
        dana_doc,
        d.dana,
        dana_doc,
        Edit,
        "root edge: DanaDoc is Dana's",
    );
    let dana_supply = s.grant(
        d.dana,
        d.shared,
        dana_doc,
        Edit,
        "Dana shares her doc into Shared",
    );
    let mallory_seat = s.grant(
        d.olivia,
        mallory,
        d.owners,
        Admin,
        "Olivia adds a second owner: Mallory holds that realm proxy key",
    );
    s.assert_power(doc, mallory, Some(Edit), "the attacker owns the drawer");

    s.revoke(d.olivia, mallory_seat, "the other owner revokes the seat");
    s.assert_power(doc, mallory, None, "the attacker loses standing");
    let grab = s.grant(
        mallory,
        eve,
        d.members,
        Edit,
        "the attacker tries to admit Eve",
    );
    s.assert_dead(grab, "an ex-owner signs nothing that counts");

    s.revoke(
        mallory,
        d.olivia_seat,
        "but the attacker's admin reach over Owners survives: he revokes Olivia's seat",
    );
    s.assert_power(doc, d.olivia, None, "Olivia lost her seat to the duel");
    s.assert_dead(
        d.members_in_drawer,
        "everything she signed died with her standing",
    );
    s.assert_power(doc, d.bob, None, "members lost the drawer");
    let late = s.grant(d.olivia, eve, d.members, Edit, "Olivia tries to admit Eve");
    s.assert_dead(late, "no new delegation can ever be live over this drawer");
    let reseat = s.grant(
        d.olivia,
        d.olivia,
        d.owners,
        Admin,
        "nor can she re-seat herself",
    );
    s.assert_dead(reseat, "Owners is append-only and now headless");

    s.assert_live(dana_supply, "Dana's supply rides her own doc, untouched");
    s.revoke(
        d.dana,
        dana_supply,
        "a sharer pulls her own supply: total, always possible",
    );
    s.assert_dead(dana_supply, "withdrawn");
    s.assert_live(root, "an owned doc's root edge stays: nobody can revoke it");
    s.assert_power(doc, d.olivia, None, "but no one stands behind it");

    let [drawer2, owners2, doc2] = s.cast(["Drawer2", "Owners2", "BranchedDoc"]);
    s.grant(
        drawer2,
        owners2,
        drawer2,
        Edit,
        "escape: a new drawer, with fresh Owners",
    );
    s.grant(
        owners2,
        d.olivia,
        owners2,
        Admin,
        "creation: Olivia owns it alone",
    );
    s.grant(
        doc2,
        drawer2,
        doc2,
        Edit,
        "an owned doc is branched into it: a new doc id rooted there",
    );
    s.assert_power(doc2, d.olivia, Some(Edit), "Olivia reaches the branch");
    s.assert_power(
        doc2,
        mallory,
        None,
        "the attacker reaches nothing of the new drawer",
    );
    s.finish();
}

/// A compromised keyring: the attacker holds the realm proxy group's key and can add devices to
/// it. Replacing the group means the other people re-admit a new group in every role it
/// administered: here Members is rotated with a new group as manager, and the attacker's reach
/// over the old Members is worth nothing.
#[test]
fn a_compromised_realm_proxy_group_is_replaced_by_rotating_what_it_administered() {
    let mut s = scenario!("Keyring compromise: replace the realm proxy group");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [group, group2, laptop, mallory_device] =
        s.cast(["AliceGroup", "AliceGroup2", "Laptop", "MalloryDevice"]);
    let group_in = s.grant(
        d.olivia,
        group,
        d.member_managers,
        Admin,
        "an owner admits Alice's group as a manager",
    );
    s.grant(group, laptop, group, Edit, "the group key adds the laptop");
    s.grant(
        group,
        mallory_device,
        group,
        Edit,
        "the attacker, holding the stolen key, adds a device",
    );
    s.assert_power(doc, mallory_device, Some(Edit), "the attacker acts at Edit");
    let admit_mallory = s.grant(
        group,
        mallory_device,
        d.members,
        Edit,
        "and, as the group, admits it into Members",
    );
    s.assert_live(
        admit_mallory,
        "the group is a manager: the attacker can admit",
    );

    let [members2] = s.cast(["Members2"]);
    s.grant(group2, d.alice, group2, Admin, "Alice mints a fresh group");
    s.revoke(d.olivia, group_in, "an owner removes the compromised group");
    s.grant(
        members2,
        d.owners,
        members2,
        Admin,
        "creation: owners administer Members2",
    );
    s.grant(
        members2,
        group2,
        members2,
        Admin,
        "creation: the new group manages Members2",
    );
    s.grant(
        d.olivia,
        members2,
        d.drawer,
        Edit,
        "an owner adds Members2 to the Drawer",
    );
    s.grant(d.olivia, members2, d.meta, Read, "and to Meta");
    let bob_again = s.grant(group2, d.bob, members2, Edit, "the new group re-admits Bob");
    s.grant(group2, d.carol, members2, Read, "and Carol");
    s.revoke(
        d.olivia,
        d.members_in_drawer,
        "an owner retires the old Members",
    );
    s.revoke(d.olivia, d.members_in_meta, "in Drawer and in Meta");
    s.assert_power(doc, d.bob, Some(Edit), "Bob is back");
    s.assert_power(doc, mallory_device, None, "the attacker's device is out");

    s.revoke(
        mallory_device,
        bob_again,
        "the attacker tries to remove Bob from Members2",
    );
    s.assert_live(
        bob_again,
        "inert: Members2 was never in the old group's reach",
    );
    s.assert_power(doc, d.bob, Some(Edit), "Bob stays");
    s.finish();
}
