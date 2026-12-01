//! Ledger section 7: the realm proxy group is Keyline's Steward. Its key is kept in the keyring
//! and signs device additions and every Admin act; devices are Edit members of the group.

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;

use super::scenario::scenario;
use super::standard::owned_doc;
use super::standard::standard;

/// Devices act alone up to Edit; an Admin act (admitting a member) needs the group's key.
#[test]
fn devices_act_alone_up_to_edit_and_only_the_group_key_admits_durably() {
    let mut s = scenario!("Devices act at Edit; Admin acts are signed with the group key");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [group, laptop, eve, gus] = s.cast(["AliceGroup", "Laptop", "Eve", "Gus"]);
    s.grant(
        d.olivia,
        group,
        d.member_managers,
        Admin,
        "an owner makes Alice's realm proxy group a member manager",
    );
    let laptop_in = s.grant(
        group,
        laptop,
        group,
        Edit,
        "the group key adds the laptop at Edit",
    );
    s.assert_power(doc, laptop, Some(Edit), "the laptop edits alone");
    s.assert_power(d.members, group, Some(Admin), "the group manages Members");
    s.assert_power(
        d.members,
        laptop,
        Some(Edit),
        "the laptop holds the group's power only up to Edit",
    );

    let by_device = s.grant(laptop, eve, d.members, Edit, "the laptop invites Eve");
    s.assert_live(
        by_device,
        "FALSE CLAIM: an Edit device can invite, provisionally (any member may invite at or below their level)",
    );
    let by_group = s.grant(group, gus, d.members, Edit, "the group key admits Gus");
    s.assert_live(by_group, "an Admin act, signed with the group key");
    s.assert_power(doc, eve, Some(Edit), "Eve is in, for now");
    s.assert_power(doc, gus, Some(Edit), "Gus is in");
    s.revoke(group, laptop_in, "the laptop is lost");
    s.assert_dead(by_device, "the invitation rode the device");
    s.assert_power(doc, eve, None, "Eve is out");
    s.assert_power(
        doc,
        gus,
        Some(Edit),
        "only the group's admission is durable",
    );
    s.finish();
}

/// Losing a device: the group key revokes it, nothing in any drawer rotates, and the lost device
/// can revoke nothing.
#[test]
fn losing_a_device_costs_one_revocation_and_rotates_nothing() {
    let mut s = scenario!("Lose a device");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [group, laptop, phone] = s.cast(["AliceGroup", "Laptop", "Phone"]);
    s.grant(
        d.olivia,
        group,
        d.member_managers,
        Admin,
        "an owner makes Alice's realm proxy group a member manager",
    );
    s.grant(group, laptop, group, Edit, "the group key adds the laptop");
    let phone_in = s.grant(group, phone, group, Edit, "the group key adds the phone");
    let bob_by_group = s.grant(
        group,
        d.bob,
        d.members,
        Edit,
        "the group admits Bob (an Admin act)",
    );
    s.assert_power(doc, phone, Some(Edit), "the phone edits");

    let before = s.cost();
    s.revoke(group, phone_in, "the group key revokes the lost phone");
    assert_eq!(s.cost() - before, 1);
    s.revoke(phone, bob_by_group, "the lost phone tries to remove Bob");
    s.assert_live(bob_by_group, "it never held Admin over anything: inert");
    s.assert_power(doc, phone, None, "the phone is out");
    s.assert_power(doc, d.bob, Some(Edit), "no roster changed");
    s.assert_power(doc, laptop, Some(Edit), "the laptop is untouched");
    s.assert_power(
        d.members,
        group,
        Some(Admin),
        "the group still manages Members",
    );
    s.finish();
}

/// A device can add a device alone, offline: the new one hangs off it at Edit and is provisional
/// until the group key signs its own addition. A provisional device dies with the one that added
/// it.
#[test]
fn an_offline_device_addition_is_provisional_until_the_group_key_upgrades_it() {
    let mut s = scenario!("An offline device addition is provisional");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [group, laptop, tablet, gadget] = s.cast(["AliceGroup", "Laptop", "Tablet", "Gadget"]);
    s.grant(
        d.olivia,
        group,
        d.members,
        Edit,
        "an owner admits Alice's realm proxy group at Edit",
    );
    let laptop_in = s.grant(group, laptop, group, Edit, "the group key adds the laptop");
    let tablet_by_laptop = s.grant(
        laptop,
        tablet,
        group,
        Edit,
        "offline, the laptop adds the tablet alone",
    );
    let gadget_by_laptop = s.grant(laptop, gadget, group, Edit, "and a gadget");
    s.assert_live(
        tablet_by_laptop,
        "provisional: it rides the laptop's standing",
    );
    s.assert_power(doc, tablet, Some(Edit), "the tablet already works");

    s.grant(
        group,
        tablet,
        group,
        Edit,
        "online again: the group key upgrades the tablet",
    );
    s.revoke(group, laptop_in, "the laptop is lost");
    s.assert_dead(
        tablet_by_laptop,
        "the provisional addition died with the laptop",
    );
    s.assert_dead(gadget_by_laptop, "so did the gadget's");
    s.assert_power(doc, tablet, Some(Edit), "the upgraded tablet stays");
    s.assert_power(doc, gadget, None, "the gadget, never upgraded, is gone");
    s.finish();
}

/// Creating a drawer offline needs no keyring: the device mints the Drawer and Owners keys, and
/// the creation edges name the group as the owner seat. Grants the device signs are provisional
/// (they ride the device) until the group's key re-signs them.
#[test]
fn a_drawer_created_offline_by_a_device_is_provisional_until_the_group_key_resigns() {
    let mut s = scenario!("Offline drawer creation");
    let [group, laptop, bob] = s.cast(["AliceGroup", "Laptop", "Bob"]);
    let [drawer, owners, members, doc] = s.cast(["Drawer", "Owners", "Members", "OwnedDoc"]);
    let laptop_in = s.grant(
        group,
        laptop,
        group,
        Edit,
        "earlier: the group key added the laptop",
    );
    s.grant(
        drawer,
        owners,
        drawer,
        Edit,
        "offline, creation: the device mints the Drawer and Owners keys",
    );
    s.grant(
        owners,
        group,
        owners,
        Admin,
        "creation: the owner seat is the realm proxy group",
    );
    s.grant(
        members,
        owners,
        members,
        Admin,
        "creation: owners administer Members",
    );
    s.grant(
        members,
        bob,
        members,
        Edit,
        "creation: Bob is Members' first member",
    );
    s.grant(
        doc,
        drawer,
        doc,
        Edit,
        "root edge: a doc rooted in the Drawer",
    );
    s.assert_power(
        drawer,
        laptop,
        Some(Edit),
        "the laptop reaches the drawer through the group, up to Edit",
    );
    s.assert_power(drawer, group, Some(Edit), "the group owns the drawer");

    let by_device = s.grant(
        laptop,
        members,
        drawer,
        Edit,
        "the device adds Members to the Drawer",
    );
    s.assert_live(by_device, "provisional: it rides the device's standing");
    s.assert_power(doc, bob, Some(Edit), "Bob reaches the doc");

    s.revoke(
        group,
        laptop_in,
        "the laptop is lost before the group key re-signed",
    );
    s.assert_dead(by_device, "the provisional grant died with the device");
    s.assert_power(doc, bob, None, "Bob lost the doc");

    let by_group = s.grant(
        group,
        members,
        drawer,
        Edit,
        "the group key re-signs the grant",
    );
    s.assert_live(
        by_group,
        "grounded in the group's own standing over the drawer",
    );
    s.assert_power(doc, bob, Some(Edit), "Bob is back, and durably");
    s.finish();
}

/// A new realm minted offline: the device mints the realm proxy group key (kept locally until the
/// keyring is reachable) along with the Drawer and Owners keys, and acts at Edit through the group.
/// Nothing needs another node: every certificate here is signed by a key the device holds.
#[test]
fn a_realm_minted_offline_needs_no_other_node() {
    let mut s = scenario!("A new realm minted offline");
    let [group, laptop, tablet, drawer, owners, doc] = s.cast([
        "RealmGroup",
        "Laptop",
        "Tablet",
        "Drawer",
        "Owners",
        "OwnedDoc",
    ]);
    s.grant(
        group,
        laptop,
        group,
        Edit,
        "the device mints the group key, keeps it, and adds itself at Edit",
    );
    s.grant(
        drawer,
        owners,
        drawer,
        Edit,
        "creation: the device mints the Drawer and Owners keys",
    );
    s.grant(
        owners,
        group,
        owners,
        Admin,
        "creation: the new group owns the drawer",
    );
    s.grant(
        doc,
        drawer,
        doc,
        Edit,
        "root edge: a doc rooted in the Drawer",
    );
    s.assert_power(
        doc,
        laptop,
        Some(Edit),
        "the device edits through the group",
    );
    s.assert_power(drawer, group, Some(Edit), "the group owns the drawer");
    s.assert_power(
        owners,
        laptop,
        Some(Edit),
        "the device holds the group's Admin only up to Edit",
    );

    s.grant(
        group,
        tablet,
        group,
        Edit,
        "the keyring is reachable later; the group key adds a second device",
    );
    s.assert_power(
        doc,
        tablet,
        Some(Edit),
        "no certificate of the first act changed",
    );
    s.finish();
}
