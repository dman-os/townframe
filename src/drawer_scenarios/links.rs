//! Ledger section 6: parents and children. A child's Links role (an Edit member of the child's
//! Drawer node) is where the child's admin admits a parent's Drawer node at the link level.

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;
use keyline::power::Power::Read;
use keyline::power::Power::Relay;
use keyline::power::Power::{self};

use super::scenario::P;
use super::scenario::scenario;
use super::standard::owned_doc;
use super::standard::standard;

/// Each level of link, and what each parent role reaches through it. Members reach a child at the
/// lower of their level and the link level, and never more than Edit: they transit the parent's
/// Drawer node at Edit (Q6). Relays hold Relay on the parent and so on every child.
#[test]
fn a_parent_reaches_a_child_at_the_lower_of_its_level_and_the_link_level() {
    let mut s = scenario!("A parent reaches a child at min(its level, the link level)");
    let d = standard(&mut s);
    let [frank] = s.cast(["Frank"]);
    let cases: [(Power, Power, Power, Power); 4] = [
        // link level, what an Edit member, a Read member and the relay reach
        (Relay, Relay, Relay, Relay),
        (Read, Read, Read, Relay),
        (Edit, Edit, Read, Relay),
        (Admin, Edit, Read, Relay),
    ];
    for (link_level, edit_member, read_member, relay) in cases {
        let level = format!("{link_level:?}");
        let names = [
            format!("Child{level}"),
            format!("Child{level}Doc"),
            format!("Child{level}Links"),
        ];
        let [child, child_doc, links]: [P; 3] = s.cast(names.each_ref().map(String::as_str));
        s.grant(
            child_doc,
            child,
            child_doc,
            Edit,
            "root edge: the child owns its doc",
        );
        s.grant(
            child,
            links,
            child,
            Edit,
            "creation: Links transits the child's Drawer node",
        );
        s.grant(
            links,
            frank,
            links,
            Admin,
            "creation: the child's admin runs Links",
        );
        s.grant(
            frank,
            d.drawer,
            links,
            link_level,
            "the child's admin includes the parent",
        );
        s.assert_power(
            child_doc,
            d.bob,
            Some(edit_member),
            "an Edit member of the parent",
        );
        s.assert_power(
            child_doc,
            d.carol,
            Some(read_member),
            "a Read member of the parent",
        );
        s.assert_power(
            child_doc,
            d.olivia,
            Some(edit_member),
            "an owner of the parent",
        );
        s.assert_power(child_doc, d.home_relay, Some(relay), "the parent's relay");
        s.assert_power(
            links,
            d.alice,
            Some(edit_member),
            "a parent manager holds the transit level over Links, never Admin",
        );
        s.assert_power(links, d.olivia, Some(edit_member), "and so does an owner");
    }
    s.finish();
}

/// Inclusion is authorised from the child's side: the child's admin cuts the link alone, and the
/// parent's owners cannot cut it from theirs. No role in the parent is touched.
#[test]
fn the_child_cuts_a_link_alone_and_the_parent_cannot() {
    let mut s = scenario!("The child cuts a link alone");
    let d = standard(&mut s);
    let (parent_doc, _) = owned_doc(&mut s, &d, "ParentDoc");
    let [frank, child, child_doc, links] = s.cast(["Frank", "Child", "ChildDoc", "ChildLinks"]);
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns its doc",
    );
    s.grant(
        child,
        links,
        child,
        Edit,
        "creation: Links transits the child's Drawer node",
    );
    s.grant(
        links,
        frank,
        links,
        Admin,
        "creation: the child's admin runs Links",
    );
    let link = s.grant(
        frank,
        d.drawer,
        links,
        Edit,
        "the child's admin includes the parent at Edit",
    );
    s.assert_power(
        child_doc,
        d.bob,
        Some(Edit),
        "parent members reach the child",
    );

    s.revoke(
        d.olivia,
        link,
        "a parent owner tries to cut the inclusion from the parent's side",
    );
    s.assert_live(link, "the parent has no authority over the child's Links");
    s.assert_power(child_doc, d.bob, Some(Edit), "the link holds");

    let before = s.cost();
    s.revoke(frank, link, "the child's admin cuts the link");
    assert_eq!(s.cost() - before, 1, "one certificate");
    s.assert_power(
        child_doc,
        d.bob,
        None,
        "parent members are out of the child",
    );
    s.assert_power(child_doc, d.olivia, None, "owners too");
    s.assert_power(
        parent_doc,
        d.bob,
        Some(Edit),
        "nothing in the parent changed",
    );
    s.finish();
}

/// Links are transit (Edit or lower): rotating the parent's Members never touches the child, and
/// an ex-manager of the parent has no reach into it (Q8b at drawer level).
#[test]
fn a_transit_link_keeps_an_ex_parent_manager_out_of_the_child() {
    let mut s = scenario!("A transit link keeps an ex-parent-manager out of the child");
    let d = standard(&mut s);
    let [frank, child, child_doc, links, child_members, gina] = s.cast([
        "Frank",
        "Child",
        "ChildDoc",
        "ChildLinks",
        "ChildMembers",
        "Gina",
    ]);
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns its doc",
    );
    s.grant(
        child,
        links,
        child,
        Edit,
        "creation: Links transits the child's Drawer node",
    );
    s.grant(
        links,
        frank,
        links,
        Admin,
        "creation: the child's admin runs Links",
    );
    s.grant(
        child,
        child_members,
        child,
        Edit,
        "creation: the child's Members transit it",
    );
    s.grant(
        child_members,
        frank,
        child_members,
        Admin,
        "creation: Frank manages the child's members",
    );
    s.grant(
        frank,
        d.drawer,
        links,
        Edit,
        "the child includes the parent at Edit",
    );
    let gina_in = s.grant(
        frank,
        gina,
        child_members,
        Edit,
        "Frank admits Gina to the child directly",
    );

    s.revoke(
        d.olivia,
        d.alice_manages,
        "the parent's owner removes its member manager",
    );
    s.revoke(
        d.alice,
        gina_in,
        "the ex-manager tries to remove the child's member",
    );
    s.assert_live(gina_in, "the ex-manager's revocation is inert in the child");
    s.assert_power(child_doc, gina, Some(Edit), "Gina keeps the child's doc");
    s.finish();
}

/// Rotating Links: the child's admin changes. A Links role cannot be rotated by its ex-admin's
/// successor alone, so the child mints Links2, re-includes every parent (one certificate each),
/// and the ex-admin's reach over the old Links is worth nothing.
#[test]
fn rotating_links_costs_one_re_inclusion_per_parent() {
    let mut s = scenario!("Rotate Links");
    let d = standard(&mut s);
    let [
        frank,
        gina,
        child,
        child_doc,
        links,
        links2,
        child_owners,
        chloe,
    ] = s.cast([
        "Frank",
        "Gina",
        "Child",
        "ChildDoc",
        "ChildLinks",
        "ChildLinks2",
        "ChildOwners",
        "Chloe",
    ]);
    s.grant(
        child,
        child_owners,
        child,
        Edit,
        "creation: the child's Owners, its root role",
    );
    s.grant(
        child_owners,
        chloe,
        child_owners,
        Admin,
        "creation: Chloe owns the child",
    );
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns its doc",
    );
    s.grant(
        child,
        links,
        child,
        Edit,
        "creation: Links transits the child's Drawer node",
    );
    s.grant(
        links,
        frank,
        links,
        Admin,
        "creation: the child's admin Frank runs Links",
    );
    let gina_in = s.grant(frank, gina, links, Admin, "Frank adds a co-admin, Gina");
    let link = s.grant(
        frank,
        d.drawer,
        links,
        Edit,
        "the child includes the parent",
    );
    s.assert_power(
        child_doc,
        d.bob,
        Some(Edit),
        "parent members reach the child",
    );

    s.revoke(frank, gina_in, "Frank removes Gina");
    s.revoke(
        gina,
        link,
        "the ex-admin keeps reach over Links and cuts the inclusion",
    );
    s.assert_power(child_doc, d.bob, None, "without rotation she bites");

    let before = s.cost();
    s.grant(
        chloe,
        links2,
        child,
        Edit,
        "the child's owner adds Links2 to its Drawer node, durably",
    );
    s.grant(links2, frank, links2, Admin, "creation: Frank runs Links2");
    let link2 = s.grant(frank, d.drawer, links2, Edit, "re-include the parent");
    assert_eq!(
        s.cost() - before,
        3,
        "owner grant + creation + one inclusion per parent"
    );
    s.assert_power(child_doc, d.bob, Some(Edit), "parent members are back");
    s.revoke(gina, link2, "the ex-admin tries again");
    s.assert_live(link2, "inert: Links2 was never in her reach");
    s.finish();
}
