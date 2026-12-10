//! Ledger sections 3 and 5: the standard drawer v2, and how a relay finds the descriptor.

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;
use keyline::power::Power::Read;
use keyline::power::Power::Relay;

use super::scenario::Grant;
use super::scenario::P;
use super::scenario::Scenario;
use super::scenario::scenario;

/// The standard drawer of ledger section 3, with its cast. Every person is a single key here; the
/// realm proxy group they stand for is `realm.rs`.
#[derive(Clone, Copy)]
pub(crate) struct Drawer {
    pub drawer: P,
    pub owners: P,
    pub member_managers: P,
    pub members: P,
    pub curators: P,
    pub relays: P,
    pub shared: P,
    pub meta: P,
    pub descriptor: P,
    pub delisted: P,
    /// An owner.
    pub olivia: P,
    /// A member manager: an Admin member of MemberManagers, and so of Members and Curators.
    pub alice: P,
    /// An Edit member.
    pub bob: P,
    /// A Read member.
    pub carol: P,
    /// Someone outside the drawer who shares a doc of her own into it.
    pub dana: P,
    pub home_relay: P,
    pub members_in_drawer: Grant,
    pub members_in_meta: Grant,
    pub alice_manages: Grant,
    pub curators_in_drawer: Grant,
    pub olivia_seat: Grant,
    pub bob_in: Grant,
}

/// Builds the standard drawer: Owners append-only, Members with per-membership levels, Relays,
/// Shared, Meta read by Members and Relays.
pub(crate) fn standard(s: &mut Scenario) -> Drawer {
    let [olivia, alice, bob, carol, dana, home_relay] =
        s.cast(["Olivia", "Alice", "Bob", "Carol", "Dana", "HomeRelay"]);
    let [
        drawer,
        owners,
        member_managers,
        members,
        curators,
        relays,
        shared,
        meta,
        descriptor,
        delisted,
    ] = s.cast([
        "Drawer",
        "Owners",
        "MemberManagers",
        "Members",
        "Curators",
        "Relays",
        "Shared",
        "Meta",
        "Descriptor",
        "Delisted",
    ]);
    s.grant(
        drawer,
        owners,
        drawer,
        Edit,
        "creation: Owners, the root role, append-only",
    );
    let olivia_seat = s.grant(
        owners,
        olivia,
        owners,
        Admin,
        "creation: Olivia owns the drawer",
    );
    s.grant(
        descriptor,
        meta,
        descriptor,
        Edit,
        "root edge: the descriptor is rooted in Meta",
    );
    s.grant(
        meta,
        owners,
        meta,
        Edit,
        "creation: owners write the metadata",
    );
    s.grant(
        shared,
        drawer,
        shared,
        Edit,
        "creation, on demand: the drawer reaches what is shared into it",
    );
    s.grant(
        member_managers,
        owners,
        member_managers,
        Admin,
        "creation: Owners, the root role, is an Admin member of MemberManagers",
    );
    let alice_manages = s.grant(
        member_managers,
        alice,
        member_managers,
        Admin,
        "creation: Alice manages members (flat)",
    );
    s.grant(
        members,
        member_managers,
        members,
        Admin,
        "creation: MemberManagers, nested, administer Members",
    );
    s.grant(
        curators,
        member_managers,
        curators,
        Admin,
        "creation: MemberManagers, nested, administer Curators",
    );
    let curators_in_drawer = s.grant(
        olivia,
        curators,
        drawer,
        Edit,
        "an owner adds Curators to the Drawer: curators are content contributors",
    );
    let members_in_drawer = s.grant(
        olivia,
        members,
        drawer,
        Edit,
        "an owner adds Members to the Drawer",
    );
    let members_in_meta = s.grant(
        olivia,
        members,
        meta,
        Read,
        "and lets Members read the metadata",
    );
    let bob_in = s.grant(alice, bob, members, Edit, "Bob joins Members at Edit");
    s.grant(
        alice,
        carol,
        members,
        Read,
        "Carol joins the same role at Read",
    );
    add_relays(s, [owners, olivia, relays, drawer, meta, home_relay]);
    Drawer {
        drawer,
        owners,
        member_managers,
        members,
        curators,
        relays,
        shared,
        meta,
        descriptor,
        delisted,
        olivia,
        alice,
        bob,
        carol,
        dana,
        home_relay,
        members_in_drawer,
        members_in_meta,
        alice_manages,
        curators_in_drawer,
        olivia_seat,
        bob_in,
    }
}

/// The Relays role: ciphertext of content, the metadata in the clear. Split out of `standard`.
fn add_relays(s: &mut Scenario, [owners, olivia, relays, drawer, meta, home_relay]: [P; 6]) {
    s.grant(
        relays,
        owners,
        relays,
        Admin,
        "creation: owners administer Relays",
    );
    s.grant(
        olivia,
        relays,
        drawer,
        Relay,
        "an owner adds Relays: ciphertext only",
    );
    s.grant(olivia, relays, meta, Read, "but Relays read the metadata");
    s.grant(
        olivia,
        home_relay,
        relays,
        Read,
        "the home relay joins Relays at Read",
    );
}

/// Roots a new doc in the drawer, as its creator would, and returns it with its root edge.
pub(crate) fn owned_doc(s: &mut Scenario, d: &Drawer, name: &str) -> (P, Grant) {
    let [doc] = s.cast([name]);
    let root = s.grant(
        doc,
        d.drawer,
        doc,
        Edit,
        "root edge: rooted in the Drawer, whose key is its identity",
    );
    (doc, root)
}

/// Section 3: who reaches what in the standard drawer.
#[test]
fn the_standard_drawer_gives_each_role_its_portfolio() {
    let mut s = scenario!("The standard drawer, v2");
    let d = standard(&mut s);
    let (owned, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [dana_doc] = s.cast(["DanaDoc"]);
    s.grant(
        dana_doc,
        d.dana,
        dana_doc,
        Edit,
        "root edge: DanaDoc is rooted in Dana's own realm",
    );
    s.grant(
        d.dana,
        d.shared,
        dana_doc,
        Edit,
        "Dana shares her doc into Shared",
    );

    s.assert_power(
        owned,
        d.olivia,
        Some(Edit),
        "owners reach what the drawer owns",
    );
    s.assert_power(owned, d.bob, Some(Edit), "an Edit member edits owned docs");
    s.assert_power(owned, d.carol, Some(Read), "a Read member reads them");
    s.assert_power(
        dana_doc,
        d.bob,
        Some(Edit),
        "members reach shared docs through Shared (the Drawer is a member of Shared)",
    );
    s.assert_power(
        dana_doc,
        d.carol,
        Some(Read),
        "Read members read shared docs",
    );
    s.assert_power(
        owned,
        d.home_relay,
        Some(Relay),
        "the relay holds ciphertext of owned docs",
    );
    s.assert_power(dana_doc, d.home_relay, Some(Relay), "and of shared docs");
    s.assert_power(d.descriptor, d.carol, Some(Read), "Members read Meta");
    s.assert_power(d.descriptor, d.home_relay, Some(Read), "Relays read Meta");
    s.assert_power(d.descriptor, d.olivia, Some(Edit), "owners write Meta");
    s.assert_power(
        d.descriptor,
        d.bob,
        Some(Read),
        "an Edit member only reads Meta",
    );
    s.assert_power(
        d.members,
        d.alice,
        Some(Admin),
        "a member manager administers Members",
    );
    s.assert_power(d.members, d.olivia, Some(Admin), "and so does an owner");
    s.assert_power(
        d.members,
        d.bob,
        Some(Edit),
        "a plain member holds only the transit level over Members",
    );
    s.assert_power(
        d.relays,
        d.alice,
        None,
        "a member manager has no say over Relays",
    );
    s.assert_power(
        dana_doc,
        d.dana,
        Some(Edit),
        "Dana, outside the drawer, holds her own doc at Edit",
    );
    s.assert_power(owned, d.dana, None, "and nothing of the drawer's");
    s.finish();
}

/// Section 3, Q14's footnote: the home relay joins Relays at Read, because Relays' own supplies
/// cap content at Relay while Meta is Read. A membership at Relay would cap Meta at Relay too.
#[test]
fn a_relay_level_membership_would_hide_the_metadata_from_the_relay() {
    let mut s = scenario!("A Relay-level membership caps the metadata at Relay");
    let d = standard(&mut s);
    let [thin_relay] = s.cast(["ThinRelay"]);
    s.grant(
        d.olivia,
        thin_relay,
        d.relays,
        Relay,
        "an owner admits a relay at Relay level",
    );
    s.assert_power(
        d.drawer,
        thin_relay,
        Some(Relay),
        "it holds the content as ciphertext",
    );
    s.assert_power(
        d.meta,
        thin_relay,
        Some(Relay),
        "but cannot read the metadata: the membership caps Meta at Relay",
    );
    s.assert_power(
        d.meta,
        d.home_relay,
        Some(Read),
        "the Read-level home relay can",
    );
    s.finish();
}

/// Section 5. The descriptor discovery edge `{issuer: Drawer, audience: Descriptor, subject:
/// Drawer, power: Relay}` conveys only Relay, and puts the descriptor in the drawer's closure.
#[test]
fn the_descriptor_discovery_edge_conveys_only_relay_and_enters_the_closure() {
    let mut s = scenario!("The descriptor discovery edge");
    let [drawer, descriptor, meta, owners, olivia, owned_doc] = s.cast([
        "Drawer",
        "Descriptor",
        "Meta",
        "Owners",
        "Olivia",
        "OwnedDoc",
    ]);
    let descriptor_root = s.grant(
        descriptor,
        meta,
        descriptor,
        Edit,
        "root edge: the descriptor is rooted in Meta",
    );
    s.grant(
        meta,
        owners,
        meta,
        Edit,
        "creation: owners write the metadata",
    );
    s.grant(
        drawer,
        owners,
        drawer,
        Edit,
        "creation: Owners, the root role",
    );
    s.grant(
        owners,
        olivia,
        owners,
        Admin,
        "creation: Olivia owns the drawer",
    );
    s.grant(
        owned_doc,
        drawer,
        owned_doc,
        Edit,
        "root edge: the drawer owns a doc",
    );
    assert!(
        !s.closure_holds(drawer, descriptor_root),
        "without the edge nothing ties the descriptor to the drawer"
    );
    s.assert_power(
        drawer,
        descriptor,
        None,
        "the descriptor has no standing over the drawer",
    );

    let edge = s.grant(
        drawer,
        descriptor,
        drawer,
        Relay,
        "the discovery edge: the Drawer key marks its descriptor",
    );
    s.assert_live(
        edge,
        "the edge is grounded: every node is Admin over itself",
    );
    assert_eq!(s.conveyed(edge), Some(Relay));
    s.assert_power(
        drawer,
        descriptor,
        Some(Relay),
        "it conveys Relay over the drawer",
    );
    s.assert_power(
        owned_doc,
        descriptor,
        Some(Relay),
        "and so ciphertext of what the drawer owns, nothing more",
    );
    s.assert_power(meta, descriptor, None, "it conveys nothing over Meta");
    assert!(
        s.closure_holds(drawer, descriptor_root),
        "the descriptor's own certificates are now in closure(Drawer)"
    );
    s.assert_power(
        descriptor,
        olivia,
        Some(Edit),
        "owners still write the descriptor",
    );
    s.finish();
}

/// FALSE CLAIM (ledger section 1: a transit member "never manages" the role). On Keyline's
/// evaluator any member may invite at or below their own level (patterns.md, "Anyone may
/// invite"): an Edit member's grant over Members is live and the invitee reaches the drawer. The
/// invitation rides its inviter, so it dies with them, and it cannot exceed the inviter's level.
/// Only an Admin member's admission is durable. DESIGN QUESTION: the listing counts any current
/// contributor, so an invitee of a plain member would count as one; decide who may invite.
#[test]
fn a_transit_member_can_invite_but_the_invitation_rides_the_inviter() {
    let mut s = scenario!("A transit member's invitation rides its inviter");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [eve, fay, gus] = s.cast(["Eve", "Fay", "Gus"]);
    let by_bob = s.grant(
        d.bob,
        eve,
        d.members,
        Edit,
        "Bob, an Edit member, invites Eve at Edit",
    );
    s.assert_live(by_bob, "FALSE CLAIM: an Edit member's invitation is live");
    s.assert_power(doc, eve, Some(Edit), "Eve reaches the drawer");
    let too_high = s.grant(d.bob, fay, d.members, Admin, "Bob asks for Admin for Fay");
    s.assert_live(too_high, "live, but clamped to Bob's own level");
    s.assert_power(
        d.members,
        fay,
        Some(Edit),
        "Fay holds Edit over Members, not Admin",
    );
    let by_carol = s.grant(
        d.carol,
        gus,
        d.members,
        Edit,
        "Carol, a Read member, invites Gus at Edit",
    );
    s.assert_live(by_carol, "live: Carol cannot exceed Read");
    s.assert_power(doc, gus, Some(Read), "so Gus reads only");

    s.revoke(d.alice, d.bob_in, "a member manager removes Bob");
    s.assert_dead(by_bob, "Eve's invitation died with her inviter");
    s.assert_power(doc, eve, None, "Eve is out");
    s.assert_power(doc, fay, None, "so is Fay");
    s.assert_power(doc, gus, Some(Read), "Carol's invitee is untouched");
    let by_alice = s.grant(
        d.alice,
        eve,
        d.members,
        Edit,
        "a member manager admits Eve durably",
    );
    s.assert_live(
        by_alice,
        "an Admin member's admission does not ride a transit member",
    );
    s.assert_power(doc, eve, Some(Edit), "Eve is back");
    s.finish();
}

/// What never rotates, and the structural reason: nobody holds Admin over it, or it is the root
/// role. The roles that do rotate each have an Admin holder (an individual or a nested role) who
/// can mint the successor.
#[test]
fn the_nodes_that_never_rotate_have_no_admin_holder_and_the_roles_that_rotate_have_one() {
    let mut s = scenario!("What never rotates");
    let d = standard(&mut s);
    let (owned, root) = owned_doc(&mut s, &d, "OwnedDoc");
    let [frank, child, links] = s.cast(["Frank", "ChildDrawer", "ChildLinks"]);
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
    let people = [d.olivia, d.alice, d.bob, d.carol, d.dana, d.home_relay];

    let never_admin = [
        (
            d.drawer,
            "the Drawer node: its identity; only the Owners role (Edit) reaches it",
        ),
        (
            d.shared,
            "Shared: its creation edge makes the Drawer a member, nobody an admin",
        ),
        (d.meta, "Meta: owners write it at Edit"),
        (
            d.delisted,
            "Delisted: a sink; nobody holds any standing over it",
        ),
        (
            owned,
            "an owned doc: its root edge is Edit, so nobody holds Admin over it (Q4)",
        ),
    ];
    for (node, why) in never_admin {
        for person in people {
            let held = s.standing(person, node);
            assert!(
                held < Some(Admin),
                "{why}: {} holds {held:?}",
                s.name(person)
            );
        }
    }
    s.assert_live(
        root,
        "an owned doc's root edge stays: no Admin holder can revoke it",
    );
    s.assert_power(
        d.owners,
        d.olivia,
        Some(Admin),
        "Owners is the root role: its admins are its own members, no role above can rotate it",
    );
    for (role, why) in [
        (
            d.member_managers,
            "MemberManagers: an owner or a manager administers it",
        ),
        (
            d.members,
            "Members: MemberManagers administer it, so an owner or a manager mints a successor",
        ),
        (d.curators, "Curators: likewise"),
        (d.relays, "Relays: owners administer it"),
        (links, "Links: the child's admin administers it"),
    ] {
        let admin = [d.olivia, frank]
            .into_iter()
            .find(|p| s.standing(*p, role) == Some(Admin));
        assert!(admin.is_some(), "{why}");
    }
    s.assert_power(links, frank, Some(Admin), "the child's admin runs Links");
    s.assert_power(links, d.olivia, None, "and the parent's owners do not");
    s.assert_power(
        d.relays,
        frank,
        None,
        "a child admin has no say in the parent's Relays",
    );
    s.finish();
}

/// Relay-indexable content: a child drawer where the relay holds Read, under a parent where it
/// holds Relay. The relay reads the child's docs and only relays the parent's.
#[test]
fn a_relay_reads_an_indexable_child_and_only_relays_the_parent() {
    let mut s = scenario!("Relay-indexable content: a child where the relay reads");
    let d = standard(&mut s);
    let (parent_doc, _) = owned_doc(&mut s, &d, "ParentDoc");
    let [frank, child, child_doc, links] =
        s.cast(["Frank", "IndexableChild", "IndexableDoc", "ChildLinks"]);
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns the doc relays may index",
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
        Edit,
        "the child includes the parent's members",
    );
    s.grant(
        frank,
        d.relays,
        child,
        Read,
        "and admits the parent's Relays role at Read",
    );
    s.assert_power(
        child_doc,
        d.home_relay,
        Some(Read),
        "the relay reads the child's docs, so it can index them",
    );
    s.assert_power(
        parent_doc,
        d.home_relay,
        Some(Relay),
        "and only relays the parent's",
    );
    s.assert_power(
        child_doc,
        d.bob,
        Some(Edit),
        "parent members edit the child",
    );
    s.finish();
}
