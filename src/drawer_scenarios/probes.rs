//! Ledger section 2: the Keyline facts that constrain every design, Q1 to Q15.
//!
//! Ported from `drawer_probe.rs` (written against the conformance harness at keyhive `25a3de4`,
//! which is the same as the workspace rev `3de53ee` for everything used here). The probes keep
//! the first design's vocabulary: a Collection (the drawer node) and a Writers role. The standard
//! drawer v2 of section 3 is `standard.rs`.

use keyline::power::Power::Admin;
use keyline::power::Power::Edit;
use keyline::power::Power::Read;
use keyline::power::Power::Relay;

use super::scenario::P;
use super::scenario::Scenario;
use super::scenario::scenario;

/// The first design's drawer: Alice runs Writers, and Writers is an Edit (transit) member of the
/// Collection. Returns `(collection, writers)`.
fn old_drawer(s: &mut Scenario, alice: P) -> (P, P) {
    let [collection, writers] = s.cast(["Collection", "Writers"]);
    s.grant(
        writers,
        alice,
        writers,
        Admin,
        "creation: Alice runs Writers",
    );
    s.grant(
        collection,
        writers,
        collection,
        Edit,
        "creation: Writers transits the Collection",
    );
    (collection, writers)
}

/// Q1. Bob supplies a doc he owns. Removing Bob from the drawer does not touch the supply: it
/// rides Bob's standing over the doc, which comes from his own realm. Only Bob can pull it, and
/// then nobody in the drawer can put it back.
#[test]
fn q1_supply_of_an_owned_doc_survives_the_adders_removal() {
    let mut s = scenario!("Q1: a supply of an owned doc survives its adder's removal");
    let [alice, bob] = s.cast(["Alice", "Bob"]);
    let (collection, writers) = old_drawer(&mut s, alice);
    let [bob_doc, bob_realm] = s.cast(["BobDoc", "BobRealm"]);
    s.grant(
        bob_doc,
        bob_realm,
        bob_doc,
        Edit,
        "root edge: BobDoc rooted in Bob's realm",
    );
    s.grant(
        bob_realm,
        bob,
        bob_realm,
        Admin,
        "creation: Bob runs his realm",
    );
    let bob_member = s.grant(alice, bob, writers, Edit, "Bob joins Writers");
    let supply = s.grant(
        bob,
        collection,
        bob_doc,
        Edit,
        "Bob supplies his doc to the Collection",
    );
    s.assert_power(
        bob_doc,
        alice,
        Some(Edit),
        "Alice reaches BobDoc through the Collection",
    );

    s.revoke(alice, bob_member, "Alice removes Bob");
    s.assert_live(
        supply,
        "the supply rides Bob's standing over the doc, not the drawer",
    );
    s.assert_power(bob_doc, alice, Some(Edit), "Alice still reaches BobDoc");

    let alice_supply = s.grant(
        alice,
        collection,
        bob_doc,
        Edit,
        "Alice re-signs a supply; it rests on Bob's",
    );
    s.revoke(bob, supply, "Bob pulls his supply");
    s.assert_dead(alice_supply, "Alice's re-supply had no ground of its own");
    s.assert_power(bob_doc, alice, None, "nobody in the drawer can put it back");
    s.finish();
}

/// Q2. Bob supplies Carol's doc, which he reaches only through drawer A. Carol removes Bob from
/// A: Bob's supply dies, and so does any re-supply by someone whose only route to the doc was
/// Bob's supply.
#[test]
fn q2_supply_of_a_borrowed_doc_dies_with_the_borrowed_standing() {
    let mut s = scenario!("Q2: a supply of a borrowed doc dies with the borrowed standing");
    let [alice, bob, carol] = s.cast(["Alice", "Bob", "Carol"]);
    let (collection, _writers) = old_drawer(&mut s, alice);
    let [carol_doc, carol_realm, coll_a, writers_a] =
        s.cast(["CarolDoc", "CarolRealm", "CollA", "WritersA"]);
    s.grant(
        carol_doc,
        carol_realm,
        carol_doc,
        Edit,
        "root edge: CarolDoc rooted in Carol's realm",
    );
    s.grant(
        carol_realm,
        carol,
        carol_realm,
        Admin,
        "creation: Carol runs her realm",
    );
    s.grant(
        carol,
        coll_a,
        carol_doc,
        Edit,
        "Carol supplies her doc into drawer A",
    );
    s.grant(
        coll_a,
        writers_a,
        coll_a,
        Edit,
        "creation: WritersA transits drawer A",
    );
    s.grant(
        writers_a,
        carol,
        writers_a,
        Admin,
        "creation: Carol runs WritersA",
    );
    let bob_in_a = s.grant(carol, bob, writers_a, Edit, "Bob joins drawer A");
    let bob_supply = s.grant(
        bob,
        collection,
        carol_doc,
        Edit,
        "Bob supplies CarolDoc to the Collection",
    );
    let alice_supply = s.grant(
        alice,
        collection,
        carol_doc,
        Edit,
        "Alice supplies it too, with no route of her own",
    );
    s.assert_power(carol_doc, alice, Some(Edit), "Alice reaches CarolDoc");

    s.revoke(carol, bob_in_a, "Carol removes Bob from A");
    s.assert_dead(
        bob_supply,
        "Bob's standing over CarolDoc was borrowed from A",
    );
    s.assert_dead(
        alice_supply,
        "circular: Alice's only ground was Bob's supply",
    );
    s.assert_power(carol_doc, alice, None, "the doc is out of reach");
    s.finish();
}

/// Q2b. Same, but Alice also stands in A herself: her re-supply survives Bob.
#[test]
fn q2b_a_resupply_survives_when_the_resigner_has_independent_standing() {
    let mut s = scenario!("Q2b: a re-supply survives when its signer has a route of her own");
    let [alice, bob, carol] = s.cast(["Alice", "Bob", "Carol"]);
    let (collection, _writers) = old_drawer(&mut s, alice);
    let [carol_doc, carol_realm, coll_a, writers_a] =
        s.cast(["CarolDoc", "CarolRealm", "CollA", "WritersA"]);
    s.grant(
        carol_doc,
        carol_realm,
        carol_doc,
        Edit,
        "root edge: CarolDoc rooted in Carol's realm",
    );
    s.grant(
        carol_realm,
        carol,
        carol_realm,
        Admin,
        "creation: Carol runs her realm",
    );
    s.grant(
        carol,
        coll_a,
        carol_doc,
        Edit,
        "Carol supplies her doc into drawer A",
    );
    s.grant(
        coll_a,
        writers_a,
        coll_a,
        Edit,
        "creation: WritersA transits drawer A",
    );
    s.grant(
        writers_a,
        carol,
        writers_a,
        Admin,
        "creation: Carol runs WritersA",
    );
    let bob_in_a = s.grant(carol, bob, writers_a, Edit, "Bob joins drawer A");
    s.grant(carol, alice, writers_a, Edit, "Alice is in A too");
    s.grant(
        bob,
        collection,
        carol_doc,
        Edit,
        "Bob supplies CarolDoc to the Collection",
    );
    let alice_supply = s.grant(
        alice,
        collection,
        carol_doc,
        Edit,
        "Alice supplies it as well",
    );

    s.revoke(carol, bob_in_a, "Carol removes Bob from A");
    s.assert_live(alice_supply, "Alice's supply rides her own standing in A");
    s.assert_power(carol_doc, alice, Some(Edit), "Alice still reaches CarolDoc");
    s.finish();
}

/// Q4. A doc rooted in the drawer's Collection at Edit (the drawer owns it). Its creator is on no
/// route: removing them changes nothing, nobody holds Admin over it, and nobody but the discarded
/// keys can revoke the root edge.
#[test]
fn q4_a_drawer_owned_doc_outlives_its_creator_and_nobody_can_pull_it() {
    let mut s = scenario!("Q4: a drawer-owned doc outlives its creator");
    let [alice, bob] = s.cast(["Alice", "Bob"]);
    let (_collection, writers) = old_drawer(&mut s, alice);
    let collection = _collection;
    let [wiki_doc] = s.cast(["WikiDoc"]);
    let bob_member = s.grant(alice, bob, writers, Edit, "Bob joins Writers");
    let root = s.grant(
        wiki_doc,
        collection,
        wiki_doc,
        Edit,
        "root edge: the drawer owns WikiDoc",
    );
    s.assert_power(wiki_doc, bob, Some(Edit), "Bob reaches the doc");

    s.revoke(alice, bob_member, "Alice removes Bob");
    s.assert_power(wiki_doc, bob, None, "Bob is out");
    s.assert_power(wiki_doc, alice, Some(Edit), "Alice stays");

    s.revoke(alice, root, "the drawer's admin tries to pull the doc");
    s.revoke(bob, root, "its creator tries to pull the doc");
    s.assert_live(root, "nobody can revoke the root edge");
    s.assert_power(wiki_doc, alice, Some(Edit), "the doc stays in the drawer");
    s.finish();
}

/// Q6. A child linked into the parent at Admin: the parent's members still reach the child at
/// Edit at most, because they transit the parent's Collection at Edit.
#[test]
fn q6_an_admin_link_conveys_no_more_than_the_parents_transit_level() {
    let mut s = scenario!("Q6: an Admin link conveys only the parent's transit level");
    let [alice, bob] = s.cast(["Alice", "Bob"]);
    let (_parent, writers) = old_drawer(&mut s, alice);
    let [child, child_doc] = s.cast(["ChildCollection", "ChildDoc"]);
    s.grant(alice, bob, writers, Edit, "Bob writes the parent");
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns its doc",
    );
    s.grant(
        child,
        _parent,
        child,
        Admin,
        "link: the parent Collection is an Admin member of the child",
    );
    s.assert_power(
        child_doc,
        bob,
        Some(Edit),
        "Bob reaches the child's doc at Edit",
    );
    s.assert_power(child, bob, Some(Edit), "not Admin over the child");
    s.assert_power(child, alice, Some(Edit), "Alice neither");
    s.finish();
}

/// Q7. Anyone can root a brand-new doc straight into our Collection: the root edge is signed by
/// the new doc's own key and is grounded. Our members reach it, so "who may add" has to be a
/// listing rule, not graph liveness (see `listing.rs`).
#[test]
fn q7_a_strangers_doc_rooted_into_the_collection_reaches_members() {
    let mut s = scenario!("Q7: a stranger roots a doc into our Collection");
    let [alice, bob] = s.cast(["Alice", "Bob"]);
    let (collection, writers) = old_drawer(&mut s, alice);
    let [stranger_doc] = s.cast(["StrangerDoc"]);
    s.grant(alice, bob, writers, Edit, "Bob joins Writers");
    s.grant(
        stranger_doc,
        collection,
        stranger_doc,
        Edit,
        "a stranger roots StrangerDoc in our Collection",
    );
    s.assert_power(stranger_doc, bob, Some(Edit), "our members reach it");
    s.finish();
}

/// Q8. Nested: the parent admin role is an Admin member of the child Writers role. Eve, an
/// ex-parent-admin, keeps the child role in her reach after the parent rotates, so she can still
/// remove the child's members. The cut point at the parent does not hold.
#[test]
fn q8_nested_admin_reach_survives_rotating_the_parent() {
    let mut s = scenario!("Q8: nested admin reach survives rotating the parent");
    let [alice, dan, eve] = s.cast(["Alice", "Dan", "Eve"]);
    let [
        child_doc,
        child,
        child_writers,
        parent_admins,
        parent_admins2,
    ] = s.cast([
        "ChildDoc",
        "Child",
        "ChildWriters",
        "ParentAdmins",
        "ParentAdmins2",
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
        child_writers,
        child,
        Edit,
        "creation: ChildWriters transits the child",
    );
    s.grant(
        child_writers,
        parent_admins,
        child_writers,
        Admin,
        "NESTED: the parent's admin role administers ChildWriters",
    );
    s.grant(
        parent_admins,
        alice,
        parent_admins,
        Admin,
        "creation: Alice runs ParentAdmins",
    );
    let eve_admin = s.grant(alice, eve, parent_admins, Admin, "Eve is a parent admin");
    let dan_member = s.grant(alice, dan, child_writers, Edit, "Dan is a child member");
    s.assert_power(child_doc, dan, Some(Edit), "Dan reaches the child's doc");

    s.revoke(alice, eve_admin, "Alice removes Eve");
    s.grant(
        parent_admins2,
        alice,
        parent_admins2,
        Admin,
        "rotate: ParentAdmins2, run by Alice",
    );
    s.grant(
        alice,
        parent_admins2,
        child_writers,
        Admin,
        "ParentAdmins2 administers ChildWriters too",
    );
    s.assert_power(child_doc, dan, Some(Edit), "nothing changed for Dan");

    s.revoke(
        eve,
        dan_member,
        "the ex-parent-admin removes a child member",
    );
    s.assert_power(
        child_doc,
        dan,
        None,
        "Eve's admin reach over ChildWriters survived the rotation",
    );
    s.finish();
}

/// Q8b. Flat: an individual runs the child's Writers and the parent links only at transit level.
/// An ex-admin of the parent has nothing in the child in reach.
#[test]
fn q8b_flat_child_is_out_of_an_ex_parent_admins_reach() {
    let mut s = scenario!("Q8b: a flat child is out of an ex-parent-admin's reach");
    let [alice, carol, dan, eve] = s.cast(["Alice", "Carol", "Dan", "Eve"]);
    let [child_doc, child, child_writers, parent_admins] =
        s.cast(["ChildDoc", "Child", "ChildWriters", "ParentAdmins"]);
    s.grant(
        child_doc,
        child,
        child_doc,
        Edit,
        "root edge: the child owns its doc",
    );
    s.grant(
        child,
        child_writers,
        child,
        Edit,
        "creation: ChildWriters transits the child",
    );
    s.grant(
        child_writers,
        carol,
        child_writers,
        Admin,
        "FLAT: Carol, an individual, runs ChildWriters",
    );
    s.grant(
        child,
        parent_admins,
        child,
        Edit,
        "transit link: the parent's admins reach the child at Edit",
    );
    s.grant(
        parent_admins,
        alice,
        parent_admins,
        Admin,
        "creation: Alice runs ParentAdmins",
    );
    let eve_admin = s.grant(alice, eve, parent_admins, Admin, "Eve is a parent admin");
    let dan_member = s.grant(carol, dan, child_writers, Edit, "Dan is a child member");
    s.revoke(alice, eve_admin, "Alice removes Eve");
    s.revoke(eve, dan_member, "Eve tries to remove a child member");
    s.assert_live(dan_member, "Eve's revocation is inert");
    s.assert_power(child_doc, dan, Some(Edit), "Dan keeps the child's doc");
    s.finish();
}

/// Q9. A child includes a parent through its own Links role: Links transits the child's
/// Collection (creation edge, signed by the child's Collection key at drawer creation), the
/// child's admin adds the parent's Collection as a Read member of Links. Parent members reach
/// child docs at min(their level, link level), and the child's admin can cut the link alone, with
/// no role in the parent touched.
#[test]
fn q9_a_links_role_lets_the_child_admin_include_and_cut_a_parent() {
    let mut s = scenario!("Q9: a Links role lets the child include and cut a parent");
    let [alice, bob, frank] = s.cast(["Alice", "Bob", "Frank"]);
    let (parent, writers) = old_drawer(&mut s, alice);
    let [child, child_doc, links] = s.cast(["ChildCollection", "ChildDoc", "ChildLinks"]);
    s.grant(alice, bob, writers, Edit, "Bob writes the parent");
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
        "creation: Links transits the child's Collection",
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
        parent,
        links,
        Read,
        "include: the parent Collection reads via Links",
    );
    s.assert_power(
        child_doc,
        bob,
        Some(Read),
        "Edit in the parent, Read through the link",
    );

    s.revoke(frank, link, "the child's admin cuts the link alone");
    s.assert_power(child_doc, bob, None, "the parent's members are out");
    s.finish();
}

/// The drawer used by Q10: the Collection owns a doc; Writers transits it (creation edge, the
/// Collection's key); Alice and Eve run Writers; Bob writes.
struct Rotation {
    alice: P,
    eve: P,
    bob: P,
    collection: P,
    owned_doc: P,
    eve_admin: super::scenario::Grant,
    alice_creation: super::scenario::Grant,
}

fn rotation_drawer(s: &mut Scenario) -> (Rotation, P) {
    let [alice, eve, bob, collection, writers, owned_doc] =
        s.cast(["Alice", "Eve", "Bob", "Collection", "Writers", "OwnedDoc"]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: the Collection owns the doc",
    );
    s.grant(
        collection,
        writers,
        collection,
        Edit,
        "creation: Writers transits the Collection",
    );
    let alice_creation = s.grant(
        writers,
        alice,
        writers,
        Admin,
        "creation: Alice runs Writers",
    );
    let eve_admin = s.grant(alice, eve, writers, Admin, "Eve is a co-admin");
    s.grant(alice, bob, writers, Edit, "Bob writes");
    (
        Rotation {
            alice,
            eve,
            bob,
            collection,
            owned_doc,
            eve_admin,
            alice_creation,
        },
        writers,
    )
}

/// Q10. Alice removes Eve and rotates Writers by herself: she makes Writers2 a member of the
/// Collection (riding HER standing in the Collection, which comes through the old Writers),
/// re-rosters Bob, then seals the old role by revoking her own membership in it. Her grant of
/// Writers2 loses its ground: Bob loses the doc. A regular admin cannot rotate alone.
#[test]
fn q10_an_admin_cannot_rotate_a_role_alone_without_a_permanent_key() {
    let mut s = scenario!("Q10: a regular admin cannot rotate a role alone");
    let (t, _writers) = rotation_drawer(&mut s);
    let [writers2] = s.cast(["Writers2"]);
    s.revoke(t.alice, t.eve_admin, "Alice removes Eve");
    s.grant(
        writers2,
        t.alice,
        writers2,
        Admin,
        "creation: Alice runs Writers2",
    );
    s.grant(
        t.alice,
        writers2,
        t.collection,
        Edit,
        "Alice adds Writers2 to the Collection, on her own standing",
    );
    s.grant(t.alice, t.bob, writers2, Edit, "Alice re-rosters Bob");
    s.assert_power(
        t.owned_doc,
        t.bob,
        Some(Edit),
        "Bob reaches the doc through Writers2",
    );

    s.revoke(
        t.alice,
        t.alice_creation,
        "Alice seals the old role by leaving it",
    );
    s.assert_power(
        t.owned_doc,
        t.bob,
        None,
        "Writers2's membership rode the old role",
    );
    s.finish();
}

/// Q10b. Same rotation, but the Collection's key is kept (Keyline's Steward pattern): it signs
/// Writers2's membership, so sealing the old role costs nothing.
#[test]
fn q10b_a_kept_collection_key_makes_rotation_durable() {
    let mut s = scenario!("Q10b: a kept Collection key makes rotation durable");
    let (t, _writers) = rotation_drawer(&mut s);
    let [writers2] = s.cast(["Writers2"]);
    s.revoke(t.alice, t.eve_admin, "Alice removes Eve");
    s.grant(
        writers2,
        t.alice,
        writers2,
        Admin,
        "creation: Alice runs Writers2",
    );
    s.grant(
        t.collection,
        writers2,
        t.collection,
        Edit,
        "the kept Collection key adds Writers2",
    );
    s.grant(t.alice, t.bob, writers2, Edit, "Alice re-rosters Bob");
    s.revoke(t.alice, t.alice_creation, "Alice seals the old role");
    s.assert_power(t.owned_doc, t.bob, Some(Edit), "Bob keeps the doc");
    s.assert_power(t.owned_doc, t.eve, None, "Eve is out");
    s.finish();
}

/// Q11. Compaction: with the kept Collection key, a successor Collection2 receives only the docs
/// still listed (the kept key supplies them; its standing comes from the root edges), members
/// move to Collection2, and the old Collection is left with no members. A de-listed owned doc
/// becomes unreachable: real removal, at O(docs).
#[test]
fn q11_compaction_through_a_kept_key_removes_a_delisted_owned_doc() {
    let mut s = scenario!("Q11: compaction through a kept key removes a de-listed owned doc");
    let [
        alice,
        bob,
        collection,
        collection2,
        writers,
        owned_doc,
        kept_doc,
    ] = s.cast([
        "Alice",
        "Bob",
        "Collection",
        "Collection2",
        "Writers",
        "OwnedDoc",
        "KeptDoc",
    ]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: to be removed",
    );
    s.grant(
        kept_doc,
        collection,
        kept_doc,
        Edit,
        "root edge: to be kept",
    );
    let membership = s.grant(
        collection,
        writers,
        collection,
        Edit,
        "Writers transits the Collection",
    );
    s.grant(
        writers,
        alice,
        writers,
        Admin,
        "creation: Alice runs Writers",
    );
    s.grant(alice, bob, writers, Edit, "Bob writes");
    s.grant(
        collection,
        collection2,
        kept_doc,
        Edit,
        "the kept key supplies only the kept doc to Collection2",
    );
    s.grant(
        collection2,
        writers,
        collection2,
        Edit,
        "Writers moves to Collection2",
    );
    s.revoke(collection, membership, "and leaves the old Collection");
    s.assert_power(kept_doc, bob, Some(Edit), "the kept doc is reachable");
    s.assert_power(owned_doc, bob, None, "the de-listed owned doc is gone");
    s.finish();
}

/// Q12. The standard drawer (option A, no kept key): Owners is an append-only transit member of
/// the Collection; the owner adds the participant roles; Shared feeds the Collection. Then Alice,
/// who runs Writers, is replaced: Olivia (owner) rotates Writers by herself, and the rotation
/// holds because Olivia's standing comes through Owners, which never rotates.
#[test]
fn q12_standard_drawer_and_an_owner_rotation() {
    let mut s = scenario!("Q12: an owner rotates a role alone, durably");
    let [alice, bob, carol, olivia, dana] = s.cast(["Alice", "Bob", "Carol", "Olivia", "Dana"]);
    let [
        collection,
        owners,
        shared,
        owned_doc,
        dana_doc,
        writers,
        readers,
        writers2,
    ] = s.cast([
        "Collection",
        "Owners",
        "Shared",
        "OwnedDoc",
        "DanaDoc",
        "Writers",
        "Readers",
        "Writers2",
    ]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: the Collection owns the doc",
    );
    s.grant(
        collection,
        owners,
        collection,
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
        shared,
        collection,
        shared,
        Edit,
        "creation: the Collection is a member of Shared",
    );
    s.grant(
        dana_doc,
        dana,
        dana_doc,
        Edit,
        "root edge: DanaDoc is Dana's",
    );
    s.grant(
        dana,
        shared,
        dana_doc,
        Edit,
        "Dana shares her doc into Shared",
    );
    s.grant(olivia, writers, collection, Edit, "Olivia adds Writers");
    s.grant(olivia, readers, collection, Read, "Olivia adds Readers");
    let alice_runs = s.grant(
        writers,
        alice,
        writers,
        Admin,
        "creation: Alice runs Writers",
    );
    s.grant(
        readers,
        alice,
        readers,
        Admin,
        "creation: Alice runs Readers",
    );
    s.grant(alice, bob, writers, Edit, "Bob writes");
    s.grant(alice, carol, readers, Read, "Carol reads");
    s.assert_power(dana_doc, bob, Some(Edit), "Bob edits the shared doc");
    s.assert_power(owned_doc, carol, Some(Read), "Carol reads the owned doc");
    s.assert_power(dana_doc, carol, Some(Read), "Carol reads the shared doc");

    s.grant(
        writers2,
        olivia,
        writers2,
        Admin,
        "rotate: Olivia mints Writers2",
    );
    s.grant(
        olivia,
        writers2,
        collection,
        Edit,
        "Olivia adds Writers2 to the Collection",
    );
    s.grant(olivia, bob, writers2, Edit, "Olivia re-rosters Bob");
    s.revoke(alice, alice_runs, "the old Writers is sealed");
    s.assert_power(dana_doc, bob, Some(Edit), "Bob keeps the shared doc");
    s.assert_power(owned_doc, bob, Some(Edit), "Bob keeps the owned doc");
    s.finish();
}

/// The setup both Q13 scenarios share: Alice's persona is an Admin member of Writers (its role
/// in the drawer), her laptop and phone are both Admin members of the persona.
struct Persona {
    laptop: P,
    phone: P,
    persona: P,
    olivia: P,
    bob: P,
    collection: P,
    owned_doc: P,
    phone_in: super::scenario::Grant,
    old: super::scenario::Grant,
    bob_old: super::scenario::Grant,
}

fn persona_drawer(s: &mut Scenario) -> Persona {
    let [bob, olivia, persona, laptop, phone] =
        s.cast(["Bob", "Olivia", "Persona", "Laptop", "Phone"]);
    let [collection, owners, writers, owned_doc] =
        s.cast(["Collection", "Owners", "Writers", "OwnedDoc"]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: the Collection owns the doc",
    );
    s.grant(
        collection,
        owners,
        collection,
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
        persona,
        laptop,
        persona,
        Admin,
        "creation: the laptop runs the persona",
    );
    let phone_in = s.grant(
        laptop,
        phone,
        persona,
        Admin,
        "the laptop adds the phone as an Admin of the persona",
    );
    let old = s.grant(olivia, writers, collection, Edit, "Olivia adds Writers");
    s.grant(
        writers,
        persona,
        writers,
        Admin,
        "creation: the persona manages Writers",
    );
    let bob_old = s.grant(persona, bob, writers, Edit, "the persona admits Bob");
    Persona {
        laptop,
        phone,
        persona,
        olivia,
        bob,
        collection,
        owned_doc,
        phone_in,
        old,
        bob_old,
    }
}

/// Q13 (first half). If devices are Admin members of a realm proxy group that administers a
/// role, a lost device keeps the group (and the role) in reach: the dropped phone still removes
/// members.
#[test]
fn q13_a_dropped_admin_device_still_removes_members() {
    let mut s = scenario!("Q13: a dropped Admin device still removes members");
    let t = persona_drawer(&mut s);
    s.assert_power(t.owned_doc, t.bob, Some(Edit), "Bob reaches the doc");
    s.revoke(t.laptop, t.phone_in, "the laptop drops the phone");
    s.revoke(t.phone, t.bob_old, "the dropped phone still removes Bob");
    s.assert_power(
        t.owned_doc,
        t.bob,
        None,
        "the persona stays in the phone's admin reach",
    );
    s.finish();
}

/// Q13 (second half). Rotating Writers with the same persona as admin does not help; only a new
/// persona (group) escapes.
#[test]
fn q13_only_a_new_group_escapes_a_dropped_admin_device() {
    let mut s = scenario!("Q13: only a new group escapes a dropped Admin device");
    let t = persona_drawer(&mut s);
    s.revoke(t.laptop, t.phone_in, "the laptop drops the phone");

    let [writers2, writers3, persona2] = s.cast(["Writers2", "Writers3", "Persona2"]);
    s.grant(
        writers2,
        t.persona,
        writers2,
        Admin,
        "rotate: Writers2, run by the same persona",
    );
    s.grant(
        t.olivia,
        writers2,
        t.collection,
        Edit,
        "Olivia swaps the roles",
    );
    let bob_new = s.grant(t.laptop, t.bob, writers2, Edit, "the laptop re-admits Bob");
    s.revoke(t.olivia, t.old, "Olivia retires the old Writers");
    s.revoke(t.phone, bob_new, "the phone removes Bob from Writers2");
    s.assert_power(
        t.owned_doc,
        t.bob,
        None,
        "same persona: the phone still reaches Writers2 through it",
    );

    s.grant(
        persona2,
        t.laptop,
        persona2,
        Admin,
        "a new persona, run by the laptop only",
    );
    s.grant(
        writers3,
        persona2,
        writers3,
        Admin,
        "creation: Persona2 administers Writers3",
    );
    s.grant(
        t.olivia,
        writers3,
        t.collection,
        Edit,
        "Olivia adds Writers3",
    );
    let bob_newest = s.grant(t.laptop, t.bob, writers3, Edit, "the laptop re-admits Bob");
    s.revoke(t.phone, bob_newest, "the phone tries again");
    s.assert_live(bob_newest, "the phone's revocation is inert");
    s.assert_power(
        t.owned_doc,
        t.bob,
        Some(Edit),
        "new persona: Bob keeps the doc",
    );
    s.finish();
}

/// Q14. One Members role, levels per membership; Relays reads Meta but only relays content.
#[test]
fn q14_one_members_role_carries_each_members_level() {
    let mut s = scenario!("Q14: one Members role carries each member's level");
    let [alice, bob, carol, home_relay] = s.cast(["Alice", "Bob", "Carol", "HomeRelay"]);
    let [collection, writers, meta, descriptor, owned_doc, relays] = s.cast([
        "Collection",
        "Writers",
        "Meta",
        "Descriptor",
        "OwnedDoc",
        "Relays",
    ]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: the Collection owns the doc",
    );
    s.grant(
        descriptor,
        meta,
        descriptor,
        Edit,
        "root edge: the descriptor is rooted in Meta",
    );
    s.grant(
        collection,
        writers,
        collection,
        Edit,
        "creation: Writers transits the Collection",
    );
    s.grant(meta, writers, meta, Read, "creation: Writers reads Meta");
    s.grant(
        writers,
        alice,
        writers,
        Admin,
        "creation: Alice runs Writers",
    );
    s.grant(alice, bob, writers, Edit, "Bob joins at Edit");
    s.grant(
        alice,
        carol,
        writers,
        Read,
        "Carol joins the same role at Read",
    );
    s.grant(
        collection,
        relays,
        collection,
        Relay,
        "creation: Relays hold Relay over the Collection",
    );
    s.grant(meta, relays, meta, Read, "creation: Relays read Meta");
    s.grant(relays, alice, relays, Admin, "creation: Alice runs Relays");
    s.grant(
        alice,
        home_relay,
        relays,
        Read,
        "the home relay joins Relays",
    );
    s.assert_power(owned_doc, bob, Some(Edit), "Bob edits");
    s.assert_power(owned_doc, carol, Some(Read), "Carol reads");
    s.assert_power(descriptor, carol, Some(Read), "Carol reads the metadata");
    s.assert_power(
        owned_doc,
        home_relay,
        Some(Relay),
        "the relay holds only ciphertext of the content",
    );
    s.assert_power(
        descriptor,
        home_relay,
        Some(Read),
        "the relay reads the metadata",
    );
    s.finish();
}

/// Q15. Realm proxy as Keyline's Steward: its key is kept (the keyring) and signs device
/// additions; devices are Edit members of the proxy, never Admin. The proxy is an Admin member of
/// Writers. Losing the phone: the proxy key revokes the phone, and the phone's revocations are
/// inert because it never held Admin over anything. Nothing in the drawer rotates. Devices alone
/// act at Edit; Admin acts (adding a member that outlives any device) are signed with the proxy
/// key.
#[test]
fn q15_a_steward_style_realm_proxy_loses_a_device_without_rotating_anything() {
    let mut s =
        scenario!("Q15: a Steward-style realm proxy loses a device without rotating anything");
    let [bob, proxy, laptop, phone] = s.cast(["Bob", "RealmProxy", "Laptop", "Phone"]);
    let [collection, writers, owned_doc] = s.cast(["Collection", "Writers", "OwnedDoc"]);
    s.grant(
        owned_doc,
        collection,
        owned_doc,
        Edit,
        "root edge: the Collection owns the doc",
    );
    s.grant(
        collection,
        writers,
        collection,
        Edit,
        "creation: Writers transits the Collection",
    );
    s.grant(
        writers,
        proxy,
        writers,
        Admin,
        "creation: the proxy manages Writers",
    );
    s.grant(
        proxy,
        laptop,
        proxy,
        Edit,
        "the proxy key adds the laptop at Edit",
    );
    let phone_in = s.grant(
        proxy,
        phone,
        proxy,
        Edit,
        "the proxy key adds the phone at Edit",
    );
    let bob_by_proxy = s.grant(
        proxy,
        bob,
        writers,
        Edit,
        "an Admin act, signed with the proxy key",
    );
    s.assert_power(owned_doc, phone, Some(Edit), "the phone acts at Edit");
    s.assert_power(
        writers,
        laptop,
        Some(Edit),
        "devices hold the proxy's power only up to Edit",
    );

    s.revoke(proxy, phone_in, "the proxy key revokes the lost phone");
    s.revoke(phone, bob_by_proxy, "the lost phone tries to revoke Bob");
    s.assert_power(owned_doc, phone, None, "the phone is out");
    s.assert_power(
        owned_doc,
        bob,
        Some(Edit),
        "the lost phone can revoke nothing",
    );
    s.assert_power(owned_doc, laptop, Some(Edit), "the laptop is untouched");
    s.finish();
}
