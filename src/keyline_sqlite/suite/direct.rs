//! `delegations_about` (by subject) and `delegations_into` (by audience): each delegation with its
//! issuer and what it conveys now. `members` is the flattened answer; the live audiences of
//! `delegations_about` are the direct members cabinet asks for to know whether a principal was
//! delegated to itself, and the issuers are what a listing asks to know who signed a grant.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use future_form::Local;
use futures::executor::block_on;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::conformance::ALICE;
use keyline::test_utils::conformance::BOB;
use keyline::test_utils::conformance::CAROL;
use keyline::test_utils::conformance::DOC;
use keyline::test_utils::conformance::MEMBERS;
use keyline::test_utils::conformance::MODS;
use keyline::test_utils::conformance::OWNERS;
use keyline::test_utils::conformance::d;
use keyline::test_utils::conformance::r;
use keyline::test_utils::id;

use super::fresh_db;
use super::sign;
use crate::Delegated;
use crate::SqliteKeyline;

/// The audiences of `of`'s live delegations, at the most any of them conveys.
fn direct(keyline: &SqliteKeyline<(), sqlite_rs::Database>, of: u8) -> BTreeMap<Identifier, Power> {
    let mut direct = BTreeMap::new();
    for delegated in block_on(keyline.delegations_about(&[id(of)]))
        .expect("the delegations read")
        .remove(0)
    {
        let Some(power) = delegated.conveys else {
            continue;
        };
        direct
            .entry(delegated.audience)
            .and_modify(|held: &mut Power| *held = (*held).max(power))
            .or_insert(power);
    }
    direct
}

/// A member that reaches a subject through a group is a member and not a direct one; the group it
/// was delegated to is direct, at the power the delegation conveys. A revoked delegation conveys
/// nothing, so its audience is neither.
#[test]
fn a_member_through_a_group_is_not_direct_and_a_revoked_audience_is_neither() {
    let keyline = SqliteKeyline::<(), _>::new(fresh_db());
    let bob_edge = d(DOC, BOB, DOC, Power::Edit);
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![
            sign(d(DOC, OWNERS, DOC, Power::Admin)),
            sign(d(OWNERS, ALICE, OWNERS, Power::Edit)),
            sign(bob_edge),
        ],
    ))
    .unwrap();
    assert_eq!(
        direct(&keyline, DOC),
        BTreeMap::from([(id(OWNERS), Power::Admin), (id(BOB), Power::Edit)])
    );
    let flattened = block_on(keyline.members_of(&[id(DOC)])).unwrap().remove(0);
    assert!(flattened.contains_key(&id(ALICE)), "ALICE reaches DOC");
    assert!(block_on(keyline.is_subject(id(DOC))).unwrap());
    assert!(
        !block_on(keyline.is_subject(id(ALICE))).unwrap(),
        "a member is not a subject: nothing was delegated about it"
    );

    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![sign(r::<()>(DOC, &bob_edge))],
    ))
    .unwrap();
    assert_eq!(
        direct(&keyline, DOC),
        BTreeMap::from([(id(OWNERS), Power::Admin)])
    );
}

/// `(issuer, audience, subject, power, conveys)` of each delegation, as fixture ids: the order
/// of the reads is the store's, so the tests compare sets.
fn shapes(
    of: Vec<Delegated>,
) -> BTreeSet<(Identifier, Identifier, Identifier, Power, Option<Power>)> {
    of.into_iter()
        .map(|d| (d.issuer, d.audience, d.subject, d.power, d.conveys))
        .collect()
}

/// A role (MEMBERS) supplied into by two issuers: DOC itself, and ALICE, who holds a second
/// subject (MODS, standing in for a document: the pool signs only its first eight ids) through a
/// grant. Both reads name each issuer, and a supply whose issuer loses standing
/// stays listed and conveys nothing: the listing must see it to de-list it.
#[test]
fn the_issuer_of_each_supply_is_read_by_subject_and_by_audience_and_a_lapsed_one_conveys_nothing() {
    let keyline = SqliteKeyline::<(), _>::new(fresh_db());
    let alice_holds = d(MODS, ALICE, MODS, Power::Admin);
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![
            sign(d(DOC, MEMBERS, DOC, Power::Read)),
            sign(alice_holds),
            sign(d(ALICE, MEMBERS, MODS, Power::Read)),
            // not into MEMBERS: the audience read leaves it out
            sign(d(DOC, BOB, DOC, Power::Edit)),
        ],
    ))
    .unwrap();
    let read = Some(Power::Read);
    assert_eq!(
        shapes(block_on(keyline.delegations_into(id(MEMBERS))).unwrap()),
        BTreeSet::from([
            (id(DOC), id(MEMBERS), id(DOC), Power::Read, read),
            (id(ALICE), id(MEMBERS), id(MODS), Power::Read, read),
        ])
    );
    let about = |keyline: &SqliteKeyline<(), sqlite_rs::Database>| {
        shapes(
            block_on(keyline.delegations_about(&[id(MODS)]))
                .unwrap()
                .remove(0),
        )
    };
    assert_eq!(
        about(&keyline),
        BTreeSet::from([
            (
                id(MODS),
                id(ALICE),
                id(MODS),
                Power::Admin,
                Some(Power::Admin)
            ),
            (id(ALICE), id(MEMBERS), id(MODS), Power::Read, read),
        ])
    );

    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![sign(r::<()>(MODS, &alice_holds))],
    ))
    .unwrap();
    assert_eq!(
        about(&keyline),
        BTreeSet::from([
            (id(MODS), id(ALICE), id(MODS), Power::Admin, None),
            (id(ALICE), id(MEMBERS), id(MODS), Power::Read, None),
        ]),
        "revoking ALICE lapses her supply: still held, conveying nothing"
    );
    assert!(
        shapes(block_on(keyline.delegations_into(id(MEMBERS))).unwrap()).contains(&(
            id(ALICE),
            id(MEMBERS),
            id(MODS),
            Power::Read,
            None
        )),
        "the audience read sees the lapse too"
    );
}

#[test]
fn revocation_signers_include_inert_cuts_but_not_watermarks_or_other_pairs() {
    let store = SqliteKeyline::<(), _>::new(fresh_db());
    let signal = d(DOC, MODS, DOC, Power::Relay);
    let other = d(DOC, MEMBERS, DOC, Power::Relay);
    let unrelated = d(OWNERS, MODS, OWNERS, Power::Relay);
    let cuts = [
        r(ALICE, &signal),
        r(BOB, &signal),
        // Even a zero-byte watermark makes the retain map nonempty.
        r(CAROL, &signal).retaining(BTreeMap::from([(id(DOC), ())])),
        r(BOB, &other),
        r(ALICE, &unrelated),
    ];
    block_on(Keyline::<Local>::insert(
        &store,
        cuts.into_iter().map(sign).collect(),
    ))
    .unwrap();
    let read = || block_on(store.revocation_signers(id(DOC), id(MODS))).unwrap();
    assert!(read().is_empty());
    block_on(Keyline::<Local>::insert(
        &store,
        vec![sign(signal), sign(other), sign(unrelated)],
    ))
    .unwrap();
    let edge = block_on(store.delegations_into(id(MODS)))
        .unwrap()
        .into_iter()
        .find(|d| d.subject == id(DOC))
        .unwrap();
    assert_eq!(edge.conveys, Some(Power::Relay));
    assert_eq!(
        read(),
        BTreeMap::from([(edge.id, BTreeSet::from([id(ALICE), id(BOB)]))])
    );
}

/// A delegation read back through `delegations_to` is the one that was signed, every field
/// included: a root edge's founder claim survives a store reopened on the same database (it is
/// decoded from the stored certificate, not rebuilt from the columns the indexes need). Lost, it
/// would leave every document's first CGKA operation unauthorised after a restart.
#[test]
fn a_root_edge_read_back_after_a_reopen_keeps_its_founder_claim() {
    let db = fresh_db();
    let mut root = d(DOC, ALICE, DOC, Power::Edit);
    root.payload.founder = Some(id(ALICE));
    block_on(Keyline::<Local>::insert(
        &SqliteKeyline::<(), _>::new(db.clone()),
        vec![sign(root)],
    ))
    .unwrap();

    let reopened = SqliteKeyline::<(), _>::new(db);
    let found = block_on(Keyline::<Local>::delegations_to(
        &reopened,
        id(DOC),
        id(ALICE),
    ))
    .unwrap()
    .value;
    assert_eq!(found.len(), 1);
    let (issuer, delegation) = found.values().next().unwrap();
    assert_eq!(*issuer, id(DOC));
    assert_eq!(delegation, &root.payload, "the delegation as signed");
    assert_eq!(delegation.founder, Some(id(ALICE)));
}
