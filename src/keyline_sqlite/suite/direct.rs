//! `direct_members_of`: the audiences of a subject's live delegations, without following groups.
//! `members` is the flattened answer; this is what cabinet asks to know whether a principal was
//! delegated to itself.

use std::collections::BTreeMap;

use future_form::Local;
use futures::executor::block_on;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::conformance::ALICE;
use keyline::test_utils::conformance::BOB;
use keyline::test_utils::conformance::DOC;
use keyline::test_utils::conformance::OWNERS;
use keyline::test_utils::conformance::d;
use keyline::test_utils::conformance::r;
use keyline::test_utils::id;

use super::fresh_db;
use super::sign;
use crate::SqliteKeyline;

fn direct(keyline: &SqliteKeyline<(), sqlite_rs::Database>, of: u8) -> BTreeMap<Identifier, Power> {
    block_on(keyline.direct_members_of(&[id(of)]))
        .expect("the direct members read")
        .remove(0)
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
