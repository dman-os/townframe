//! `positive_reach_of`: the subjects an audience has positive standing over, through any chain of
//! delegations. It is the reverse of `members` read from the reach index, and like every positive
//! question it ignores revocations.

use std::collections::BTreeSet;

use future_form::Local;
use futures::executor::block_on;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::conformance::ALICE;
use keyline::test_utils::conformance::BOB;
use keyline::test_utils::conformance::DOC;
use keyline::test_utils::conformance::MEMBERS;
use keyline::test_utils::conformance::MODS;
use keyline::test_utils::conformance::OTHER_DOC;
use keyline::test_utils::conformance::OWNERS;
use keyline::test_utils::conformance::d;
use keyline::test_utils::conformance::r;
use keyline::test_utils::id;
use sqlite_rs::Database;

use super::fresh_db;
use super::sign;
use crate::SqliteKeyline;

fn reach(keyline: &SqliteKeyline<(), Database>, of: u8) -> BTreeSet<Identifier> {
    block_on(Keyline::<Local>::positive_reach_of(keyline, id(of)))
        .expect("the reach reads")
        .value
}

fn ids(of: &[u8]) -> BTreeSet<Identifier> {
    of.iter().copied().map(id).collect()
}

/// A member of a group of groups reaches every group above it and the document at the top, and
/// each group reaches what is above it, not what is below: the reverse of `members`.
#[test]
fn a_chain_of_groups_reaches_every_subject_above_it() {
    let keyline = SqliteKeyline::<(), _>::new(fresh_db());
    // ALICE is in OWNERS, which is in MEMBERS, which is in DOC; BOB is only in MEMBERS
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![
            sign(d(DOC, MEMBERS, DOC, Power::Read)),
            sign(d(MEMBERS, OWNERS, MEMBERS, Power::Read)),
            sign(d(OWNERS, ALICE, OWNERS, Power::Read)),
            sign(d(MEMBERS, BOB, MEMBERS, Power::Read)),
        ],
    ))
    .unwrap();
    assert_eq!(reach(&keyline, ALICE), ids(&[OWNERS, MEMBERS, DOC]));
    assert_eq!(reach(&keyline, OWNERS), ids(&[MEMBERS, DOC]));
    assert_eq!(reach(&keyline, BOB), ids(&[MEMBERS, DOC]));
    assert_eq!(reach(&keyline, MEMBERS), ids(&[DOC]));
    assert_eq!(
        reach(&keyline, DOC),
        ids(&[]),
        "nothing is above the document"
    );
    assert_eq!(
        reach(&keyline, OTHER_DOC),
        ids(&[]),
        "an unknown id reaches nothing"
    );
    // the reverse of members: whoever the document's members are reach the document
    let members = block_on(Keyline::<Local>::members(&keyline, id(DOC)))
        .unwrap()
        .value;
    for member in members.keys() {
        assert!(
            block_on(Keyline::<Local>::positive_reach_of(&keyline, *member))
                .unwrap()
                .value
                .contains(&id(DOC))
        );
    }
}

/// Positive reach ignores revocations, as `positive_power` does: a revoked link still reaches
/// (the revoked principal keeps its positive power forever), while `members` no longer lists it.
/// A caller that asks which subjects an operation can move wants exactly this superset.
#[test]
fn a_revoked_link_stays_in_the_positive_reach() {
    let keyline = SqliteKeyline::<(), _>::new(fresh_db());
    let link = d(MEMBERS, OWNERS, MEMBERS, Power::Read);
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![
            sign(d(DOC, MEMBERS, DOC, Power::Read)),
            sign(link),
            sign(d(OWNERS, ALICE, OWNERS, Power::Read)),
        ],
    ))
    .unwrap();
    assert_eq!(reach(&keyline, ALICE), ids(&[OWNERS, MEMBERS, DOC]));
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![sign(r::<()>(MEMBERS, &link))],
    ))
    .unwrap();
    let members = block_on(Keyline::<Local>::members(&keyline, id(DOC)))
        .unwrap()
        .value;
    assert!(
        !members.contains_key(&id(ALICE)),
        "the revocation took ALICE out of the live members"
    );
    assert_eq!(
        reach(&keyline, ALICE),
        ids(&[OWNERS, MEMBERS, DOC]),
        "and left her in the positive reach"
    );
}

/// Two groups that are members of each other reach each other and what is above either, and the
/// read terminates.
#[test]
fn a_cycle_of_groups_reaches_each_other_once() {
    let keyline = SqliteKeyline::<(), _>::new(fresh_db());
    block_on(Keyline::<Local>::insert(
        &keyline,
        vec![
            sign(d(DOC, MEMBERS, DOC, Power::Read)),
            sign(d(MEMBERS, MODS, MEMBERS, Power::Read)),
            sign(d(MODS, MEMBERS, MODS, Power::Read)),
            sign(d(MODS, ALICE, MODS, Power::Read)),
        ],
    ))
    .unwrap();
    assert_eq!(reach(&keyline, MODS), ids(&[MEMBERS, DOC]));
    assert_eq!(reach(&keyline, MEMBERS), ids(&[MODS, DOC]));
    assert_eq!(reach(&keyline, ALICE), ids(&[MODS, MEMBERS, DOC]));
}

/// The read is one range scan of the reach index by audience, never a scan of the table.
#[test]
fn the_reach_read_is_an_index_range_scan() {
    let db = fresh_db();
    let plan = block_on(super::plans::plan(
        &db,
        crate::sqlite::queries::REACH_SUBJECTS_SQL,
        &[sqlite_rs::SqlValue::Blob(id(ALICE).to_bytes().to_vec())],
    ))
    .join("\n");
    assert!(plan.contains("keyline_reach_by_target (n=?)"), "{plan}");
    assert!(!plan.contains("SCAN keyline_reach"), "{plan}");
}
