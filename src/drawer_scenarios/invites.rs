//! Ledger section 10, item 6: invites. A ticket carries a fresh front key. Redeeming is the
//! invitee adding their realm proxy group to Front with that key. Admitting is a member manager
//! granting that group directly into Members. Front has no standing in the drawer, so a leaked
//! front key lets someone ask, never enter.

use keyline::power::Power::Edit;

use super::scenario::scenario;
use super::standard::owned_doc;
use super::standard::standard;

#[test]
fn a_front_key_lets_someone_ask_and_a_member_manager_admits() {
    let mut s = scenario!("Invites: redeem on Front, admit into Members");
    let d = standard(&mut s);
    let (doc, _) = owned_doc(&mut s, &d, "OwnedDoc");
    let [front, ivy, mallory] = s.cast(["Front", "IvyGroup", "MalloryGroup"]);

    let redeem = s.grant(
        front,
        ivy,
        front,
        Edit,
        "redeem: Ivy's group, holding the ticket's front key, joins Front",
    );
    s.assert_live(redeem, "the front key is the root of Front");
    s.assert_power(front, ivy, Some(Edit), "Ivy's group stands in Front");
    s.assert_power(d.drawer, front, None, "Front has no standing in the drawer");
    s.assert_power(doc, ivy, None, "so redeeming gets Ivy nothing");

    let leaked = s.grant(
        front,
        mallory,
        front,
        Edit,
        "the front key leaks: Mallory's group asks too",
    );
    s.assert_live(leaked, "anyone with the key can ask");
    let pending = s.members_of(front);
    assert_eq!(
        pending.keys().copied().collect::<Vec<_>>(),
        [ivy, mallory],
        "the asks, readable on Front"
    );
    let grab = s.grant(
        front,
        mallory,
        d.drawer,
        Edit,
        "Mallory tries to grant herself standing with the front key",
    );
    s.assert_dead(grab, "Front holds nothing in the drawer to grant");
    s.assert_power(doc, mallory, None, "she did not enter");

    let admit = s.grant(
        d.alice,
        ivy,
        d.members,
        Edit,
        "admit: a member manager grants Ivy's group directly into Members",
    );
    s.assert_live(admit, "an Admin act in the drawer");
    s.assert_power(doc, ivy, Some(Edit), "Ivy is in");
    s.assert_power(doc, mallory, None, "Mallory is not");

    s.revoke(
        front,
        admit,
        "the front key tries to withdraw the admission",
    );
    s.assert_live(admit, "Front has no authority over Members");
    s.assert_power(doc, ivy, Some(Edit), "Ivy stays");
    s.finish();
}
