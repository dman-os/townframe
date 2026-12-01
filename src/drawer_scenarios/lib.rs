//! Scenarios that pin the drawer redesign (`docs/scratch/drawers-on-keyline-ledger.md`) on
//! Keyline's own evaluator, so the design cannot drift from what Keyline does.
//!
//! The crate has no public surface: everything is a test module. Each module follows a ledger
//! section, and each scenario renders itself as a rain diagram from the certificates it
//! inserted, so the snapshot under `snapshots/` is generated from what was tested and never
//! drawn by hand. Regenerate with `INSTA_UPDATE=always`.
//!
//! # Ledger claims that turned out false
//!
//! A claim the evaluator refuses is tested as what Keyline does, with `FALSE CLAIM` in the
//! doc comment or assertion message of the test. Grep for it.
//!
//! - Section 1/7, "a transit member never manages the role; devices act alone only up to Edit
//!   and Admin acts need the group key": any member may invite at or below their own level
//!   (`standard::a_transit_member_can_invite_but_the_invitation_rides_the_inviter`,
//!   `realm::devices_act_alone_up_to_edit_and_only_the_group_key_admits_durably`). The invitation
//!   rides the inviter and dies with them, so only an Admin member's (or the group key's)
//!   admission is durable.
//!
//! # Rain limits
//!
//! The rain checker parses every snapshot but does not model an ex-admin's retained admin reach,
//! so it warns that those revocations "do nothing" where Keyline lets them bite. The assertions
//! in the tests, not the diagram's derived annotations, are the reference there.
#![cfg(test)]

mod compromise;
mod invites;
mod links;
mod listing;
mod probes;
mod realm;
mod rotation;
mod scenario;
mod standard;
