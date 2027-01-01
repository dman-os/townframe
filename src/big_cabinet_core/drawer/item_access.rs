//! Why an item in a drawer can be read or edited, for whoever is about to share it or take it back.

use serde::Deserialize;
use serde::Serialize;

use super::Can;
use super::Entry;
use super::Item;
use super::MemberId;
use super::ShareId;
use super::node::DrawerId;

/// Explain who reaches one item through a drawer. [`ListEntries`](super::ListEntries) answers what
/// the caller may do with everything a drawer lists; this answers why, for one item.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DescribeAccess {
    pub drawer: DrawerId,
    /// An item the drawer lists or listed, or one this node reaches from there without that.
    pub item: Item,
}

/// Who reaches an item through a drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemAccess {
    /// The item as [`ListEntries`](super::ListEntries) shows it, whether the drawer lists it or not.
    pub entry: Entry,
    pub listing: Listing,
    /// What everybody in the drawer may do with the item, as far as their own role goes. Taking the
    /// item off the list leaves it as it is.
    pub drawer_has: Can,
    /// The grants in effect that this drawer has to do with. An item the drawer owns needs none for the
    /// drawer itself.
    pub grants: Vec<ItemGrant>,
}

/// Whether a drawer lists an item. Closed, as [`Can`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Listing {
    Listed,
    /// Taken off the list. A curator can add it again.
    Removed,
    Unlisted,
}

/// One grant on an item, by one identity to one audience.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemGrant {
    pub to: GrantedTo,
    /// Who, when it is `member`. They may have left the drawer: a share outlives the membership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<MemberId>,
    pub can: Can,
    /// What withdraws the grant ([`Unshare`](super::Unshare)). Absent for one somebody else made, and
    /// for one made from a drawer the caller may not withdraw from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<ShareId>,
}

/// Whom a grant is for, as seen from the drawer asked about. Closed, as [`Can`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum GrantedTo {
    /// Everybody in the drawer.
    Drawer,
    /// One member of it.
    Member,
    /// Another drawer, given from this one.
    Elsewhere,
}
