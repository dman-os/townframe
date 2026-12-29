//! Drawer membership and listings, and the request to add an existing document.

use serde::Deserialize;
use serde::Serialize;

use super::node::DrawerId;
use crate::dmeta::DocId;
use crate::invite::KnownInviteGrantRole;

/// What a member may do with the drawer's content.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemberLevel {
    Read,
    Edit,
}

/// How an individual stands in a drawer now.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "standing", rename_all = "camelCase")]
pub enum Standing {
    /// The individual holds ownership rights in this drawer.
    Owner,
    /// A member (or curator) at this level.
    Member { level: MemberLevel },
    /// A relay member of the drawer's Relays role: it mirrors ciphertext and metadata without a
    /// key to read the content.
    Relay,
    /// The individual lost access. The drawer stays visible until dismissed.
    Lapsed,
}

/// What the caller of a request may do in a drawer: what this node's place in it allows, cut down
/// to the caller's own grant. It tells a view what to offer. Every request is checked again when it
/// is made, as somebody else can change the caller's place at any time.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Permitted {
    /// Edit the documents that exist.
    pub edit: bool,
    /// Create documents the drawer owns and lists, and decide what else it lists.
    pub publish: bool,
    /// The roles the caller may give somebody, directly or by admitting them. If there are any, the
    /// caller may also issue, list and close invites.
    pub grant: Vec<KnownInviteGrantRole>,
    /// The roles the caller may take away. A member can be removed only if what they stand as is
    /// one of these, and moving them to another role also needs that one in `grant`. An owner is
    /// never removed.
    pub remove: Vec<KnownInviteGrantRole>,
}

/// How a listed doc belongs to the drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EntryKind {
    /// This document belongs to the drawer, even when its creator leaves.
    Owned,
    /// This document belongs elsewhere and is shared with the drawer.
    Shared,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum EntryState {
    Listed,
    /// A current curator hides it from the listing. Members still reach it.
    Delisted,
    /// The drawer no longer lists this document. It stays visible until dismissed.
    Lapsed,
}

/// One doc of a drawer's listing.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListedDoc {
    pub doc: DocId,
    pub kind: EntryKind,
    pub state: EntryState,
}

/// One drawer the individual knows.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerView {
    pub drawer: DrawerId,
    /// What the drawer's owners call it. `None` if they gave it no title, or if this node cannot
    /// read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(flatten)]
    pub standing: Standing,
    /// What the caller may do there, which for a lapsed drawer is nothing.
    pub permitted: Permitted,
    /// The realm's default drawer, the one loose docs go to.
    pub realm_default: bool,
    /// The drawer holds this node's own documents: its cartridges, their settings and grants, and
    /// which are installed. Nobody can be let into it. A node made before they had a drawer of their
    /// own keeps them in its default drawer, which is then both.
    pub system: bool,
    /// What the drawer lists, delisted entries left out.
    pub docs: Vec<ListedDoc>,
}

/// A curator adds an existing document to the listing, whether owned by the drawer or shared
/// with it. To create a new drawer-owned document use `CreateDoc` with an owned placement.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddDoc {
    pub drawer: DrawerId,
    pub doc: DocId,
}

/// The entry the curator added. Granting access alone is not a successful Add.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedDoc {
    pub doc: DocId,
    pub kind: EntryKind,
}
