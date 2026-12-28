//! Drawer membership and listings, and the request to add an existing document.

use serde::Deserialize;
use serde::Serialize;

use super::node::DrawerRef;
use crate::dmeta::DocId;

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
    pub drawer: DrawerRef,
    /// What the drawer's owners call it. `None` if they gave it no title, or if this node cannot
    /// read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(flatten)]
    pub standing: Standing,
    /// The realm's default drawer, the one loose docs go to.
    pub realm_default: bool,
    /// What the drawer lists, delisted entries left out.
    pub docs: Vec<ListedDoc>,
}

/// A curator adds an existing document to the listing, whether owned by the drawer or shared
/// with it. To create a new drawer-owned document use `CreateDoc` with an owned placement.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddDoc {
    pub drawer: DrawerRef,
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
