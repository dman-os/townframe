//! What the drawer service answers with on Keyline (ADR 073): the drawers an individual stands in,
//! how, and the docs each lists; and the request that puts a doc into a drawer.
//!
//! These sit beside the old protocol (`super::protocol`), which the last layer deletes.

use serde::Deserialize;
use serde::Serialize;

use super::node::DrawerRef;
use crate::dmeta::DocId;

/// What a member may do in a drawer's content: a membership carries one of these, never more (a
/// drawer has one participant role, with the level per membership).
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
    /// Admin over the Owners role: an owner, or a member manager reaching it through nesting.
    Owner,
    /// A member (or curator) at this level.
    Member { level: MemberLevel },
    /// The individual stood in the drawer and no longer does, as of this certificate position. The
    /// drawer stays visible until dismissed, so the UI can say why its content disappeared.
    Lapsed { at: u64 },
}

/// How a listed doc belongs to the drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EntryKind {
    /// Rooted at Edit in the drawer's node and attested by a current curator.
    Owned,
    /// Supplied into Shared at Read or Edit by a current curator or higher.
    /// A separate attestation cannot qualify someone else's supply.
    Shared,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum EntryState {
    Listed,
    /// A current curator hides it from the listing. Members still reach it.
    Delisted,
    /// Its signer stopped standing in Curators, at this certificate position.
    Lapsed {
        at: u64,
    },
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
    #[serde(flatten)]
    pub standing: Standing,
    /// The realm's default drawer, the one loose docs go to.
    pub realm_default: bool,
    /// What the drawer lists, delisted entries left out.
    pub docs: Vec<ListedDoc>,
}

/// A curator adds an existing doc to the drawer's listing. To allocate a new
/// drawer-owned doc use `CreateDoc` with an owned placement instead.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddDoc {
    pub drawer: DrawerRef,
    pub doc: DocId,
}

/// The entry the curator added. An unlisted supply is not a successful Add.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedDoc {
    pub doc: DocId,
    pub kind: EntryKind,
}
