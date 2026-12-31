//! The collection API: a drawer is a set of items, and these are the request, result and error
//! types for acting on that set — add, remove, list/watch, create into it, and share explicitly.
//!
//! Types only: no service handlers and no protocol variants yet (those land with the roster
//! projection and the add/remove/create work). The caller's grant travels in the request envelope,
//! so no request here carries a `capability` body field — a deliberate break from the old requests.
//!
//! [`Item`], [`Share`] and [`Change`] are open unions: a member this build does not know is carried
//! untouched ([`crate::datum::UnknownMember`]), so a listing or a request survives a peer that
//! knows a future member. The closed vocabularies ([`Level`], [`Can`], [`DenyAction`]) refuse a
//! value outside them, because an operation must interpret those to act.

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

use super::GroupKey;
use super::node::DrawerId;
use super::views::EntryKind;
use crate::dmeta::DocId;
use crate::doc::CommandId;

/// The collection API's union-member namespace. `Item`/`Share`/`Change` are service unions, not
/// stored datums, but their members are published as member declarations under this authority so the
/// open unions publish a Lexicon (a union ref must be an NSID) while still carrying unknown members.
/// The authority is a naming namespace, not a storable datum.
const MEMBER_AUTHORITY: &str = "org.example.daybook.drawer.entries";

/// One thing a drawer lists: a document, or a child drawer. Open, so an item kind a newer build
/// adds is carried rather than making the listing unreadable; only an operation that must act on
/// the item refuses an unknown member.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Doc(DocItem),
    Drawer(DrawerItem),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

impl Item {
    /// A document item naming `doc`.
    pub fn doc(doc: DocId) -> Self {
        Self::Doc(DocItem {
            doc,
            extra: Default::default(),
        })
    }

    /// A child-drawer item naming `drawer`.
    pub fn drawer(drawer: DrawerId) -> Self {
        Self::Drawer(DrawerItem {
            drawer,
            extra: Default::default(),
        })
    }
}

/// The document an [`Item::Doc`] lists, tagged by its member NSID. The id is the document's own, the
/// same across every drawer that lists it. A service-union member published as a member declaration,
/// not a stored datum.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "docItem")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocItem {
    pub doc: DocId,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// The child drawer an [`Item::Drawer`] lists, tagged by its member NSID, by its drawer id. A
/// service-union member published as a member declaration, not a stored datum.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "drawerItem")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerItem {
    pub drawer: DrawerId,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// What an add asks the drawer to grant on the item, beside listing it. Required on [`AddEntry`]
/// with no default: listing never grants access by itself, so the caller must state the grant (or
/// its absence) explicitly. Open, so a future grant shape is carried.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Share {
    None(NoShare),
    Grant(ShareGrant),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

impl Share {
    /// List the item without granting anything on it.
    pub fn none() -> Self {
        Self::None(NoShare::new())
    }

    /// List the item and grant `level` on it, signed by this node's seat in `from`.
    pub fn grant(level: Level, from: DrawerId) -> Self {
        Self::Grant(ShareGrant {
            level,
            from,
            extra: Default::default(),
        })
    }
}

/// The marker for [`Share::None`], tagged by its member NSID: an explicit "grant nothing".
/// `empty: true` is the crate's convention for a member with nothing to say; later fields land beside
/// it without a new tag. A service-union member published as a member declaration, not a stored datum.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "noShare")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoShare {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty: Option<bool>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl NoShare {
    /// The empty marker, as the other empty members are built.
    pub fn new() -> Self {
        Self {
            empty: Some(true),
            extra: Default::default(),
        }
    }
}

impl Default for NoShare {
    fn default() -> Self {
        Self::new()
    }
}

/// Grant `level` on the item, tagged by its member NSID. Sharing more than the signing seat holds is
/// refused, not lowered. A service-union member published as a member declaration, not a stored
/// datum.
///
/// `from` is the drawer the item is shared from. A node has a separate identity in each drawer, and
/// the one in this drawer signs: the drawer's own id when its members already reach the item there,
/// another drawer's to bring the item over. Signing from another drawer shows both sets of members
/// that the two identities belong to one node, so it is stated and never chosen for the caller. The
/// grant ends if that identity loses its access.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "shareGrant")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareGrant {
    pub level: Level,
    pub from: DrawerId,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// The access a grant gives or a listing reports. Closed: an operation must order and check it, so
/// a value outside this vocabulary is refused rather than carried.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Level {
    Read,
    Edit,
}

// A closed vocabulary carried inside a datum member needs a shape. The wire form stays the plain
// serde enum's, as `MemberLevel`'s is; only the shape is stated here.
impl crate::datum::DatumShape for Level {
    const SHAPE: crate::datum::Shape = crate::datum::Shape::Str {
        openness: crate::datum::Openness::Closed,
        known: &["read", "edit"],
    };
}

/// What the caller can do with an item right now, computed from live authority. Closed, as
/// [`Level`]; `None` means the entry is listed but grants the caller nothing.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Can {
    None,
    Read,
    Edit,
}

/// Add an item to a drawer's listing, granting what `share` states. Listing never grants access by
/// itself and the grant is explicit; a removal this add has not seen still wins.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddEntry {
    /// Retry the same add on this node, across lost replies and restarts.
    pub command: CommandId,
    /// The drawer whose listing the item joins.
    pub drawer: DrawerId,
    /// The document or child drawer to list.
    pub item: Item,
    /// Required, no default: the caller states the grant (or [`Share::None`]) explicitly.
    pub share: Share,
}

/// Remove an item from a drawer's listing. Removal never revokes access; it wins over an add that
/// had not seen it.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoveEntry {
    /// Retry the same removal on this node.
    pub command: CommandId,
    pub drawer: DrawerId,
    pub item: Item,
}

/// List a drawer's entries and watch them in one long poll (ADR cursor-consumption-is-long-poll).
/// Start with `after = 0`, send each answer's `through` as the next `after`, and there is the whole
/// listing once `caughtUp`. Going on from there with a hold is the watch.
///
/// Changes come in the order they happened. An item that changed several times comes once, as it is
/// now, and one that did not change can come again: a put replaces what the caller had of the item.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ListEntries {
    pub drawer: DrawerId,
    /// The cursor the caller last consumed. `0` replays the listing's current state.
    #[serde(default)]
    pub after: u64,
    /// The most changes one page carries. `0` asks for the default page size.
    #[serde(default)]
    pub limit: u32,
    /// How long the server may hold an otherwise empty page. `0` answers at once.
    #[serde(default)]
    pub hold_ms: u32,
    /// List what was removed instead of what is listed, for a curator to review and add back.
    #[serde(default)]
    pub removed: bool,
}

/// Give one member of a drawer access to a document without listing it, signed by this node's seat in
/// that drawer. Refused if the seat holds less than `level`. The grant is the member's own: it
/// outlives their membership and ends when it is withdrawn or the seat loses its access.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ShareDoc {
    /// Retry the same share on this node.
    pub command: CommandId,
    /// The document to grant access on, without listing it.
    pub doc: DocId,
    /// The member the grant is for, one of `from`'s.
    pub with: MemberId,
    /// The access the grant gives.
    pub level: Level,
    /// The drawer the document is shared from, as for [`ShareGrant::from`].
    pub from: DrawerId,
}

/// Withdraw a grant by its id, whichever request made it. What it gave is taken back at every level.
/// Listing is not changed, and neither is access the same audience has some other way. Needs Write
/// on the drawer the grant was made from, because it can undo what somebody else gave there.
///
/// A seat that manages a shared child drawer takes back every grant of it to that audience, not only
/// its own.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Unshare {
    /// Retry the same withdrawal on this node.
    pub command: CommandId,
    pub share: ShareId,
}

/// One entry of a drawer's listing. `youCan` is computed from live authority, never stored; losing
/// access leaves the entry listed at `Can::None` until a curator removes it.
///
/// `you_can` is what this node's identity in this drawer may do, within the caller's grant. A stronger
/// one through another drawer is not counted, because using it would sign as somebody else.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub item: Item,
    pub you_can: Can,
    pub origin: EntryKind,
    /// The member who added it, once the signing device maps to its member; absent until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_by: Option<MemberId>,
}

// A service view carried inside a change member, not a stored datum object: an opaque leaf, as
// `DrawerId` is. Its wire form is the plain serde struct's.
impl crate::datum::DatumShape for Entry {
    const SHAPE: crate::datum::Shape = crate::datum::Shape::Value;
}

/// What [`AddEntry`] answers: the entry as listed, and the grant's id when one was made.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Added {
    pub entry: Entry,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share: Option<ShareId>,
}

/// What [`RemoveEntry`] answers: the access this drawer still gives its members on the item, since
/// a removal takes none away.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Removed {
    pub drawer_still_has: Can,
}

/// What [`ShareDoc`] answers: the id of the grant that was made.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Shared {
    pub share: ShareId,
}

/// One page of a listing long poll. `caughtUp` says nothing follows it yet. `complete` says that it is
/// the whole listing by itself: it started from 0 and nothing follows, so what it does not name isn't
/// there.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryPage {
    pub changes: Vec<Change>,
    /// The cursor to send next. Every change here is at or below it.
    pub through: u64,
    pub caught_up: bool,
    pub complete: bool,
}

/// One revision-stamped fact a listing poll delivers: an entry put, or an item gone. Open, so a
/// future change kind is carried.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    Put(PutChange),
    Gone(GoneChange),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

impl Change {
    /// An entry was put (added or updated).
    pub fn put(entry: Entry) -> Self {
        Self::Put(PutChange {
            entry,
            extra: Default::default(),
        })
    }

    /// An item is gone from the listing.
    pub fn gone(item: Item) -> Self {
        Self::Gone(GoneChange {
            item,
            extra: Default::default(),
        })
    }
}

/// The entry a [`Change::Put`] delivers, tagged by its member NSID. A service-union member published
/// as a member declaration, not a stored datum.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "putChange")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutChange {
    pub entry: Entry,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// The item a [`Change::Gone`] reports as no longer listed, tagged by its member NSID. A service-union
/// member published as a member declaration, not a stored datum.
#[macros::datum(authority = MEMBER_AUTHORITY, name = "goneChange")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoneChange {
    pub item: Item,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// The action a [`EntryError::Denied`] refusal names. Closed: it is a service vocabulary the
/// caller must interpret, not a value to carry.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DenyAction {
    Curate,
    Share,
}

impl DenyAction {
    /// The wire spelling of the action, as the closed vocabulary serializes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Curate => "curate",
            Self::Share => "share",
        }
    }
}

impl fmt::Display for DenyAction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A drawer's realm proxy as an opaque per-drawer member id. It names the proxy a membership is
/// recorded under; it is **never** authority — an id selects a resource, it does not grant anything.
/// Serialized as the [`GroupKey`]'s text form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemberId(pub GroupKey);

/// The text form `Display` writes, as for [`GroupKey`]. An opaque leaf: a derived newtype schema
/// would be a `$ref` with siblings, which Lexicon cannot state.
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for MemberId {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "MemberId".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::MemberId").into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "string" })
    }
}

impl fmt::Display for MemberId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for MemberId {
    type Err = super::InvalidGroupKey;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

/// The id of a grant: what one seat gave one audience on one item. Raising the level keeps the id.
/// Opaque text, bounded as a [`CommandId`] is. It identifies a grant, never authority.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct ShareId(String);

impl ShareId {
    /// The longest a grant id may be, bounded as a [`CommandId`] is.
    pub const MAX_BYTES: usize = 256;

    /// The grant id's opaque text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ShareId {
    type Error = EntryError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty() || value.len() > Self::MAX_BYTES {
            return Err(EntryError::Invalid);
        }
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for ShareId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .try_into()
            .map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for ShareId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// The collection API's errors. The wire vocabulary is the variant names, as the other service
/// errors spell theirs. `NotFound` also covers things the caller may not know about, so a refusal
/// does not disclose a hidden resource; `Unavailable` means permission could not be checked and
/// nothing changed, distinct from a denial.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum EntryError {
    /// The item, drawer, doc or grant is unknown here, or not knowable by the caller.
    #[error("not found")]
    NotFound,
    /// The caller's standing does not permit this action.
    #[error("not authorized to {action}")]
    Denied { action: DenyAction },
    /// Permission could not be checked; nothing changed. This is not a refusal.
    #[error("unable to check permissions")]
    Unavailable,
    /// The grant was made but the entry was not added (curator rights lost between the two steps).
    #[error("shared but not added: {share}")]
    SharedButNotAdded { share: ShareId },
    /// The command id was already used for a different request.
    #[error("command {command} was used for a different request")]
    CommandReused { command: CommandId },
    /// The command id has not settled yet.
    #[error("command {command} has not settled yet")]
    CommandInFlight { command: CommandId },
    /// A request named a value that is not valid (an id, a level, a share).
    #[error("invalid request")]
    Invalid,
}

#[cfg(test)]
#[path = "entries_tests.rs"]
mod tests;
