//! The drawer service: creating drawers, the realm's default
//! drawer, the drawers an individual stands in, putting docs in, and changing who is in a drawer.
//!
//! The service resolves the acting individual from the call's capability and origin. A [`HostScope`]
//! limits which drawers a capability can reach; it cannot grant access the individual lacks.

use std::collections::BTreeMap;

use method_core::ContextError;
use serde::Deserialize;
use serde::Serialize;
use service_core_rs::declare_service_protocol;

use super::DrawerAccess;
use super::GroupKey;
// The collection API's read and write operations. Their types live in `entries`; the service
// re-exports them as it does the invite and profile requests.
pub use super::entries::AddEntry;
pub use super::entries::Added;
pub use super::entries::CreateDoc;
pub use super::entries::Created;
pub use super::entries::EntryError;
pub use super::entries::EntryPage;
pub use super::entries::ListEntries;
pub use super::entries::RemoveEntry;
pub use super::entries::Removed;
pub use super::entries::ShareId;
use super::node::DocKind;
use super::node::DrawerId;
use super::node::DrawerRef;
use super::views::AddDoc;
use super::views::AddedDoc;
use super::views::DrawerView;
use super::views::MemberLevel;
use crate::authority::CapId;
use crate::authority::Capability;
use crate::authority::Rights;
use crate::dmeta::DocId;
use crate::dmeta::Uuid7;
use crate::profile::VerificationStatus;

pub mod invites;
pub use invites::DrawerInvites;
pub use invites::InviteAction;
pub use invites::InviteAdmissionView;
pub use invites::InviteBidView;
pub use invites::InvitePreview;
pub use invites::InviteView;
pub use invites::IssueInvite;
pub use invites::IssuedInvite;
pub use invites::ListInvites;
pub use invites::ListSubmittedBids;
pub use invites::ManageInvite;
pub use invites::OpenInvite;
pub use invites::OpenedInvite;
pub use invites::SubmitInviteBid;
pub use invites::SubmittedBidState;
pub use invites::SubmittedBidView;
pub use invites::SubmittedBids;
pub use invites::SubmittedInviteBid;

pub mod profiles;
pub use profiles::ChangeProfile;
pub use profiles::DescribeProfile;
pub use profiles::DescribedProfile;
pub use profiles::FetchProfile;
pub use profiles::FetchedProfile;
pub use profiles::OwnProfile;
pub use profiles::PresentProfile;
pub use profiles::PresentedAs;
pub use profiles::ProfileFetch;

/// A key of an individual or group a request names: 32 bytes, in the text form of a [`GroupKey`].
pub type PrincipalKey = GroupKey;

/// What a handle minted by this service may touch. The operator and an actor presenting its own
/// identity are not scoped.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HostScope {
    /// The drawers the handle may name in a request, each at the level it may act at: `Read` lists
    /// and opens it, `Write` also puts docs in it and knows or dismisses it, `Admin` also changes its
    /// members, links and listing. The handle cannot grant rights the caller lacks.
    pub drawers: BTreeMap<DrawerId, DrawerAccess>,
    /// Whether it may create drawers and resolve the default drawer (which creates on first use).
    pub create: bool,
    /// UNSTABLE: whether this capability names every current and future drawer at Admin-equivalent
    /// reach, including drawer creation, invite opening and bidding. This only removes capability
    /// narrowing; Keyline still decides the acting individual's standing in each drawer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub drawer_steward: bool,
}

impl HostScope {
    /// Whether every drawer and the creation right of `self` is within `wider`.
    pub fn is_within(&self, wider: &HostScope) -> bool {
        (!self.drawer_steward || wider.drawer_steward)
            && self.drawers.iter().all(|(drawer, level)| {
                wider.drawer_steward || wider.drawers.get(drawer).is_some_and(|held| level <= held)
            })
            && (!self.create || wider.create || wider.drawer_steward)
    }
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum DrawersError {
    #[error("request context failed: {0}")]
    Context(#[from] ContextError),
    /// The caller or their capability does not permit this operation.
    #[error("not authorized for this drawer operation")]
    Denied,
    /// Permission could not be checked. This is not a refusal.
    #[error("unable to check permissions")]
    AuthorityUnavailable,
    #[error("command {command} was used for a different request")]
    CommandReused { command: crate::doc::CommandId },
    #[error("command {command} has not settled yet")]
    CommandInFlight { command: crate::doc::CommandId },
    #[error("the drawer does not list {doc}")]
    NotListed { doc: DocId },
    /// The drawer does not support this operation, for example before managed links are enabled.
    #[error("this operation is not available for this drawer")]
    OperationUnavailable,
    /// The drawer holds this node's own documents, so nobody else is let into it
    /// ([`DrawerView::system`]).
    #[error("this drawer holds the node's own documents and can't be shared")]
    SystemDrawer,
    /// The drawer is unknown or unreadable here.
    #[error("{0} is not a drawer this node can read")]
    UnknownDrawer(DrawerId),
    /// A request named a key that is not a valid public key.
    #[error("{0} is not a valid key")]
    InvalidKey(PrincipalKey),
    /// The named key has no membership of the drawer that this change could move.
    #[error("{0} is neither a member nor a curator of this drawer")]
    NotAMember(PrincipalKey),
    /// A request named a value that is not a doc id.
    #[error("{0} is not a doc id")]
    InvalidDoc(DocId),
    /// The link is malformed or unsupported.
    #[error("invalid invite link")]
    InvalidInviteLink,
    /// No matching invitation or bid exists for this drawer.
    #[error("invitation or bid not found")]
    InviteNotFound,
    /// The invite was closed and no longer accepts bids or admissions.
    #[error("the invite is closed")]
    InviteClosed,
    /// The invite's expiry timestamp has passed.
    #[error("the invite has expired")]
    InviteExpired,
    /// The bid was already decided or the applicant already admitted.
    #[error("the invite bid has already been decided")]
    DuplicateInviteBid,
    /// The submitted material does not identify a unique bid.
    #[error("the invitation bid is ambiguous")]
    AmbiguousInviteBid,
    /// Hosting could not be confirmed in time. The caller can try again.
    #[error("hosting is unavailable; try again later")]
    HostingUnavailable,
    /// The grant was made but the entry was not added.
    #[error("shared but not added: {share}")]
    SharedButNotAdded { share: ShareId },
    /// A request named a value that is not valid or unsupported by this build.
    #[error("invalid drawer request")]
    InvalidRequest,
    /// The service could not complete the operation.
    #[error("the drawer operation failed")]
    Failed,
}

/// Mint a handle narrowed to `scope`, as the old service's mint does: from the handle `capability`
/// names (it must carry `Rights::NARROW` and cover `scope`), or, with `None`, from the request's
/// credential, which is how the operator mints any scope.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MintHostCapability {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub scope: HostScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

/// Found a drawer that is not the realm's default.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDrawer {
    /// Retry the same allocation on this node, across lost replies and restarts.
    pub command: crate::doc::CommandId,
    /// A handle of this service, or `None` for the request's own credential (the operator's).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    /// The kinds of doc it takes; `None` takes every kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepts: Option<Vec<DocKind>>,
}

/// The realm's default drawer, created on first use.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefaultDrawer {
    /// As for [`CreateDrawer`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
}

/// What [`CreateDrawer`] and [`DefaultDrawer`] answer: the drawer, as every other request of this
/// service names it.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerHandle {
    pub drawer: DrawerId,
}

/// The drawers the acting individual stands in (or lost standing in, until dismissed).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListDrawers {
    /// As for [`CreateDrawer`]: with the operator's credential it lists every drawer the acting
    /// individual stands in; a scoped handle sees only its scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerViews {
    pub drawers: Vec<DrawerView>,
}

/// Read the drawer's member roster: recorded `drawer.member` entries joined with live
/// Keyline standing and resolved profile/identity details when those documents are readable.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListMembers {
    /// As for [`CreateDrawer`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
}

/// The roles a member manager moves people between.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContentRole {
    /// Reads the drawer's documents.
    MemberRead,
    /// Also edits the documents that exist.
    MemberEdit,
    /// Also creates documents the drawer owns, and decides what it lists.
    Curator,
}

/// Live Keyline standing held by a realm proxy in this drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemberStanding {
    Owner,
    MemberManager,
    Curator,
    MemberEdit,
    MemberRead,
    Relay,
    None,
}

/// One recorded entry from the drawer's `member_list`, joined with live Keyline standing
/// and resolved profile/identity datums when held locally.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberEntry {
    /// The member's realm proxy key in this drawer.
    pub proxy: PrincipalKey,
    /// The recorded `drawer.member` role (historical once removed or superseded).
    pub role: crate::anchoring::MemberRole,
    /// Current effective standing derived from the Keyline graph.
    pub standing: MemberStanding,
    /// Timestamp recorded when a manager removed this member, if retained as removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_at: Option<jiff::Timestamp>,
    /// The profile document this drawer keeps for the member. It is one of the drawer's documents
    /// and shows up among them; this says whose it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_ref: Option<String>,
    /// The name of the profile bound to this membership. Absent if there is none or it is
    /// `invalid`. It can be absent while the profile is `unavailable`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// How far `display_name` is proven to be the member's, or `notPresented` if the member chose
    /// no profile. Only managers can check a profile, so to anybody else a name is `claimed`.
    pub verification: VerificationStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_ref: Option<String>,
    /// The DID the member presented. To a manager it is the one that `verification` judged, and
    /// absent if that is `invalid`. To anybody else it is what the member's own document says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_did: Option<String>,
}

/// What [`ListMembers`] returns for a drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerMembers {
    pub drawer: DrawerId,
    /// This node's own `proxy` in the drawer. A list that has not caught up yet can lack its row.
    pub you: PrincipalKey,
    pub members: Vec<MemberEntry>,
}

/// Read a drawer's metadata.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribeDrawer {
    /// As for [`CreateDrawer`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
}

/// The drawer's settings and named blob inventories.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerMetadata {
    pub drawer: DrawerId,
    /// As for [`DrawerView::title`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// What the drawer is for, in its owners' words. `None` as for the title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub accepts: Vec<DocKind>,
    pub realm_default: bool,
    /// As for [`DrawerView::system`].
    pub system: bool,
    /// Whether the drawer supports links that its managers can cut.
    pub managed_links: bool,
    pub inventories: Vec<InventoryMetadata>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryMetadata {
    pub name: String,
    pub doc: DocId,
}

/// Prepare this node to be admitted to `drawer`: it mints its realm proxy there (ADR 073 section
/// 7) and answers the realm's group, the principal the inviter admits. The drawer is followed once
/// the admission arrives.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareAdmission {
    /// As for [`CreateDrawer`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    /// With its descriptor: this node has never seen the drawer, and follows the descriptor to
    /// learn when the admission arrives.
    pub drawer: DrawerRef,
}

/// The realm group a node prepared for an admission.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedAdmission {
    pub group: GroupKey,
    /// Contact card for the realm's device, in lowercase base32. It identifies only this realm.
    pub card: String,
    /// Opaque signed proof of the group, in lowercase base32, for the inviter to verify.
    pub proof: Vec<String>,
}

/// Stop showing a drawer the acting individual lost standing in.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DismissDrawer {
    pub capability: CapId,
    pub drawer: DrawerId,
}

/// Add an existing document, including one previously delisted. A concurrent delisting
/// not yet seen by this node still applies.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutDoc {
    pub capability: CapId,
    #[serde(flatten)]
    pub request: AddDoc,
}

/// A change of membership, subject to the caller's current rights in the drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "change",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MemberChange {
    /// Admit a member at the requested level. Requires a member manager or owner.
    AddMember {
        who: PrincipalKey,
        level: MemberLevel,
    },
    /// A plain member invites at or below their own level, riding their own standing. Provisional:
    /// it dies with the inviter.
    InviteProvisionally {
        who: PrincipalKey,
        level: MemberLevel,
    },
    RemoveMember {
        who: PrincipalKey,
    },
    /// Move someone who is already in the drawer to another of these roles, in one step: nobody
    /// ever sees them with both roles or with neither. Requires a member manager or owner.
    ///
    /// A curator who becomes a member keeps nothing listed by their word alone: documents the
    /// drawer owns stay listed, and those they shared from elsewhere lapse from the listing.
    SetRole {
        who: PrincipalKey,
        role: ContentRole,
    },
    AddCurator {
        who: PrincipalKey,
    },
    RemoveCurator {
        who: PrincipalKey,
    },
    AddMemberManager {
        who: PrincipalKey,
    },
    /// Remove a member manager. Requires an owner.
    RemoveMemberManager {
        who: PrincipalKey,
    },
    /// Allow a relay to serve the drawer without reading its content. Requires an owner.
    AddRelay {
        who: PrincipalKey,
    },
    RemoveRelay {
        who: PrincipalKey,
    },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeMembers {
    pub capability: CapId,
    pub drawer: DrawerId,
    #[serde(flatten)]
    pub change: MemberChange,
}

/// Who can cut a link between drawers.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LinkMode {
    /// The person who made the link.
    Personal,
    /// The drawer's managers can also cut the link.
    Managed,
}

/// A change of how drawers include each other (ADR 073 section 6).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "change",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum LinkChange {
    /// Allow links that the drawer's managers can cut.
    EnableManagedLinks,
    /// Include `parent` in this drawer at `level`, using the caller's access here.
    Include {
        parent: DrawerId,
        level: MemberLevel,
        mode: LinkMode,
    },
    Cut {
        parent: DrawerId,
        mode: LinkMode,
    },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeLinks {
    pub capability: CapId,
    pub drawer: DrawerId,
    #[serde(flatten)]
    pub change: LinkChange,
}

/// A curator's act on the listing.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "change",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ListingChange {
    /// Hide a doc from the listing. Members still reach it.
    Delist { doc: DocId },
    /// Stop showing a lapsed entry the user has seen.
    DismissLapsed { doc: DocId },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeListing {
    pub capability: CapId,
    pub drawer: DrawerId,
    #[serde(flatten)]
    pub change: ListingChange,
}

/// Change what a drawer is called and how it is described. Requires an owner.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeText {
    pub capability: CapId,
    pub drawer: DrawerId,
    /// The new title. An absent field leaves the title as it is, an empty string removes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// The new description, absent or empty as for the title. The media type the description was
    /// written in is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Put the texts on the member-only root instead of the descriptor: members and curators read
    /// them, relays and anchors never do. A drawer founded before that root existed refuses this.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sensitive: bool,
}

/// Add a named blob inventory to a drawer. Requires an owner.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddInventory {
    pub capability: CapId,
    pub drawer: DrawerId,
    pub name: String,
}

/// What [`AddInventory`] founded: the new inventory doc.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddedInventory {
    pub doc: DocId,
}

method_core::methods! {
    error = DrawersError, nsid_prefix = "org.example.daybook.drawers.";
    MintHostCapability => Capability, procedure, "mintHostCapability";
    CreateDrawer => DrawerHandle, procedure, "createDrawer";
    DefaultDrawer => DrawerHandle, procedure, "defaultDrawer";
    ListDrawers => DrawerViews, query, "listDrawers";
    DescribeDrawer => DrawerMetadata, query, "describeDrawer";
    ListMembers => DrawerMembers, query, "listMembers";
    ListEntries => EntryPage, query, "listEntries";
    AddEntry => Added, procedure, "addEntry";
    RemoveEntry => Removed, procedure, "removeEntry";
    CreateDoc => Created, procedure, "createDoc";
    PrepareAdmission => PreparedAdmission, procedure, "prepareAdmission";
    DismissDrawer => (), procedure, "dismissDrawer";
    PutDoc => AddedDoc, procedure, "putDoc";
    ChangeMembers => (), procedure, "changeMembers";
    ChangeLinks => (), procedure, "changeLinks";
    ChangeListing => (), procedure, "changeListing";
    ChangeText => (), procedure, "changeText";
    AddInventory => AddedInventory, procedure, "addInventory";
}

declare_service_protocol! {
    pub enum DrawersProtocol => DrawersMessage {
        unary {
            MintHostCapability(MintHostCapability),
            CreateDrawer(CreateDrawer),
            DefaultDrawer(DefaultDrawer),
            ListDrawers(ListDrawers),
            DescribeDrawer(DescribeDrawer),
            ListMembers(ListMembers),
            ListEntries(ListEntries),
            AddEntry(AddEntry),
            RemoveEntry(RemoveEntry),
            CreateDoc(CreateDoc),
            PrepareAdmission(PrepareAdmission),
            DismissDrawer(DismissDrawer),
            PutDoc(PutDoc),
            ChangeMembers(ChangeMembers),
            ChangeLinks(ChangeLinks),
            ChangeListing(ChangeListing),
            ChangeText(ChangeText),
            AddInventory(AddInventory),
            IssueInvite(IssueInvite),
            ListInvites(ListInvites),
            ManageInvite(ManageInvite),
            OpenInvite(OpenInvite),
            SubmitInviteBid(SubmitInviteBid),
            ListSubmittedBids(ListSubmittedBids),
            DescribeProfile(DescribeProfile),
            ChangeProfile(ChangeProfile),
            FetchProfile(FetchProfile),
            PresentProfile(PresentProfile)
        }
        stream {}
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::drawer::views::ListedDoc;

    fn drawer() -> DrawerId {
        DrawerId::new(GroupKey([1; 32]))
    }

    #[test]
    fn a_change_of_text_tells_leaving_a_field_from_removing_it() {
        for text in [
            json!({}),
            json!({"title": "Oak"}),
            json!({"description": ""}),
        ] {
            let mut wire = json!({
                "capability": CapId::from_bytes([3; 16]),
                "drawer": drawer(),
            });
            wire.as_object_mut()
                .unwrap()
                .extend(text.as_object().unwrap().clone());
            let change: ChangeText = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(change).unwrap(), wire);
        }
    }

    #[test]
    fn describe_drawer_returns_product_metadata_without_role_keys() {
        let wire = json!({
            "drawer": drawer(),
            "title": "Kitchen remodel",
            "description": "Quotes and plans",
            "accepts": ["owned", "shared"],
            "realmDefault": true,
            "system": false,
            "managedLinks": false,
            "inventories": [{ "name": "main", "doc": DocId::new([5; 32]) }],
        });
        let output: <DescribeDrawer as method_core::Method>::Output =
            serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(output).unwrap(), wire);
    }

    #[test]
    fn drawer_errors_do_not_require_or_accept_role_names() {
        for wire in [json!("Denied"), json!("OperationUnavailable")] {
            let error: DrawersError = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(error).unwrap(), wire);
        }
        for old in [
            json!({"NoRole": "links"}),
            json!({"NeedsStanding": {"needs": "curators"}}),
        ] {
            assert!(serde_json::from_value::<DrawersError>(old).is_err());
        }
    }

    #[test]
    fn link_changes_distinguish_personal_and_managed_links() {
        let parent = DrawerId::new(GroupKey([5; 32]));
        let enable = json!({"change": "enableManagedLinks"});
        let change: LinkChange = serde_json::from_value(enable.clone()).unwrap();
        assert_eq!(serde_json::to_value(change).unwrap(), enable);
        for mode in ["personal", "managed"] {
            for wire in [
                json!({"change": "include", "parent": parent, "level": "read", "mode": mode}),
                json!({"change": "cut", "parent": parent, "mode": mode}),
            ] {
                let change: LinkChange = serde_json::from_value(wire.clone()).unwrap();
                assert_eq!(serde_json::to_value(change).unwrap(), wire);
            }
        }
        for old in [
            json!({"change": "addLinksRole"}),
            json!({"change": "cut", "parent": parent, "throughLinks": true}),
        ] {
            assert!(serde_json::from_value::<LinkChange>(old).is_err());
        }
    }

    #[test]
    fn put_doc_adds_without_a_separate_listing_verb() {
        let mut wire = json!({
            "capability": CapId::from_bytes([3; 16]),
            "drawer": drawer(),
            "doc": DocId::new([4; 32]),
        });
        let put: PutDoc = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(put).unwrap(), wire);
        for change in ["delist", "dismissLapsed"] {
            wire["change"] = json!(change);
            let request: ChangeListing = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(request).unwrap(), wire);
        }
        for change in ["attest", "add", "relist", "reverse"] {
            wire["change"] = json!(change);
            assert!(
                serde_json::from_value::<ChangeListing>(wire.clone()).is_err(),
                "{wire}"
            );
        }
    }

    #[test]
    fn lapsed_drawer_round_trips_without_a_position() {
        let wire = json!({
            "drawer": drawer(), "standing": "lapsed", "realmDefault": false, "system": false,
            "permitted": { "edit": false, "publish": false, "grant": [], "remove": [] },
            "docs": []
        });
        let view: DrawerView = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(view).unwrap(), wire);
    }

    #[test]
    fn lapsed_doc_round_trips_without_a_position() {
        let wire = json!({
            "doc": DocId::new([4; 32]), "kind": "shared", "state": { "state": "lapsed" }
        });
        let entry: ListedDoc = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(entry).unwrap(), wire);
    }
}
