//! The drawer service on Keyline (ADR 073) as a protocol: creating drawers, the realm's default
//! drawer, the drawers an individual stands in, putting docs in, and changing who is in a drawer.
//!
//! It is declared beside the old drawer protocol (`super::protocol`), which the last layer deletes,
//! and none of its methods names an acting individual: the service resolves it from the call's
//! capability and origin. What a capability may touch is a [`HostScope`], a narrowing only: who may
//! do what inside a drawer is the authority graph's to decide, and the service asks Keyline.

pub mod invites;

use std::collections::BTreeMap;

use method_core::ContextError;
use serde::Deserialize;
use serde::Serialize;
use service_core_rs::declare_service_protocol;

pub use invites::DrawerInvites;
pub use invites::InviteAction;
pub use invites::InviteAdmissionView;
pub use invites::InviteBidView;
pub use invites::InviteView;
pub use invites::IssueInvite;
pub use invites::IssuedInvite;
pub use invites::ListInvites;
pub use invites::ManageInvite;
pub use invites::OpenInvite;
pub use invites::OpenedInvite;
pub use invites::SubmitInviteBid;
pub use invites::SubmittedInviteBid;

use super::DrawerAccess;
use super::GroupKey;
use super::node::DocKind;
use super::node::DrawerDescriptor;
use super::node::DrawerId;
use super::node::DrawerRef;
use super::node::RoleKind;
use super::views::AddDoc;
use super::views::AddedDoc;
use super::views::DrawerView;
use super::views::MemberLevel;
use crate::authority::AuthorityServiceError;
use crate::authority::CapId;
use crate::authority::Capability;
use crate::authority::Rights;
use crate::dmeta::DocId;
use crate::dmeta::Uuid7;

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
    /// members, links and listing. The level only narrows; Keyline still decides what the acting
    /// individual may do in the drawer.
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
    /// The capability does not reach what the request names.
    #[error("the presented capability does not permit this operation")]
    Denied,
    #[error("authority failed: {0}")]
    Authority(AuthorityServiceError),
    #[error("authority transport failed: {0}")]
    AuthorityUnavailable(String),
    /// The acting individual does not stand where the operation needs: an Admin of this role.
    #[error("the acting individual does not administer the {needs:?} role")]
    NeedsStanding { needs: RoleKind },
    /// The drawer has no such role.
    #[error("the drawer has no {0:?} role")]
    NoRole(RoleKind),
    /// This node holds no readable descriptor for the drawer, or the one it holds names another.
    #[error("{0:?} is not a drawer this node can read")]
    UnknownDrawer(DrawerRef),
    /// A request named a key that is not a valid public key.
    #[error("{0} is not a valid key")]
    InvalidKey(PrincipalKey),
    /// A request named a value that is not a doc id.
    #[error("{0} is not a doc id")]
    InvalidDoc(DocId),
    /// An invite link token or URL could not be parsed or names an unsupported envelope/transport.
    #[error("invalid invite link: {0}")]
    InvalidInviteLink(String),
    /// No matching invite record or bid exists for the named drawer.
    #[error("invite {0:?} was not found")]
    InviteNotFound(DrawerId),
    /// The invite was closed and no longer accepts bids or admissions.
    #[error("the invite is closed")]
    InviteClosed,
    /// The invite's expiry timestamp has passed.
    #[error("the invite has expired")]
    InviteExpired,
    /// The bid or offered realm proxy was already decided or admitted.
    #[error("the invite bid has already been decided")]
    DuplicateInviteBid,
    /// The named bid realm roots more than one document, so which one is the bid is ambiguous.
    #[error("the invite bid realm {0:?} roots more than one document")]
    AmbiguousInviteBid(DrawerId),
    /// The hive did not commit the change, or the service's storage failed; nothing the caller
    /// named is at fault.
    #[error("the change did not commit: {0}")]
    Failed(String),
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

/// Read a drawer's descriptor: the roles that play it, the kinds of doc it accepts, its
/// manager-only metadata doc and its inventories.
///
/// This is the descriptor as the node holds it, not a signed datum: the descriptor is
/// authority-adjacent metadata whose truth is checked against the graph at founding and on every
/// rewrite, so the drawer host is asked to open the drawer and answer what it read.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribeDrawer {
    /// As for [`CreateDrawer`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerRef,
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
    pub drawer: DrawerRef,
}

/// The realm group a node prepared for an admission.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedAdmission {
    pub group: GroupKey,
    /// The keyhive contact card of the realm's device, in lowercase base32: what the inviter takes to
    /// run keyhive rounds with the realm and to dial it. A realm card names no identity of the node.
    pub card: String,
    /// The signed keyhive events that establish the group, each in lowercase base32: a proof the
    /// inviter takes in before it admits the group (the group is a stranger to its keyhive until then).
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

/// Put a doc into a drawer ([`AddDoc`]).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutDoc {
    pub capability: CapId,
    #[serde(flatten)]
    pub request: AddDoc,
}

/// A change of who is in a drawer, signed by the acting individual: each needs the standing the
/// ADR gives it, which the service reads from Keyline.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "change",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MemberChange {
    /// Admit to Members at a level. Needs Admin over Members.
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
    SetLevel {
        who: PrincipalKey,
        level: MemberLevel,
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
    /// Remove a member manager and rotate the classes below it, as one plan. Needs an owner.
    RemoveMemberManager {
        who: PrincipalKey,
    },
    /// Admit to Relays: served the drawer, unable to read its content. Needs Admin over Relays.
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
    pub drawer: DrawerRef,
    #[serde(flatten)]
    pub change: MemberChange,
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
    /// Mint the optional Links role, so the drawer's managers can cut inclusions.
    AddLinksRole,
    /// Include `parent` in this drawer at `level`, riding the acting individual's standing here.
    Include {
        parent: DrawerId,
        level: MemberLevel,
        through_links: bool,
    },
    Cut {
        parent: DrawerId,
        through_links: bool,
    },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeLinks {
    pub capability: CapId,
    pub drawer: DrawerRef,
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
    /// Attest a doc the drawer reaches, so it is listed while the signer stands in Curators.
    Attest { doc: DocId },
    /// Hide a doc from the listing. Members still reach it.
    Delist { doc: DocId },
    /// Stop showing a lapsed entry (its signer stopped standing in Curators) the user has seen.
    DismissLapsed { doc: DocId },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeListing {
    pub capability: CapId,
    pub drawer: DrawerRef,
    #[serde(flatten)]
    pub change: ListingChange,
}

/// Add a named blob inventory to a drawer: a doc rooted in its Meta node, named in the descriptor.
/// Needs Admin over the drawer (an owner).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddInventory {
    pub capability: CapId,
    pub drawer: DrawerRef,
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
    CreateDrawer => DrawerRef, procedure, "createDrawer";
    DefaultDrawer => DrawerRef, procedure, "defaultDrawer";
    ListDrawers => DrawerViews, query, "listDrawers";
    DescribeDrawer => DrawerDescriptor, procedure, "describeDrawer";
    PrepareAdmission => PreparedAdmission, procedure, "prepareAdmission";
    DismissDrawer => (), procedure, "dismissDrawer";
    PutDoc => AddedDoc, procedure, "putDoc";
    ChangeMembers => (), procedure, "changeMembers";
    ChangeLinks => (), procedure, "changeLinks";
    ChangeListing => (), procedure, "changeListing";
    AddInventory => AddedInventory, procedure, "addInventory";
    IssueInvite => IssuedInvite, procedure, "issueInvite";
    ListInvites => DrawerInvites, query, "listInvites";
    ManageInvite => (), procedure, "manageInvite";
    OpenInvite => OpenedInvite, procedure, "openInvite";
    SubmitInviteBid => SubmittedInviteBid, procedure, "submitInviteBid";
}

declare_service_protocol! {
    pub enum DrawersProtocol => DrawersMessage {
        unary {
            MintHostCapability(MintHostCapability),
            CreateDrawer(CreateDrawer),
            DefaultDrawer(DefaultDrawer),
            ListDrawers(ListDrawers),
            DescribeDrawer(DescribeDrawer),
            PrepareAdmission(PrepareAdmission),
            DismissDrawer(DismissDrawer),
            PutDoc(PutDoc),
            ChangeMembers(ChangeMembers),
            ChangeLinks(ChangeLinks),
            ChangeListing(ChangeListing),
            AddInventory(AddInventory),
            IssueInvite(IssueInvite),
            ListInvites(ListInvites),
            ManageInvite(ManageInvite),
            OpenInvite(OpenInvite),
            SubmitInviteBid(SubmitInviteBid)
        }
        stream {}
    }
}
