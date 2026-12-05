//! Request and view types for keyhive-native drawer invites on [`super::DrawersProtocol`] (ADR 077).

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use crate::authority::CapId;
use crate::dmeta::DocId;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::drawer::node::DrawerRef;
use crate::invite::Invite;
use crate::invite::InviteAdmissionStatus;
use crate::invite::InviteGrantRole;
use crate::invite::InviteKind;
use crate::invite::InviteNotice;
use crate::invite::InviteRecordStatus;
use crate::invite::KnownInviteGrantRole;

/// Issue a shareable invite link for `drawer`, recording manager custody in `ManagerMeta`.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueInvite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerRef,
    pub grant_role: KnownInviteGrantRole,
    pub notice: InviteNotice,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_admissions: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
}

/// What [`IssueInvite`] minted: the read-only invite drawer and shareable invite link.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedInvite {
    pub invite_drawer: DrawerRef,
    pub invite_doc: DocId,
    pub invite_link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invite_url: Option<String>,
}

/// Summary of an undecided incoming bid read through an invite's usher (`U_ind`).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteBidView {
    pub invite_realm: DrawerRef,
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub did_claim: Option<String>,
}

/// Summary of an admission decision stored in `ManagerMeta` (custody keys omitted).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteAdmissionView {
    pub invite_realm: DrawerRef,
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub did_claim: Option<String>,
    pub status: InviteAdmissionStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<GroupKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<Timestamp>,
}

/// Manager view of one active or retired invite on a drawer, without raw custody key bundles.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteView {
    pub invite_drawer: DrawerRef,
    pub invite_doc: DocId,
    pub kind: InviteKind,
    pub grant_role: InviteGrantRole,
    pub status: InviteRecordStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub created_by: GroupKey,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_admissions: Option<u64>,
    pub admitted_count: u64,
    pub pending_bids: Vec<InviteBidView>,
    pub admissions: Vec<InviteAdmissionView>,
}

/// List manager-visible invites, incoming bids, and admission records for `drawer`.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListInvites {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    #[serde(flatten)]
    pub drawer: DrawerRef,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerInvites {
    pub invites: Vec<InviteView>,
}

/// A manager's action on an invite of `drawer` (admit a bid, reject a bid, or close the invite).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "action",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum InviteAction {
    /// Admit the bid in `invite_realm` directly into `drawer`, enforcing status, expiry,
    /// `max_admissions`, and duplicate checks against `ManagerMeta`.
    AdmitBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant_role: Option<KnownInviteGrantRole>,
    },
    /// Record the bid in `invite_realm` as rejected in `ManagerMeta` without granting standing.
    RejectBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    /// Close `invite_drawer` (marking its invite document closed, revoking its invite reader, and
    /// marking its `ManagerMeta` record closed).
    Close { invite_drawer: DrawerId },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManageInvite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerRef,
    #[serde(flatten)]
    pub action: InviteAction,
}

/// Open an invite link as the invite reader, sync its read-only invite document, and return its
/// preview notice and metadata before submitting a bid.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenInvite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub invite_link: String,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenedInvite {
    pub invite_drawer: DrawerRef,
    pub invite_doc: DocId,
    pub invite: Invite,
}

/// Mint a per-invitee bid drawer and fresh unbound target proxy `G''`, publish an `InviteBid` to
/// the invite's usher, and watch for commitment-verified admission.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitInviteBid {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub invite_link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub did_claim: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub did_proof: Option<String>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedInviteBid {
    pub invite_drawer: DrawerRef,
    pub invite_realm: DrawerRef,
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
}
