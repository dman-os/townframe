//! Requests and views for drawer invites (ADR 077). The methods have a namespace of their own and
//! are served by [`super::DrawersProtocol`] with the rest of the drawer service.

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use super::DrawersError;
use crate::anchoring::Identity;
use crate::anchoring::NodeTicket;
use crate::authority::CapId;
use crate::dmeta::DocId;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::invite::InviteAdmissionStatus;
use crate::invite::InviteDocStatus;
use crate::invite::InviteGrantRole;
use crate::invite::InviteKind;
use crate::invite::InviteNotice as StoredNotice;
use crate::invite::InviteNoticeTier;
use crate::invite::InviteRecordStatus;
use crate::invite::KnownInviteGrantRole;
use crate::profile::VerificationStatus;

/// Only what the issuer explicitly shares with anyone holding the link. An empty notice
/// discloses nothing; neither field is inferred from the drawer or from the other field.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteNotice {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl From<InviteNotice> for StoredNotice {
    fn from(mut notice: InviteNotice) -> Self {
        // Existing invite documents require a tier. An extension must not override it.
        notice.extra.shift_remove("tier");
        Self {
            tier: match (&notice.title, &notice.summary) {
                (_, Some(_)) => InviteNoticeTier::Detailed,
                (Some(_), None) => InviteNoticeTier::Titled,
                (None, None) => InviteNoticeTier::Minimal,
            },
            title: notice.title,
            summary: notice.summary,
            extra: notice.extra,
        }
    }
}

impl From<StoredNotice> for InviteNotice {
    fn from(notice: StoredNotice) -> Self {
        Self {
            title: notice.title,
            summary: notice.summary,
            extra: notice.extra,
        }
    }
}

/// Issue a shareable invite link for `drawer` that its managers can review and close.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueInvite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub grant_role: KnownInviteGrantRole,
    /// What an invitee sees before joining. Use `{}` to share no notice text.
    pub notice: InviteNotice,
    /// If absent, a hosted invite is open for 30 days, and any other one until it is closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// The node that keeps the invite, so that it works while this one is offline. If absent, this
    /// node's default mother, and without one this node alone serves the invite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<NodeTicket>,
}

/// What [`IssueInvite`] minted: the read-only invite drawer and shareable invite link.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedInvite {
    pub invite_drawer: DrawerId,
    pub invite_doc: DocId,
    pub invite_link: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invite_url: Option<String>,
}

/// Summary of an undecided incoming bid read through an invite's usher (`U_ind`).
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteBidView {
    pub invite_realm: DrawerId,
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// How far `display_name` is proven to be the bidder's, or `unavailable` if the profile it
    /// presents is not held here: `fetchProfile` brings it. `notPresented` if the bid gives neither
    /// a profile nor a name, and `invalid` comes with no name.
    pub verification: VerificationStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<Identity>,
}

/// Summary of an admission decision, omitting custody keys.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteAdmissionView {
    pub invite_realm: DrawerId,
    pub bid_doc: DocId,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_doc: Option<DocId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub status: InviteAdmissionStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<GroupKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at: Option<Timestamp>,
}

/// Manager view of one active or retired invite on a drawer, without raw custody key bundles.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteView {
    pub invite_drawer: DrawerId,
    pub invite_doc: DocId,
    pub kind: InviteKind,
    pub grant_role: InviteGrantRole,
    pub status: InviteRecordStatus,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub created_by: GroupKey,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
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
    pub drawer: DrawerId,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
    /// Admit the bid in `invite_realm` into `drawer` after checking status, expiry and duplicates.
    AdmitBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant_role: Option<KnownInviteGrantRole>,
    },
    /// Reject the bid in `invite_realm` without granting standing.
    RejectBid {
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
    },
    /// Close `invite_drawer` and revoke its invite reader.
    Close { invite_drawer: DrawerId },
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManageInvite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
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
    pub invite_drawer: DrawerId,
    pub invite_doc: DocId,
    pub invite: InvitePreview,
}

/// The recipient's preview, not the stored document used to route and verify a bid.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InvitePreview {
    pub kind: InviteKind,
    pub status: InviteDocStatus,
    pub notice: InviteNotice,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
}

/// Mint a per-invitee bid drawer and fresh unbound target proxy `G''`, publish an `InviteBid` to
/// the invite's usher, and watch for commitment-verified admission.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitInviteBid {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub invite_link: String,
    /// Present this node's own profile, which must exist, and sign that the bid's proxy is its
    /// person's. The managers can then prove the name. `displayName` and `identity` are for a bid
    /// without it, and are refused beside it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub present_profile: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<Identity>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedInviteBid {
    pub invite_drawer: DrawerId,
    pub invite_realm: DrawerId,
    pub bid_doc: DocId,
    /// The bid's own ID, new for every submission. [`ListSubmittedBids`] lists the bid by it, and
    /// once the bidder has joined it is the bidder's `proxy` in the drawer's member list.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
}

/// List the bids this node has made, newest first, with how far each has come. They are one
/// person's across all drawers, so a handle to some drawers does not cover them.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListSubmittedBids {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedBids {
    pub bids: Vec<SubmittedBidView>,
}

/// A bid this node made. It carries nothing that would open the invite or the drawer.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedBidView {
    /// The bid's ID, as [`SubmittedInviteBid`] gave it.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub offered_group: GroupKey,
    /// The invite it answers, which every bid made from the same link shares.
    pub invite_drawer: DrawerId,
    /// What the invite said of the drawer when the bid was made.
    pub notice: InviteNotice,
    pub submitted_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    #[serde(flatten)]
    pub state: SubmittedBidState,
}

/// What the bidder can know of its bid. Neither a rejection nor the closing of the invite is among
/// it: only the drawer's managers see those, so such a bid stays `waiting` until it expires.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum SubmittedBidState {
    /// No answer has arrived. The managers may not have seen the bid, may have rejected it, or may
    /// have closed the invite.
    Waiting,
    /// The invite ran out by this node's clock with no admission. This node has stopped looking.
    Expired,
    /// This node was admitted, checked that the drawer is the one the invite promised, and joined.
    /// It says nothing about now: `ListDrawers` tells whether the membership still stands.
    Joined { drawer: DrawerId },
    /// This node was admitted to a drawer it already had a membership of, even a lapsed one, and
    /// kept that. To join again after losing access, dismiss the drawer first and make a new bid.
    AlreadyHeld { drawer: DrawerId },
    /// The admission was not to the drawer the invite promised, so this node refused it.
    Invalid,
}

method_core::methods! {
    error = DrawersError, nsid_prefix = "org.example.daybook.drawers.invites.";
    IssueInvite => IssuedInvite, procedure, "issueInvite";
    ListInvites => DrawerInvites, query, "listInvites";
    ManageInvite => (), procedure, "manageInvite";
    OpenInvite => OpenedInvite, procedure, "openInvite";
    SubmitInviteBid => SubmittedInviteBid, procedure, "submitInviteBid";
    ListSubmittedBids => SubmittedBids, query, "listSubmittedBids";
}
