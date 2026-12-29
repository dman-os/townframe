//! Requests for the profile of this node's own person, and for reading other people's (ADR
//! `key-dids-and-a-referenced-profile-document`).

use serde::Deserialize;
use serde::Serialize;

use crate::authority::CapId;
use crate::dmeta::DocId;
use crate::drawer::node::DrawerId;
use crate::drawer::service::DrawersError;
use crate::drawer::service::PrincipalKey;

/// Read the profile this node presents as its own person's.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribeProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DescribedProfile {
    /// Absent until [`ChangeProfile`] makes one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<OwnProfile>,
}

/// The one profile of a node. Every drawer it is presented to reads the same document.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OwnProfile {
    /// The `did:key` that signs for the profile and for each proxy it is presented with.
    pub did: String,
    pub doc: DocId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Change this node's own profile, making it the first time.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangeProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    /// The new name. An absent field leaves it as it is, an empty string removes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The new description, absent or empty as for the name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Bring the profile that `proxy` presented to `drawer` onto this node, so that `listInvites` and
/// `listMembers` can show it and say how far it is proven. They answer only from what is held,
/// because the profile's node may be offline and this can take a minute. Requires a manager.
///
/// A node that is offline is an ordinary answer ([`ProfileFetch`]) and not an error.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    /// A member's proxy, or the `offeredGroup` of a bid.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub proxy: PrincipalKey,
}

/// Choose who this node's person is in `drawer`, where it already is a manager or an owner. Nothing
/// chooses for them: whoever founds a drawer shows it no profile until this is called. Anybody
/// else chooses in the bid they ask to join with.
///
/// The managers of the drawer can check a presented profile, and its other members see the name.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PresentProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability: Option<CapId>,
    pub drawer: DrawerId,
    pub present: PresentedAs,
}

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "as", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum PresentedAs {
    /// This node's own profile, which must exist, signed for this membership.
    OwnProfile,
    /// A name that nothing proves.
    Stated { display_name: String },
    /// Nobody. This takes back what was presented before. Whoever has read it can keep it, and the
    /// drawer's documents keep their history.
    Nobody,
}

/// What [`FetchProfile`] answers.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchedProfile {
    pub outcome: ProfileFetch,
}

/// How a fetch ended, from the most to the least settled. If several bids offer one proxy, the least
/// settled of theirs is answered.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProfileFetch {
    /// The proxy is no member and no open bid of the drawer, or it presented no profile.
    NotPresented,
    /// The profile is held. The lists say how far it is proven.
    Held,
    /// The lists show it as `invalid`. Trying again does not help.
    Invalid,
    /// There is nothing to try: the profile names no node that serves it, or it is pointed at in a
    /// way this build does not know. Trying again does not help.
    NoRoute,
    /// A node that serves the profile answered, and the documents did not arrive in time. Worth
    /// trying again.
    TimedOut,
    /// No node that serves the profile answered. It may be offline, so it is worth trying again later.
    Unreachable,
}

method_core::methods! {
    error = DrawersError, nsid_prefix = "org.example.daybook.drawers.profiles.";
    DescribeProfile => DescribedProfile, query, "describeProfile";
    ChangeProfile => OwnProfile, procedure, "changeProfile";
    FetchProfile => FetchedProfile, procedure, "fetchProfile";
    PresentProfile => (), procedure, "presentProfile";
}
