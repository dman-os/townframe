//! Requests for the profile of this node's own person (the singleton, kept until the interpretation
//! layer moves to intxt). Per-drawer presentation and manager profile fetching are gone: a member
//! publishes to its participant-controlled member document, and `listMembers` returns the binding
//! opaquely.

use serde::Deserialize;
use serde::Serialize;

use crate::authority::CapId;
use crate::dmeta::DocId;
use crate::drawer::service::DrawersError;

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

method_core::methods! {
    error = DrawersError, nsid_prefix = "org.example.daybook.drawers.profiles.";
    DescribeProfile => DescribedProfile, query, "describeProfile";
    ChangeProfile => OwnProfile, procedure, "changeProfile";
}
