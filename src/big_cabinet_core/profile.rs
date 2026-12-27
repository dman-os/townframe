//! Display details only (ADR 086 §4). A claimed identity is a separate datum.
//! Carry extensions, including legacy fields, without interpreting them.

use serde::Deserialize;
use serde::Serialize;

/// `org.example.daybook.profile`: display details of one participant within one drawer.
#[macros::datum(authority = "org.example.daybook", name = "profile")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Profile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::datum::DatumMember;

    #[test]
    fn profile_is_open_and_round_trips_unknown_members() {
        assert_eq!(Profile::ID, "org.example.daybook.profile");
        let wire = json!({
            "displayName": "Alice",
            "didClaim": "did:plc:alice",
            "futureField": {"pronouns": "she/her"}
        });
        let profile: Profile = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(profile.display_name.as_deref(), Some("Alice"));
        assert_eq!(profile.extra["didClaim"], "did:plc:alice");
        assert_eq!(serde_json::to_value(&profile).unwrap(), wire);

        let empty = Profile {
            display_name: None,
            extra: Default::default(),
        };
        assert_eq!(serde_json::to_value(&empty).unwrap(), json!({}));
    }
}
