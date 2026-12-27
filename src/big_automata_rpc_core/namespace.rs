//! The name of a part store namespace.

use datum_core::InvalidNsid;
use datum_core::Nsid;
use serde::Deserialize;
use serde::Serialize;

/// A hard partition of a part store: every part, object, membership, bucket and grant belongs to
/// exactly one, and the same key in two namespaces is two things. Named as a Lexicon is, by an
/// NSID (reverse domain, then one name, `org.townframe.hive.docs`), so two owners cannot
/// collide and a name is a protocol constant both ends know. There is no registry: an owner
/// declares its names as constants.
///
/// A namespace carries no access meaning of its own. Whether it is served to remote peers, and to
/// whom, is the store's decision when it opens it and its policy's after that.
///
/// Validated at construction: a held `Namespace` is well formed, and wire data that is not an NSID
/// fails to deserialize. Cloning shares the text.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Namespace(Nsid);

impl Namespace {
    pub fn parse(text: &str) -> Result<Self, InvalidNsid> {
        Nsid::parse(text).map(Self)
    }

    /// A namespace written as a literal in source. A malformed literal is a programming error.
    pub fn literal(text: &str) -> Self {
        Self(Nsid::literal(text))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl std::fmt::Display for Namespace {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::str::FromStr for Namespace {
    type Err = InvalidNsid;

    fn from_str(text: &str) -> Result<Self, InvalidNsid> {
        Self::parse(text)
    }
}

#[cfg(test)]
mod tests {
    use utils_rs::prelude::serde_json;

    use super::*;

    #[test]
    fn a_namespace_is_an_nsid() {
        let hive = Namespace::parse("org.townframe.hive.docs").unwrap();
        assert_eq!(hive.as_str(), "org.townframe.hive.docs");
        assert_eq!(hive.to_string(), "org.townframe.hive.docs");
        for malformed in [
            "",
            "docs",
            "org.townframe",
            "org..docs",
            "Org.Townframe.1docs",
            "a b.c.d",
        ] {
            assert!(
                Namespace::parse(malformed).is_err(),
                "{malformed:?} is not an NSID"
            );
        }
    }

    #[test]
    fn a_namespace_crosses_the_wire_as_its_name_and_only_valid_ones_come_back() {
        let hive = Namespace::literal("org.townframe.hive.docs");
        let wire = serde_json::to_string(&hive).unwrap();
        assert_eq!(wire, "\"org.townframe.hive.docs\"");
        assert_eq!(serde_json::from_str::<Namespace>(&wire).unwrap(), hive);
        assert!(serde_json::from_str::<Namespace>("\"not a namespace\"").is_err());
    }
}
