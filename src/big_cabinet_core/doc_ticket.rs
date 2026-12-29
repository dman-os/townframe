//! A ticket for reading one document that lives in somebody else's read-only drawer.
//!
//! A [`DatumReference`] only names a datum. A node with no standing in the drawer that holds it also
//! needs a key that may read it and somewhere to fetch it from, and a [`DocTicket`] carries the
//! three together.

use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::DatumReference;
use crate::DocId;
use crate::datum::Extra;
use crate::drawer::node::DrawerId;

/// `org.example.daybook.docTicket`: which document, the key to read it with, and where to dial.
///
/// Whoever reads a ticket can read the document, and with [`PrekeyBundleAccess`] also holds the
/// reader's signing key. So a drawer keeps its members' tickets in its `ManagerMeta` document, where
/// owners and member managers alone read them, and never in the member list, which relays read too.
#[macros::datum(authority = "org.example.daybook")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocTicket {
    /// The drawer the document is rooted in.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub drawer: DrawerId,
    /// The drawer's descriptor document, for a node that has never seen the drawer. It is a hint: a
    /// reader checks that the descriptor names `drawer`, and finds it from the drawer when it is
    /// left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    pub descriptor: Option<DocId>,
    pub doc: DocId,
    pub access: DocAccess,
    /// The `nodeTicket` datums of the nodes that serve the drawer, in preference order. They are in
    /// the document that holds the ticket, copied there when it is written: a bootstrap snapshot.
    /// The serving node refreshes its own announcement in the target drawer's identity document, not
    /// this copy (it holds no Edit on the referencing drawer), so a changed endpoint strands the
    /// ticket until it is rewritten. A ticket with none only reads what is already held.
    pub via: Vec<DatumReference>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The key a ticket is read with. Open: a ticket whose access this build does not know is carried,
/// and what it points at is unavailable here.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum DocAccess {
    PrekeyBundle(PrekeyBundleAccess),
    #[datum(other)]
    Unknown(crate::datum::UnknownMember),
}

/// The whole of a reader individual that may read the drawer, as an invite link carries one.
///
/// `bundle` is a secret. It holds the reader's signing key, not only its decryption key, so a holder
/// can also sign as the reader and lock the other holders out.
#[macros::datum(authority = DocTicket::ID, name = "prekeyBundle")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrekeyBundleAccess {
    /// The bytes of a `PrekeyBundle`, as unpadded base64url.
    pub bundle: String,
    #[serde(flatten)]
    pub extra: Extra,
}

impl fmt::Debug for PrekeyBundleAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrekeyBundleAccess")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::anchoring::tests::carry;
    use crate::datum::DatumMember;
    use crate::drawer::GroupKey;

    const NODE: &str = "dtxt:datum:self/org.example.daybook.nodeTicket/profile-0";

    #[test]
    fn a_ticket_carries_access_it_does_not_know_and_indexes_only_its_routes() {
        assert_eq!(DocTicket::ID, "org.example.daybook.docTicket");
        assert_eq!(
            PrekeyBundleAccess::ID,
            "org.example.daybook.docTicket.prekeyBundle"
        );
        carry::<PrekeyBundleAccess>(json!({"bundle": "AQ"}), &[]);

        let mut wire = json!({
            "drawer": GroupKey([1; 32]), "descriptor": DocId::new([2; 32]),
            "doc": DocId::new([3; 32]),
            "access": {"$type": PrekeyBundleAccess::ID, "bundle": "AQ", "future": 1},
            "via": [NODE]
        });
        let known = carry::<DocTicket>(wire.clone(), &["/via/0"]);
        assert_eq!(known.drawer, DrawerId::new(GroupKey([1; 32])));
        assert_eq!(known.descriptor, Some(DocId::new([2; 32])));
        let DocAccess::PrekeyBundle(access) = known.access else {
            panic!("the bundle is the access this build knows");
        };
        assert_eq!(access.bundle, "AQ");

        wire.as_object_mut().unwrap().remove("descriptor");
        wire["access"] = json!({"$type": "org.example.daybook.docTicket.publishedKey", "key": [1]});
        wire["via"] = json!([]);
        let foreign = carry::<DocTicket>(wire, &[]);
        assert_eq!(foreign.descriptor, None);
        assert!(matches!(foreign.access, DocAccess::Unknown(_)));
    }

    #[test]
    fn printing_a_ticket_does_not_print_its_key() {
        let access = PrekeyBundleAccess {
            bundle: "secretsecret".into(),
            extra: Default::default(),
        };
        assert!(!format!("{:?}", DocAccess::PrekeyBundle(access)).contains("secret"));
    }
}
