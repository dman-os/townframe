//! The drawer on Keyline (ADR 073): the drawer is a node of the authority graph, and its
//! descriptor says which other nodes play which role.
//!
//! These types sit beside the old single-group layout and roster (`super::Drawer`,
//! `super::SingleGroupLayout`), which the later layers delete. Nothing here replaces them yet:
//! `super::DrawerId` is a plain document id there.
//!
//! # What a drawer is
//!
//! The drawer's identity is the id of its **descriptor** ([`DrawerDescriptor`]), a doc rooted in the
//! ClearMeta node, so the roles that read metadata read it, and a relay can read it too. The
//! descriptor names the **Drawer node**, a keyhive group the docs the drawer owns are rooted in, and
//! around it the role nodes (Owners, Members, ...), each a group whose meaning Keyline does not
//! know: roles are not typed in the graph, so the descriptor maps each role to the node that plays
//! it.
//!
//! There are no realm ids: a drawer is the realm. Each realm has a **default drawer**
//! ([`DrawerDescriptor::realm_default`]) that takes loose docs, so "where does this doc live" never
//! has the answer "nowhere".

use std::fmt;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

use super::Drawer;
use super::GroupKey;
use crate::dmeta::DocId;

/// A drawer's identity: the id of its descriptor document, and the only id a drawer has outside of
/// this crate and the service over it.
///
/// Whoever is given one fetches the descriptor by it and learns the rest from there. The Drawer node
/// that grants name is what the descriptor says it is ([`DrawerDescriptor::drawer`]), checked
/// against the certificate in which an owner of that node names this document.
///
/// It has the text form of the document's [`DocId`], and its own type so that a drawer is never
/// passed for one of its documents.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DrawerId([u8; 32]);

impl DrawerId {
    pub const fn new(descriptor: [u8; 32]) -> Self {
        Self(descriptor)
    }

    /// The drawer that `doc` is the descriptor of. `None` if `doc` is no document's id.
    pub fn of(doc: &DocId) -> Option<Self> {
        doc.to_bytes32().ok().map(Self)
    }

    /// The descriptor document.
    pub fn doc(&self) -> DocId {
        DocId::new(self.0)
    }

    pub const fn to_bytes(&self) -> [u8; 32] {
        self.0
    }
}

impl fmt::Display for DrawerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.doc().fmt(formatter)
    }
}

impl fmt::Debug for DrawerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DrawerId({self})")
    }
}

#[derive(Debug, thiserror::Error)]
#[error("`{0}` is not a drawer id")]
pub struct InvalidDrawerId(String);

impl FromStr for DrawerId {
    type Err = InvalidDrawerId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value
            .parse()
            .ok()
            .and_then(|doc| Self::of(&doc))
            .ok_or_else(|| InvalidDrawerId(value.to_owned()))
    }
}

/// The text form `Display` writes, as for [`GroupKey`].
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for DrawerId {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "DrawerId".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::DrawerId").into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "string" })
    }
}

impl Serialize for DrawerId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for DrawerId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = std::borrow::Cow::<str>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// The part a node of the drawer plays. Open: a role a newer build adds is carried, never refused
/// ([`RoleEntry`]).
///
/// The nested admin classes are **Owners ⊇ member managers ⊇ curators ⊇ members** (section 4);
/// a drawer creates only the top class it needs and gets the ones below.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RoleKind {
    /// The root role of the Drawer node. Append-only: it never rotates, so it holds the creator's
    /// realm proxy group as its Admin member.
    #[serde(rename = "owners")]
    Owners,
    /// An Admin member of Members and of Curators: admits and removes people.
    #[serde(rename = "memberManagers")]
    MemberManagers,
    /// The participant role. Each membership carries its own level, Read or Edit.
    #[serde(rename = "members")]
    Members,
    /// Transit members whose signatures the listing trusts (ADR 073 section 3).
    #[serde(rename = "curators")]
    Curators,
    /// Relay over the drawer's content, Read over its metadata.
    #[serde(rename = "relays")]
    Relays,
    /// The node docs the drawer does not own are supplied into. Made when the drawer first accepts
    /// one.
    #[serde(rename = "shared")]
    Shared,
    /// The node relay-readable metadata docs (the descriptor, the rosters and the ciphertext blob
    /// inventory) are rooted in.
    #[serde(rename = "clearMeta")]
    ClearMeta,
    /// Non-rotating manager-only metadata node: rooted in Owners at Edit, with MemberManagers at
    /// Edit (rewired when MemberManagers rotates). Plain Members, Curators and Relays hold no
    /// standing over it (ADR 077 section 3).
    #[serde(rename = "managerMeta")]
    ManagerMeta,
    /// Non-rotating node for metadata docs that members read and relays must not: rooted in Owners
    /// at Edit, with Members and Curators at Read (rewired when they rotate). Relays hold no
    /// standing over it, not even Relay.
    #[serde(rename = "cipherMeta")]
    CipherMeta,
    /// Non-rotating node for the docs that say who is in the drawer: rooted in Owners at Edit, with
    /// Members and Curators at Read (rewired when they rotate). A parent drawer is in none of them,
    /// so it does not see a child's members. Relays read none of it, though they carry its docs.
    #[serde(rename = "memberDocs")]
    MemberDocs,
    /// The role through which other drawers include this one's children (section 6).
    #[serde(rename = "links")]
    Links,
    #[datum(other)]
    Unknown(String),
}

impl RoleKind {
    /// The roles a drawer is created with: the ones every drawer needs to be administered, read,
    /// listed and added to. Links is added when a drawer first uses it (adding a role later is
    /// minting a key and a few grants, and changes nothing existing, but only an owner can write
    /// the descriptor that names it).
    pub const FOUNDING: [RoleKind; 10] = [
        Self::Owners,
        Self::MemberManagers,
        Self::Members,
        Self::Curators,
        Self::Relays,
        Self::ClearMeta,
        Self::ManagerMeta,
        Self::CipherMeta,
        Self::MemberDocs,
        Self::Shared,
    ];
}

/// One role of a drawer and the node that plays it.
#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleEntry {
    pub role: RoleKind,
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub node: GroupKey,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// The name of the inventory every drawer is founded with.
pub const MAIN_INVENTORY: &str = "main";

/// A blob inventory the drawer keeps: a doc of kind `blob.inventory` rooted in the ClearMeta node, so
/// every role that reads metadata reads it, and named here so a reader finds it without scanning.
/// Further named inventories are added by an Admin of the drawer, who founds the doc and rewrites
/// the descriptor in one plan.
#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryEntry {
    pub name: String,
    pub doc: DocId,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

/// Which kinds of doc a drawer takes. There is no single standard: a drawer that must not lose docs
/// when people leave (a wiki corpus, a company drawer) accepts owned docs only. Open, so a policy
/// that names a kind this build does not know is carried.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DocKind {
    /// Rooted in the Drawer node. Survives everyone; nobody can pull it, curators de-list it.
    #[serde(rename = "owned")]
    Owned,
    /// Supplied into Shared from the owner's own realm. The owner can pull it at any time.
    #[serde(rename = "shared")]
    Shared,
    /// Supplied into Shared riding standing in another drawer. Lives as long as that standing.
    #[serde(rename = "reshared")]
    Reshared,
    /// A child drawer reached through its Links role.
    #[serde(rename = "included")]
    Included,
    #[datum(other)]
    Unknown(String),
}

impl DocKind {
    /// What a drawer accepts unless it says otherwise.
    pub fn everything() -> Vec<DocKind> {
        vec![Self::Owned, Self::Shared, Self::Reshared, Self::Included]
    }
}

/// `org.example.daybook.drawer.descriptor/main`, on the doc rooted in the Drawer's ClearMeta node.
///
/// Carries what the graph cannot say: which node plays which role, and which kinds of doc the
/// drawer takes. The doc's id is the drawer's ([`DrawerId`]). The doc names the Drawer node
/// ([`Self::drawer`]), and a reader accepts it only if an owner of that node names the doc back in a
/// certificate: anybody can write a doc that states somebody else's node.
#[macros::datum(authority = Drawer::ID, name = "descriptor")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrawerDescriptor {
    /// The Drawer node this describes.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub drawer: GroupKey,
    pub roles: Vec<RoleEntry>,
    /// The kinds of doc the drawer accepts.
    pub accepts: Vec<DocKind>,
    /// Whether this is its realm's default drawer, the one loose docs go to.
    #[serde(default)]
    pub realm_default: bool,
    /// The manager-only metadata doc rooted in `ManagerMeta` (ADR 077 section 3): holds invite
    /// records, custody bundles and admission decisions, readable only by Owners and MemberManagers.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub manager_meta: DocId,
    /// The blob inventories of the drawer (`meta.inventories`), by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inventories: Vec<InventoryEntry>,
    /// Manager-written `drawer.member` records, readable through `MemberDocs`. A relay carries the
    /// doc without reading it. Only Keyline grants standing.
    #[cfg_attr(feature = "schemars", schemars(with = "String"))]
    pub member_list: DocId,
    /// Initial editorial roster source. Decode a missing pointer so that unrelated metadata
    /// stays readable, but never lease or rotate without the founding and live root checks.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roster: Option<DocId>,
    /// The member-only metadata doc rooted in `CipherMeta`: Curators write it, Members read it, and
    /// Relays hold nothing over it. Decode a missing pointer, as for the roster.
    #[cfg_attr(feature = "schemars", schemars(with = "Option<String>"))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cipher_meta: Option<DocId>,
    #[serde(flatten)]
    pub extra: crate::datum::Extra,
}

impl DrawerDescriptor {
    /// The node playing `role`, if the drawer has one. A drawer that never needed a role has none.
    pub fn role(&self, role: &RoleKind) -> Option<GroupKey> {
        self.roles
            .iter()
            .find(|entry| &entry.role == role)
            .map(|entry| entry.node)
    }

    /// The inventory doc named `name`.
    pub fn inventory(&self, name: &str) -> Option<&DocId> {
        self.inventories
            .iter()
            .find(|entry| entry.name == name)
            .map(|entry| &entry.doc)
    }

    /// Whether the drawer lists `kind`. A caller asks about the kinds it operates; a kind it does
    /// not know is carried in the list, never acted on.
    pub fn accepts(&self, kind: &DocKind) -> bool {
        self.accepts.contains(kind)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn descriptor() -> DrawerDescriptor {
        DrawerDescriptor {
            drawer: GroupKey([1; 32]),
            roles: vec![
                RoleEntry {
                    role: RoleKind::Owners,
                    node: GroupKey([2; 32]),
                    extra: Default::default(),
                },
                RoleEntry {
                    role: RoleKind::ClearMeta,
                    node: GroupKey([3; 32]),
                    extra: Default::default(),
                },
            ],
            accepts: vec![DocKind::Owned],
            realm_default: true,
            manager_meta: DocId::new([6; 32]),
            member_list: DocId::new([8; 32]),
            roster: Some(DocId::new([9; 32])),
            cipher_meta: Some(DocId::new([7; 32])),
            inventories: vec![InventoryEntry {
                name: MAIN_INVENTORY.into(),
                doc: DocId::new([5; 32]),
                extra: Default::default(),
            }],
            extra: Default::default(),
        }
    }

    #[test]
    fn a_descriptor_answers_by_role_and_kind() {
        let descriptor = descriptor();
        assert_eq!(descriptor.role(&RoleKind::Owners), Some(GroupKey([2; 32])));
        assert_eq!(descriptor.role(&RoleKind::Relays), None);
        assert!(descriptor.accepts(&DocKind::Owned));
        assert!(!descriptor.accepts(&DocKind::Shared));
        assert_eq!(RoleKind::FOUNDING.len(), 10);
        assert_eq!(RoleKind::FOUNDING[5], RoleKind::ClearMeta);
        assert_eq!(RoleKind::FOUNDING[6], RoleKind::ManagerMeta);
        assert_eq!(RoleKind::FOUNDING[7], RoleKind::CipherMeta);
        assert_eq!(RoleKind::FOUNDING[8], RoleKind::MemberDocs);
        assert_eq!(
            serde_json::to_value(RoleKind::ManagerMeta).unwrap(),
            json!("managerMeta")
        );
        assert_eq!(
            serde_json::from_value::<RoleKind>(json!("managerMeta")).unwrap(),
            RoleKind::ManagerMeta
        );
    }

    #[test]
    fn decoding_a_missing_roster_preserves_unrelated_directory_fields() {
        let mut value = serde_json::to_value(descriptor()).unwrap();
        assert_eq!(value["roster"], json!(DocId::new([9; 32]).to_string()));
        value.as_object_mut().unwrap().remove("roster");
        value["futureDirectory"] = json!({"epoch": 7});
        let incomplete: DrawerDescriptor = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(incomplete.roster, None);
        assert_eq!(serde_json::to_value(incomplete).unwrap(), value);
    }

    #[test]
    fn the_cipher_metadata_doc_round_trips_and_may_be_missing() {
        let named = descriptor();
        let mut value = serde_json::to_value(&named).unwrap();
        assert_eq!(value["cipherMeta"], json!(DocId::new([7; 32]).to_string()));
        assert_eq!(
            serde_json::from_value::<DrawerDescriptor>(value.clone()).unwrap(),
            named
        );

        // Absence is `None`, never an unknown field and never written back as null.
        value.as_object_mut().unwrap().remove("cipherMeta");
        let without: DrawerDescriptor = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(without.cipher_meta, None);
        assert_eq!(without.role(&RoleKind::CipherMeta), None);
        assert!(without.extra.is_empty());
        assert_eq!(serde_json::to_value(without).unwrap(), value);
    }

    #[test]
    fn a_descriptor_carries_roles_and_kinds_it_does_not_know() {
        let value = json!({
            "drawer": GroupKey([1; 32]).to_string(),
            "roles": [
                {"role": "owners", "node": GroupKey([2; 32]).to_string()},
                {"role": "archivists", "node": GroupKey([4; 32]).to_string(), "since": 3},
            ],
            "accepts": ["owned", "mirrored"],
            "memberList": DocId::new([8; 32]).to_string(),
            "realmDefault": false,
            "managerMeta": DocId::new([6; 32]).to_string(),
            "future": {"x": 1},
        });
        let carried: DrawerDescriptor = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(carried.member_list, DocId::new([8; 32]));
        assert_eq!(carried.roles[0].role, RoleKind::Owners);
        assert_eq!(
            carried.roles[1].role,
            RoleKind::Unknown("archivists".into())
        );
        assert_eq!(carried.accepts[1], DocKind::Unknown("mirrored".into()));
        assert!(carried.accepts(&DocKind::Unknown("mirrored".into())));
        assert_eq!(serde_json::to_value(carried).unwrap(), value);
    }

    #[test]
    fn a_drawer_id_is_its_descriptors_text() {
        let id = DrawerId::new([9; 32]);
        let doc = DocId::new([9; 32]);
        assert_eq!(id.doc(), doc);
        assert_eq!(DrawerId::of(&doc), Some(id));
        assert_eq!(id.to_string(), doc.to_string());
        assert_eq!(id.to_string().parse::<DrawerId>().unwrap(), id);
        assert_eq!(serde_json::to_value(id).unwrap(), json!(doc));
        assert_eq!(serde_json::from_value::<DrawerId>(json!(doc)).unwrap(), id);
        assert!("drawer".parse::<DrawerId>().is_err());
    }
}
