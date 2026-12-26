//! The shell's opener contract: a collection of views that know how to show a whole document of
//! one datum kind. A contributing micro registers a row keyed by the datum tag it understands and
//! links the presentation that shows a document of that kind. The shell's document panel looks up
//! the row for an address's datum tag without starting the contributor, then mounts the row's
//! view with [`OpenedDocument`] once the reader asks to open it.
use clay_mdk::CollectionCapability;
use clay_mdk::CollectionDecl;
use clay_mdk::DeclaredCollection;
use clay_mdk::Link;

/// The contract NSID, and so the declared collection's id, of the openers collection.
pub const OPENERS: &str = "org.example.dayframe.shell.openers";
/// The local binding name under which the shell reads its openers collection, and (by convention)
/// under which a contributor requests write access to it.
pub const OPENERS_BINDING: &str = "openers";
/// Schema NSIDs of [`OPENERS`] keys (a datum tag, text) and values ([`Opener`]), and of its
/// selector (the whole collection).
pub const OPENER_KEY_SCHEMA: &str = "org.example.dayframe.shell.openerKey";
pub const OPENER_VALUE_SCHEMA: &str = "org.example.dayframe.shell.opener";
pub const OPENER_SELECTOR_SCHEMA: &str = "org.example.dayframe.shell.openerSelector";

/// One opener: the name the document panel offers it under, and the presentation that shows a
/// whole document of the datum kind its row is keyed by.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Opener {
    pub title: String,
    pub view: Link,
}

/// What the document panel hands the opener's view: the document to show and the datum in it
/// that the address named.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenedDocument {
    pub document: String,
    pub datum: String,
}

/// The openers collection, keyed by datum tag.
pub struct Openers;

impl CollectionDecl for Openers {
    const NSID: &'static str = OPENERS;
    type Key = String;
    type Value = Opener;
}

impl DeclaredCollection for Openers {
    const KEY_SCHEMA: &'static str = OPENER_KEY_SCHEMA;
    const VALUE_SCHEMA: &'static str = OPENER_VALUE_SCHEMA;
    const SELECTOR_SCHEMA: &'static str = OPENER_SELECTOR_SCHEMA;
    const OFFERED: &'static [CollectionCapability] =
        &[CollectionCapability::Read, CollectionCapability::Register];
}
