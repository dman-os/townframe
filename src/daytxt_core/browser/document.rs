//! What the shell does with one document on purpose: list what it holds, read one value, write a
//! note. A board does none of this.

use crate::browser::BrowseError;
use crate::browser::Session;
use crate::browser::session::node;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::CreateDrawer;
use daytxt_views::Note;
use serde_json::Value;
use service_core_rs::ClientError;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// A document at one set of heads: every datum it holds and its version, and the value of the one
/// that was asked for, if one was.
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentRead {
    pub heads: Vec<ChangeHash>,
    pub datums: BTreeMap<DatumKey, DatumVersion>,
    pub value: Option<DatumRead>,
}

/// The kind of datum the shell writes and edits.
pub fn note_kind() -> DatumTag {
    DatumTag::new(Note::ID).expect("a datum id is a datum tag")
}

/// Where a note the shell creates keeps its text.
pub fn main_note() -> DatumKey {
    DatumKey::from_text(Note::ID, "main").expect("a well-formed datum key")
}

/// `text` in place of the text of `over`, a note as it was read. Whatever else the stored note
/// carries stays, a field this build does not know among it.
pub fn note_value(text: &str, over: Option<&Value>) -> Value {
    let mut value = over
        .cloned()
        .unwrap_or_else(|| serde_json::json!({ "$type": Note::ID }));
    value["value"] = text.into();
    value
}

/// The text of `value`, if it is a note.
pub fn note_text(value: &Value) -> Option<String> {
    serde_json::from_value::<Note>(value.clone())
        .ok()
        .map(|note| note.value)
}

impl Session {
    /// A docs handle that reaches one drawer and nothing else.
    pub(super) async fn docs_handle(
        &self,
        drawer: &DrawerRef,
        reach: DrawerReach,
    ) -> Result<CapId, BrowseError> {
        let handle = self
            .operator()
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    // The docs service names a drawer by its node's key, spelled as a document id.
                    drawers: [(DocId::new(drawer.drawer.node().0), reach)].into(),
                    ..DocScope::default()
                },
            })
            .await
            .map_err(node)?;
        Ok(handle.capability_id)
    }

    /// Lists what `doc` holds and, with a `key`, reads that one value at the same heads.
    ///
    /// The handle reaches `drawer` alone, so a document the drawer does not list is refused however
    /// else the operator could reach it.
    pub async fn document(
        &self,
        drawer: &DrawerRef,
        doc: &DocId,
        key: Option<&DatumKey>,
        at: At,
    ) -> Result<DocumentRead, BrowseError> {
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Read,
                    read: DatumKinds::All,
                    write: DatumKinds::Only(BTreeSet::new()),
                },
            )
            .await?;
        let listing = self
            .operator()
            .call(ListDatums {
                capability,
                doc_id: doc.clone(),
                at,
                with_authors: false,
            })
            .await
            .map_err(docs)?;
        let value = match key {
            None => None,
            Some(key) => self
                .operator()
                .call(ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    // The heads that were listed: a write between the two calls would otherwise put
                    // one version's value beside another's.
                    at: At::Heads(listing.heads.clone()),
                    datums: Some([key.clone()].into()),
                    optimistic: false,
                })
                .await
                .map_err(docs)?
                .datums
                .remove(key),
        };
        Ok(DocumentRead {
            heads: listing.heads,
            datums: listing.datums,
            value,
        })
    }

    /// Founds a drawer that takes every kind of document.
    pub async fn create_drawer(&self) -> Result<DrawerRef, BrowseError> {
        self.operator()
            .call(CreateDrawer {
                capability: None,
                command: fresh_command("drawer"),
                accepts: None,
            })
            .await
            .map_err(node)
    }

    /// Creates a new, empty owned document in `drawer`.
    pub async fn put_document(&self, drawer: &DrawerRef) -> Result<DocId, BrowseError> {
        let placement = format!("owned {}", DocId::new(drawer.drawer.node().0));
        let handle = self
            .operator()
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    create: [placement.clone()].into(),
                    ..DocScope::default()
                },
            })
            .await
            .map_err(node)?;
        let receipt = self
            .operator()
            .call(CreateDoc {
                capability: handle.capability_id,
                command: fresh_command("doc"),
                placement,
                datums: BTreeMap::new(),
            })
            .await
            .map_err(docs)?;
        Ok(receipt.doc_id)
    }

    /// Writes `value` as the note `key` of `doc`, as long as the note is still at `base`: the
    /// default version for one that does not exist yet. [`BrowseError::Conflict`] otherwise, with
    /// nothing written.
    pub async fn write_note(
        &self,
        drawer: &DrawerRef,
        doc: &DocId,
        key: &DatumKey,
        value: Value,
        base: DatumVersion,
    ) -> Result<(), BrowseError> {
        let notes = DatumKinds::Only([note_kind()].into());
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Write,
                    read: notes.clone(),
                    write: notes,
                },
            )
            .await?;
        self.operator()
            .call(WriteDatums {
                capability,
                command: None,
                drawer: drawer.drawer,
                doc_id: doc.clone(),
                mode: WriteMode::IfDatumsUnchanged {
                    datums: [(key.clone(), base)].into(),
                },
                set: [(key.clone(), value)].into(),
                remove: BTreeSet::new(),
            })
            .await
            .map_err(docs)?;
        Ok(())
    }
}

fn fresh_command(prefix: &str) -> CommandId {
    CommandId::try_from(format!("{prefix}-{}", Uuid7::new()))
        .expect("a uuid7 command id fits within 256 bytes")
}

/// The docs service's refusals that say something of their own to a reader.
fn docs(error: ClientError<DocsError>) -> BrowseError {
    match error {
        ClientError::Method(DocsError::Denied) => BrowseError::Denied,
        ClientError::Method(DocsError::DocNotFound { .. }) => BrowseError::NotHere,
        ClientError::Method(DocsError::Conflict { .. }) => BrowseError::Conflict,
        other => node(other),
    }
}
