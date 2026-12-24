//! Trusted selection and checked edits of an owner configuration document (ADR 092).
//! The host supplies the exact selection; neither a fragment nor a drawer listing elects it.

use super::BrowseError;
use super::Session;
use super::document::docs;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use daytxt_views::location::Location;
use daytxt_views::navigation::Arrangement;
use daytxt_views::navigation::ArrangementError;
use daytxt_views::navigation::Entry;
use daytxt_views::navigation::Navigation;
use daytxt_views::navigation::Profile;
use daytxt_views::navigation::Table;
use serde_json::Value;
use std::collections::BTreeMap;

pub(crate) mod bootstrap;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ProfileRef {
    pub drawer: DrawerRef,
    pub document: DocId,
}

/// The selection and frontier cannot be supplied separately at save time. Only entry
/// operations are exposed: replacing the arrangement could delete unrelated slots.
#[derive(Debug)]
pub struct ProfileDraft {
    selected: ProfileRef,
    heads: Vec<ChangeHash>,
    original: BTreeMap<DatumKey, Value>,
    arrangement: Arrangement,
}

impl ProfileDraft {
    pub fn entries(&self) -> impl ExactSizeIterator<Item = (&DatumKey, &Entry)> {
        self.arrangement.entries()
    }

    pub fn pin(&mut self, label: String, location: Location) -> Result<DatumKey, ArrangementError> {
        self.arrangement.pin(label, location)
    }

    pub fn rename(&mut self, key: &DatumKey, label: String) -> Result<(), ArrangementError> {
        self.arrangement.rename(key, label)
    }

    pub fn move_to(&mut self, key: &DatumKey, index: usize) -> Result<(), ArrangementError> {
        self.arrangement.move_to(key, index)
    }

    pub fn unpin(&mut self, key: &DatumKey) -> Result<(), ArrangementError> {
        self.arrangement.unpin(key)
    }
}

fn kinds(ids: &[&str]) -> DatumKinds {
    DatumKinds::Only(ids.iter().map(|id| DatumTag::new(*id).unwrap()).collect())
}

const PROFILE: &[&str] = &[Profile::ID, Table::ID, Navigation::ID, Entry::ID];

impl Session {
    /// Explicit setup only. Keep the same command and initial records for a retry on
    /// this node. Persist the returned document ID with `drawer`, not the command.
    pub async fn create_profile(
        &self,
        drawer: &DrawerRef,
        command: &CommandId,
        initial: &Arrangement,
    ) -> Result<WriteReceipt, BrowseError> {
        self.check_drawer(drawer).await?;
        // A bare DocScope.create permits every kind. A drawer reach also bounds the
        // initial write; Cabinet separately checks curation for owned placement.
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Write,
                    read: kinds(PROFILE),
                    write: kinds(PROFILE),
                },
            )
            .await?;
        let receipt = self
            .operator()
            .call(CreateDoc {
                capability,
                command: command.clone(),
                placement: format!("owned {}", DocId::new(drawer.drawer.node().0)),
                datums: initial.datums(),
            })
            .await
            .map_err(docs)?;
        self.invalidate_drawers();
        Ok(receipt)
    }

    /// One nonoptimistic read at one frontier, restricted to arrangement records.
    /// This does not read views, resolve tools, or retire the current drawer visit.
    pub async fn read_profile(&self, selected: &ProfileRef) -> Result<ProfileDraft, BrowseError> {
        self.check_drawer(&selected.drawer).await?;
        let capability = self
            .docs_handle(
                &selected.drawer,
                DrawerReach {
                    access: DrawerAccess::Read,
                    read: kinds(PROFILE),
                    write: kinds(&[]),
                },
            )
            .await?;
        let read = self
            .operator()
            .call(ReadDatums {
                capability,
                doc_id: selected.document.clone(),
                at: At::Current,
                datums: None,
                optimistic: false,
            })
            .await
            .map_err(docs)?;
        let mut records = BTreeMap::new();
        for (key, datum) in read.datums {
            let DatumRead::Accepted { value, .. } = datum else {
                return Err(BrowseError::IncompleteProfile(key));
            };
            records.insert(key, value);
        }
        let arrangement = Arrangement::read(&records)?;
        Ok(ProfileDraft {
            selected: selected.clone(),
            heads: read.heads,
            // Compare like encodings. Parsing a pin can normalize its spelling;
            // that alone must not turn into a write to an untouched record.
            original: arrangement.datums(),
            arrangement,
        })
    }

    /// Write only changed records, together. Reload after success or compare the
    /// retained draft with a fresh read on conflict; never rebase it implicitly.
    pub async fn save_profile(&self, draft: &ProfileDraft) -> Result<WriteReceipt, BrowseError> {
        let drawer = &draft.selected.drawer;
        self.check_drawer(drawer).await?;
        let mut set = draft.arrangement.datums();
        let mut remove = std::collections::BTreeSet::new();
        for (key, value) in &draft.original {
            match set.get(key) {
                None => {
                    remove.insert(key.clone());
                }
                Some(current) if current == value => {
                    set.remove(key);
                }
                Some(_) => {}
            }
        }
        if set.is_empty() && remove.is_empty() {
            return Err(BrowseError::UnchangedProfile);
        }
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Write,
                    read: kinds(PROFILE),
                    write: kinds(&[Navigation::ID, Entry::ID]),
                },
            )
            .await?;
        self.operator()
            .call(WriteDatums {
                capability,
                command: None,
                drawer: drawer.drawer,
                doc_id: draft.selected.document.clone(),
                mode: WriteMode::IfDocUnchanged {
                    heads: draft.heads.clone(),
                },
                set,
                remove,
            })
            .await
            .map_err(docs)
    }
}
