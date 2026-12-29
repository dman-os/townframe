//! A drawer a node-local service keeps its own documents in, and how it puts them there.
//!
//! The cartridge registry and the nodule service each keep documents in the acting individual's
//! system drawer: documents they found (rooted in the drawer, so owned) and documents that exist
//! elsewhere and are brought in (supplied, so shared). A [`Placement`] is that drawer together
//! with the individual that acts and the drawer service, so a consumer holds one value.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::Standing;

use super::found::Reserved;
use super::host::HostError;
use super::host::Judged;
use super::host::KeylineDrawers;
use super::listing::ListingError;
use super::realm::DrawerUse;
use super::titles::DrawerText;

#[derive(Clone)]
pub struct Placement {
    drawers: Arc<KeylineDrawers>,
    reference: DrawerRef,
}

impl Placement {
    pub fn new(drawers: Arc<KeylineDrawers>, reference: DrawerRef) -> Self {
        Self { drawers, reference }
    }

    /// The drawer of this node's own documents, made the first time it is asked for: its cartridges,
    /// their settings and grants, and which of them are installed. Whoever can edit those decides
    /// what runs here, so it is kept apart from the default drawer, which a person may share.
    pub async fn system(drawers: Arc<KeylineDrawers>) -> Result<Self, HostError> {
        drawers.listing().catch_up().await?;
        for entry in drawers.realms().system_entries().await? {
            if matches!(
                drawers.judge(&entry).await?,
                Judged::Stands(Standing::Owner)
            ) {
                let reference = entry.reference();
                return Ok(Self { drawers, reference });
            }
        }
        let reference = drawers
            .create_reserved(
                Reserved::new(drawers.hive()),
                DocKind::everything(),
                DrawerUse::System,
            )
            .await?;
        let text = DrawerText {
            title: Some("This node".into()),
            description: Some(
                "Cartridges, their settings and grants, and which are installed. Never shared."
                    .into(),
            ),
        };
        drawers.change_text(reference.drawer, text, false).await?;
        Ok(Self { drawers, reference })
    }

    pub fn reference(&self) -> &DrawerRef {
        &self.reference
    }

    /// The drawer as the docs service names it in a scope or a predicate: the drawer node's key.
    pub fn drawer_doc(&self) -> DocId {
        DocId::new(self.reference.drawer.node().0)
    }

    pub fn drawers(&self) -> &Arc<KeylineDrawers> {
        &self.drawers
    }

    /// A new document rooted in the drawer (owned), listed at once when the acting individual is a
    /// curator, which it is of its own system drawer. `title` says what it is for, and it has no
    /// other content yet.
    pub async fn create_doc(&self, title: &str) -> Result<DocId, HostError> {
        self.drawers
            .create_owned(self.reference.drawer, title)
            .await
    }

    /// Bring an existing document into the drawer (shared).
    pub async fn supply(&self, doc: &DocId) -> Result<(), HostError> {
        self.drawers
            .add_doc(AddDoc {
                drawer: self.reference.drawer,
                doc: doc.clone(),
            })
            .await?;
        Ok(())
    }

    /// The documents the drawer currently lists, excluding hidden and historical entries.
    pub async fn listed(&self) -> Result<BTreeSet<DocId>, ListingError> {
        let listing = self.drawers.listing();
        listing.catch_up().await?;
        Ok(listing
            .entries(self.reference.drawer)
            .await?
            .into_iter()
            .filter(|entry| entry.state == EntryState::Listed)
            .map(|entry| entry.doc)
            .collect())
    }
}
