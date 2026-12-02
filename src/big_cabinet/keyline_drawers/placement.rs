//! A drawer a node-local service keeps its own documents in, and how it puts them there.
//!
//! The cartridge registry and the nodule service each keep documents in the acting individual's
//! default drawer: documents they found (rooted in the drawer, so owned) and documents that exist
//! elsewhere and are brought in (supplied, so shared). A [`Placement`] is that drawer together
//! with the individual that acts and the drawer service, so a consumer holds one value.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::EntryState;

use super::host::HostError;
use super::host::KeylineDrawers;
use super::listing::ListingError;
use crate::hive::Acting;

#[derive(Clone)]
pub struct Placement {
    drawers: Arc<KeylineDrawers>,
    acting: Acting,
    reference: DrawerRef,
}

impl Placement {
    pub fn new(drawers: Arc<KeylineDrawers>, acting: Acting, reference: DrawerRef) -> Self {
        Self {
            drawers,
            acting,
            reference,
        }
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
    /// curator, which it is of its own default drawer. It has no content yet.
    pub async fn create_doc(&self) -> Result<DocId, HostError> {
        Ok(self
            .drawers
            .add_doc(
                self.acting.for_node(),
                AddDoc {
                    drawer: self.reference.clone(),
                    doc: None,
                },
            )
            .await?
            .doc)
    }

    /// Bring an existing document into the drawer (shared).
    pub async fn supply(&self, doc: &DocId) -> Result<(), HostError> {
        self.drawers
            .add_doc(
                self.acting.for_node(),
                AddDoc {
                    drawer: self.reference.clone(),
                    doc: Some(doc.clone()),
                },
            )
            .await?;
        Ok(())
    }

    /// The documents the drawer lists now (not delisted), after the listing has caught up.
    pub async fn listed(&self) -> Result<BTreeSet<DocId>, ListingError> {
        let listing = self.drawers.listing();
        listing.catch_up().await?;
        Ok(listing
            .entries(self.reference.drawer)
            .await?
            .into_iter()
            .filter(|entry| entry.state != EntryState::Delisted)
            .map(|entry| entry.doc)
            .collect())
    }
}
