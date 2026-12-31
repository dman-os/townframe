//! A drawer a node-local service keeps its own documents in, and how it puts them there.
//!
//! The cartridge registry and the nodule service each keep documents in the acting individual's
//! system drawer: documents they found (rooted in the drawer, so owned) and documents that exist
//! elsewhere and are brought in (shared). A [`Placement`] is that drawer together with the
//! individual that acts and the drawer service, so a consumer holds one value.

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::AddEntry;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::host::HostError;
use super::host::KeylineDrawers;
use super::host::create_local;
use super::host::entries::add_entry;
use super::host::repository;
use super::realm::DrawerUse;
use crate::authority::DomainAuthority;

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
        let reference = create_local(&drawers, DocKind::everything(), DrawerUse::System).await?;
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

    /// A new document the drawer owns and lists. `title` says what it is for, and it has no other
    /// content yet.
    pub async fn create_doc(&self, title: &str) -> Result<DocId, HostError> {
        self.drawers
            .create_owned(self.reference.drawer, title)
            .await
    }

    /// Bring an existing document into the drawer: list it, and share it with the drawer at the level
    /// this node's own seat there holds it. A document the drawer lists and reads already is left
    /// alone, so a service can supply what it needs each time it starts.
    pub async fn supply(&self, doc: &DocId) -> Result<(), HostError> {
        let drawer = self.reference.drawer;
        let node = Identifier::from_bytes(drawer.node().0).expect("a drawer key is a valid key");
        let seat = self.drawers.realm(drawer).await?.device;
        let powers = self
            .drawers
            .hive()
            .standing(
                crate::hive::document_id(doc)?.into(),
                &[node, Identifier::from(seat)],
            )
            .await;
        let [held, seat] = powers[..] else {
            unreachable!("one power for each of the two asked about");
        };
        if held >= Some(Power::Read)
            && self.listed_among(&BTreeSet::from([doc.clone()])).await? == 1
        {
            return Ok(());
        }
        let level = match seat {
            Some(Power::Edit | Power::Admin) => Level::Edit,
            // One that the seat can't read either is refused when the grant is signed.
            _ => Level::Read,
        };
        add_entry(
            &self.drawers,
            Uuid7::new(),
            None,
            &DomainAuthority::Operator,
            AddEntry {
                command: CommandId::try_from(Uuid7::new().to_string())
                    .expect("a UUID is a valid command id"),
                drawer,
                item: Item::doc(doc.clone()),
                share: Share::grant(level, drawer),
            },
        )
        .await?;
        Ok(())
    }

    async fn listed_among(&self, docs: &BTreeSet<DocId>) -> Result<usize, HostError> {
        Ok(self
            .drawers
            .datum_set()
            .listed_among(self.reference.drawer, docs)
            .await
            .map_err(repository)?
            .len())
    }

    /// The documents the drawer lists now.
    pub async fn listed(&self) -> Result<BTreeSet<DocId>, HostError> {
        self.drawers
            .datum_set()
            .listed(self.reference.drawer)
            .await
            .map_err(repository)
    }
}
