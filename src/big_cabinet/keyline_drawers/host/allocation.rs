//! `CreateDrawer` shares the Docs retry namespace. The plan founds all roles and the
//! descriptor together; the descriptor's committed history distinguishes a lost reply
//! from a crash after minting keys but before the founding committed.

use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;

use super::HostError;
use super::KeylineDrawers;
use super::OpenDrawer;
use super::Reserved;
use crate::keyline_drawers::realm::DrawerUse;

impl KeylineDrawers {
    pub(in crate::keyline_drawers) async fn create_once(
        &self,
        command: CommandId,
        actor: Uuid7,
        digest: [u8; 32],
        accepts: Vec<DocKind>,
    ) -> Result<DrawerRef, HostError> {
        if let Some(replay) = self.commands.replay_drawer(&command, digest, actor).await? {
            return Ok(replay);
        }
        let reserved = Reserved::new(&self.hive);
        let reference = DrawerRef {
            drawer: reserved.drawer(),
            descriptor: reserved.descriptor(),
        };
        self.commands
            .claim_drawer(&command, digest, actor, &reference)
            .await?;
        match self
            .create_reserved(reserved, accepts, DrawerUse::Ordinary)
            .await
        {
            Ok(founded) => {
                self.commands.finish_drawer(&command).await?;
                Ok(founded)
            }
            Err(error) => {
                // Tracking the listing may have failed *after* the founding committed.
                // Never release the id in that case. Boot will finish tracking it.
                if !self.founded(&reference).await {
                    self.realms.forget(reference.drawer).await?;
                    self.commands.discard(&command).await?;
                }
                Err(error)
            }
        }
    }

    async fn founded(&self, reference: &DrawerRef) -> bool {
        let document = crate::hive::document_id(&reference.descriptor)
            .expect("a reserved descriptor is a document");
        self.hive
            .doc_head_state(&document)
            .await
            .is_some_and(|state| state.tree_rev > 0)
    }

    /// Resolve unfinished commands before untracked realms are treated as pending admissions.
    pub(super) async fn recover_drawers(&self) -> Result<(), HostError> {
        for (command, reference) in self.commands.pending_drawers().await? {
            if self.founded(&reference).await {
                let realm = self.realm(reference.drawer).await?;
                let open = OpenDrawer::open(&self.hive, realm, reference).await?;
                self.listing.track(&open).await?;
                self.commands.finish_drawer(&command).await?;
            } else {
                // Registration at open includes realms whose founding never committed.
                if let Some(realm) = self.realms.get(reference.drawer).await? {
                    realm.retire(self).await?;
                } else {
                    // Minting can leave keyring entries before inserting the realm row.
                    self.realms.forget(reference.drawer).await?;
                }
                self.commands.discard(&command).await?;
            }
        }
        Ok(())
    }
}
