//! Every local founding has a keyring reservation, settled atomically with
//! the Hive plan. `CreateDrawer` also has a caller's retry key in Docs.

use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::Standing;

use super::HostError;
use super::Judged;
use super::KeylineDrawers;
use super::Reserved;
use crate::keyline_drawers::listing::sqlite;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::realm::DrawerUse;
use crate::keyline_drawers::realm::drawer_of;
use crate::keyline_drawers::realm::mint;

pub(in crate::keyline_drawers) async fn create_local(
    host: &KeylineDrawers,
    accepts: Vec<DocKind>,
    used_as: DrawerUse,
) -> Result<DrawerRef, HostError> {
    let permit = host
        .local_drawer
        .clone()
        .acquire_owned()
        .await
        .expect("never closed");
    host.listing.catch_up().await?;
    let entries = match used_as {
        DrawerUse::Default => host.realms.default_entries().await?,
        DrawerUse::System => host.realms.system_entries().await?,
        DrawerUse::Ordinary => unreachable!("ordinary drawers are not singletons"),
    };
    for entry in entries {
        match host.judge(&entry).await? {
            Judged::Stands(Standing::Owner) => return Ok(entry.reference()),
            // A cancelled caller may have a founding still committing. Do not
            // allocate a second identity while the first is unresolved.
            Judged::Pending => return Err(DrawerError::Absent.into()),
            Judged::Lost | Judged::Stands(_) => {}
        }
    }
    host.create_reserved(Reserved::new(&host.hive), accepts, used_as, Some(permit))
        .await
}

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
            .create_reserved(reserved, accepts, DrawerUse::Ordinary, None)
            .await
        {
            Ok(founded) => {
                self.commands.finish_drawer(&command).await?;
                Ok(founded)
            }
            Err(error) => {
                // Tracking the listing may have failed *after* the founding committed.
                // Never release the id in that case. Boot will finish tracking it.
                if self.realms.get(reference.drawer).await?.is_none() {
                    self.commands.discard(&command).await?;
                }
                Err(error)
            }
        }
    }

    /// Resolve unfinished foundings before untracked realms are treated as pending admissions.
    pub(super) async fn recover_drawers(&self) -> Result<(), HostError> {
        let db = &self.realms.db;
        // A missing descriptor in a live Hive is not proof of rollback: it
        // remains hidden until the directory publishes the committed plan.
        sqlite::retire_local_foundings(db).await?;
        for row in sqlite::local_foundings(db).await? {
            let drawer = drawer_of(&row.drawer);
            mint::wait(drawer).await;
            if row.committed {
                let entry = self.entry(drawer).await?;
                entry.realm.register(self).await?;
                // Track now if published. Otherwise open() holds an interest
                // and the follower will pick it up like any pending admission.
                self.judge(&entry).await?;
            } else if let Some(realm) = self.realms.get(drawer).await? {
                // A service can reopen on a live Hive with the individuals still registered.
                realm.retire(self).await?;
            } else {
                // Minting can leave keyring entries before inserting the realm row.
                self.realms.forget(drawer).await?;
            }
            sqlite::finish_local_founding(db, row.drawer).await?;
        }
        // The command reserved a fresh identity before minting. After retiring
        // every unfinished mint, only a committed founding can have kept its
        // realm. Its receipt must not depend on the listing catching up.
        for (command, reference) in self.commands.pending_drawers().await? {
            if self.realms.get(reference.drawer).await?.is_some() {
                self.commands.finish_drawer(&command).await?;
            } else {
                self.commands.discard(&command).await?;
            }
        }
        Ok(())
    }
}
