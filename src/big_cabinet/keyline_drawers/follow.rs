//! Keeping the node interested in what its drawers list (ADR 073): a document a drawer the acting
//! individual stands in lists is the node's to hold, so the hive pulls it from whoever has it. The hive
//! holds no durable interest (ADR 066: callers assert it, and it lapses a grace after the lease
//! drops), so this is the caller that asserts it for every doc of every drawer, as long as the drawer
//! lists it and the individual stands in the drawer.
//!
//! The listing is driven, not spawned ([`super::listing`]), and a certificate that arrives from a peer
//! (a doc supplied into the drawer, a member admitted) moves no row until something catches it up. This
//! is the node's driver: the hive moves for every write and lease ([`BigHive::moves`]), and each of
//! them catches the listing up, which is a read of the certificate head when nothing arrived. An
//! admission this node prepared is driven the same way: what it waits for (the inviter's delegation, the
//! descriptor and its content reaching this node) moves the hive and no row of the listing, so each
//! move judges the admissions still pending ([`KeylineDrawers::follow_admitted`]), and a drawer that
//! starts being followed is a batch of the listing that names no doc.
//!
//! What a drawer lists is read once, whole; after that the follower settles only the docs a commit of
//! the listing names ([`Listing::subscribe_moves`]), so a write costs what it moved and not what the
//! drawers hold.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use sqlite_rs::Database;
use tokio::sync::broadcast::error::RecvError;

use super::host::HostError;
use super::host::KeylineDrawers;
use crate::hive::Hive;

struct Following {
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    /// The descriptor docs of the drawers the individual stands in.
    descriptors: BTreeMap<DrawerId, Interest<Database>>,
    /// The listed docs the node holds an interest in.
    docs: BTreeMap<DocId, Interest<Database>>,
}

impl Following {
    /// The interest of this node's realm device in `drawer` in `doc`: the device is the individual
    /// that holds the drawer's docs here.
    async fn want(&self, drawer: DrawerId, doc: &DocId) -> Result<Interest<Database>, HostError> {
        let document = crate::hive::document_id(doc).expect("a listed doc id is a document id");
        let device = self.drawers.realm(drawer).await?.device;
        Ok(self
            .hive
            .interest(device, Subject::Document(document))
            .await
            .expect("the hive outlives the follower"))
    }

    /// Reads every drawer and settles the interests on what they list now.
    async fn everything(&mut self) -> Result<(), HostError> {
        let mut wanted = BTreeMap::new();
        let mut descriptors = BTreeSet::new();
        for view in self.drawers.list_drawers().await? {
            if matches!(view.standing, Standing::Lapsed { .. }) {
                continue;
            }
            descriptors.insert(view.drawer.drawer);
            if !self.descriptors.contains_key(&view.drawer.drawer) {
                let interest = self
                    .want(view.drawer.drawer, &view.drawer.descriptor)
                    .await?;
                self.descriptors.insert(view.drawer.drawer, interest);
            }
            for listed in view.docs {
                wanted.entry(listed.doc).or_insert(view.drawer.drawer);
            }
        }
        self.descriptors
            .retain(|drawer, _| descriptors.contains(drawer));
        self.docs.retain(|doc, _| wanted.contains_key(doc));
        for (doc, drawer) in wanted {
            if !self.docs.contains_key(&doc) {
                let interest = self.want(drawer, &doc).await?;
                self.docs.insert(doc, interest);
            }
        }
        Ok(())
    }

    /// Settles the docs a commit of the listing named. A drawer gained or lost since the last read
    /// moves what every doc of it means to this node, so it is read whole instead.
    async fn moved(&mut self, moved: &[DocId]) -> Result<(), HostError> {
        let held: BTreeSet<DrawerId> = self
            .drawers
            .held_drawers()
            .await?
            .into_iter()
            .map(|reference| reference.drawer)
            .collect();
        if held != self.descriptors.keys().copied().collect() {
            return self.everything().await;
        }
        for doc in moved {
            let listed = self
                .drawers
                .listing()
                .drawers_listing(doc)
                .await?
                .into_iter()
                .find(|drawer| held.contains(drawer));
            match (listed, self.docs.contains_key(doc)) {
                (Some(drawer), false) => {
                    let interest = self.want(drawer, doc).await?;
                    self.docs.insert(doc.clone(), interest);
                }
                (None, true) => {
                    self.docs.remove(doc);
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Follows the drawers this node's realms stand in until `cancelled`: an interest in each document they list
/// and in each descriptor, dropped when the drawer stops listing it or the individual stops standing
/// in it. An error is the drawer host's own failure: the caller's task unwraps it.
pub async fn follow(
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    cancelled: impl Future<Output = ()>,
) -> Result<(), HostError> {
    tokio::pin!(cancelled);
    let mut moves = drawers.listing().subscribe_moves();
    let mut hive_moves = hive.moves();
    let mut following = Following {
        drawers: Arc::clone(&drawers),
        hive,
        descriptors: BTreeMap::new(),
        docs: BTreeMap::new(),
    };
    following.everything().await?;
    loop {
        tokio::select! {
            biased;
            () = &mut cancelled => return Ok(()),
            batch = moves.recv() => match batch {
                Ok(moved) => following.moved(&moved).await?,
                // The docs it missed are not named again.
                Err(RecvError::Lagged(_)) => following.everything().await?,
                Err(RecvError::Closed) => unreachable!("the listing outlives the follower"),
            },
            changed = hive_moves.changed() => {
                changed.expect("the hive outlives the follower");
                drawers.listing().catch_up().await?;
                drawers.follow_admitted().await?;
            }
        }
    }
}
