//! Keeping the node interested in what its drawers list (ADR 073) and in the manager metadata,
//! invite drawers, and incoming usher bid documents of its managed invites (ADR 077).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use keyhive_core::principal::individual::id::IndividualId;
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
    /// Manager metadata docs, invite drawers, and incoming usher bid documents.
    invites: BTreeMap<(IndividualId, DocId), Interest<Database>>,
}

impl Following {
    /// The interest of this node's realm device in `drawer` in `doc`.
    async fn want(&self, drawer: DrawerId, doc: &DocId) -> Result<Interest<Database>, HostError> {
        let document = crate::hive::document_id(doc).expect("a listed doc id is a document id");
        let device = self.drawers.realm(drawer).await?.device;
        Ok(self
            .hive
            .interest(device, Subject::Document(document))
            .await
            .expect("the hive outlives the follower"))
    }

    async fn refresh_invites(&mut self) -> Result<(), HostError> {
        let wanted: BTreeSet<(IndividualId, DocId)> =
            self.drawers.invite_interests().await?.into_iter().collect();
        self.invites.retain(|key, _| wanted.contains(key));
        for (who, doc) in wanted {
            if !self.invites.contains_key(&(who, doc.clone())) {
                let document =
                    crate::hive::document_id(&doc).expect("an invite doc id is a document id");
                let interest = self
                    .hive
                    .interest(who, Subject::Document(document))
                    .await
                    .expect("the hive outlives the follower");
                self.invites.insert((who, doc), interest);
            }
        }
        Ok(())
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
        self.refresh_invites().await
    }

    /// Settles the docs a commit of the listing named.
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
        self.refresh_invites().await
    }
}

/// Follows the drawers this node's realms stand in until `cancelled`.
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
        invites: BTreeMap::new(),
    };
    following.everything().await?;
    loop {
        tokio::select! {
            biased;
            () = &mut cancelled => return Ok(()),
            batch = moves.recv() => match batch {
                Ok(moved) => following.moved(&moved).await?,
                Err(RecvError::Lagged(_)) => following.everything().await?,
                Err(RecvError::Closed) => unreachable!("the listing outlives the follower"),
            },
            changed = hive_moves.changed() => {
                changed.expect("the hive outlives the follower");
                drawers.listing().catch_up().await?;
                drawers.follow_admitted().await?;
                following.everything().await?;
            }
        }
    }
}
