//! Keeping the node interested in what its drawers list (ADR 073): a document a drawer the acting
//! individual stands in lists is the node's to hold, so the hive pulls it from whoever has it. The hive
//! holds no durable interest (ADR 066: callers assert it, and it lapses a grace after the lease
//! drops), so this is the caller that asserts it for every doc of every drawer, as long as the drawer
//! lists it and the individual stands in the drawer.
//!
//! The listing is driven, not spawned ([`super::listing`]), and a certificate that arrives from a peer
//! (a doc supplied into the drawer, a member admitted) moves no row until something catches it up. This
//! is the node's driver: it wakes when the hive moves ([`BigHive::moves`]) or the listing does, reads
//! the drawers (which catches the listing up) and settles its interests on what they list.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use sqlite_rs::Database;

use super::host::HostError;
use super::host::KeylineDrawers;
use crate::hive::Acting;
use crate::hive::Hive;

/// Follows the drawers `acting` stands in until `cancelled`: an interest in each document they list
/// and in each descriptor, dropped when the drawer stops listing it or the individual stops standing
/// in it. An error is the drawer host's own failure: the caller's task unwraps it.
pub async fn follow(
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    acting: Acting,
    cancelled: impl Future<Output = ()>,
) -> Result<(), HostError> {
    tokio::pin!(cancelled);
    let by = acting.for_node();
    let mut listing = drawers.listing().subscribe();
    let mut moves = hive.moves();
    let mut held: BTreeMap<DocId, Interest<Database>> = BTreeMap::new();
    loop {
        let mut wanted = BTreeSet::new();
        for view in drawers.list_drawers(by).await? {
            if matches!(view.standing, Standing::Lapsed { .. }) {
                continue;
            }
            wanted.insert(DocId::new(
                view.drawer
                    .descriptor
                    .to_bytes32()
                    .expect("a descriptor id is 32 bytes"),
            ));
            wanted.extend(view.docs.into_iter().map(|listed| listed.doc));
        }
        held.retain(|doc, _| wanted.contains(doc));
        for doc in wanted {
            if !held.contains_key(&doc) {
                let document =
                    crate::hive::document_id(&doc).expect("a listed doc id is a document id");
                let interest = hive
                    .interest(by, Subject::Document(document))
                    .await
                    .expect("the hive outlives the follower");
                held.insert(doc, interest);
            }
        }
        // Waits for the listing to move. The hive moves for every write and lease, so a move only
        // brings the listing up to date (a read of the certificate head when nothing arrived):
        // reading every drawer on each of them would make a write cost what the drawers hold.
        loop {
            tokio::select! {
                biased;
                () = &mut cancelled => return Ok(()),
                changed = listing.changed() => {
                    changed.expect("the listing outlives the follower");
                    break;
                }
                changed = moves.changed() => {
                    changed.expect("the hive outlives the follower");
                    drawers.listing().catch_up().await?;
                    if listing.has_changed().expect("the listing outlives the follower") {
                        break;
                    }
                }
            }
        }
    }
}
