//! The permissions ingress: wakes blobs' derived state when keyhive standing moves.
//!
//! Who may read an inventory's part is not derived state any more: [`crate::parts::BlobPolicy`]
//! reads the peer's Keyline standing when the peer reads. What still needs waking is blobs' own: the inventory's
//! authorization (whether *this* node may read it), the documents whose reconcile depended on
//! it, and the sync routes that follow from it.
//!
//! The wake-up is the hive's access feed ([`big_hive::access_feed`]), one object per keyhive
//! subject (a document or a group) whose entry is rewritten when its access set changes. Every
//! entry is a hint (nothing here applies its content), so the feed is followed with a plain
//! [`Tail`] whose position is stored after a page's hints are acted on.

use std::sync::Arc;

use big_automata::part_store::PartStoreRead as _;
use big_cabinet::hive::Hive;
use big_cabinet_core::DocId;
use big_hive::access_feed::AccessDelta;
use big_hive::access_feed::SubjectKind;
use big_hive::access_feed::access_selector;
use big_hive::access_feed::access_subject;
use utils_rs::prelude::Res;

use crate::tail::Tail;
use crate::work_queue::WorkQueue;

/// The queue progress key the ingress's position is stored under.
const SOURCE: &str = "access";

pub(crate) async fn run(
    hive: Arc<Hive>,
    sql: sqlite_rs::Database,
    queue: WorkQueue,
    mirrors: crate::admission::InventoryMirrors,
    shutdown: impl Future<Output = ()>,
) -> Res<()> {
    mirrors.refresh_policy().await?;
    let parts = hive.access_part_store();
    let mut tail = Tail::new(
        parts.clone(),
        access_selector(),
        queue.progress(SOURCE).await?,
    );
    tokio::pin!(shutdown);
    loop {
        let (through, objects) = tokio::select! {
            biased;
            _ = &mut shutdown => return Ok(()),
            page = tail.next() => page?,
        };
        let mut rearmed = false;
        for object in objects {
            let subject =
                access_subject(&object).expect("the access part lists only access objects");
            let kind = parts
                .obj_states(std::slice::from_ref(&object))
                .await?
                .remove(0)
                .and_then(|state| state.content)
                .map(|(payload, _)| AccessDelta::from_payload(&payload).kind);
            match kind {
                // A document: a change of who stands over it matters if it is an inventory this
                // node knows, and the document's own reconcile reads under standing either way.
                Some(SubjectKind::Document) => {
                    let document = DocId::new(subject.to_bytes());
                    let known = crate::admission::sqlite::queries::known_inventory(
                        &sql,
                        document.to_string(),
                    )
                    .await?;
                    if !known.is_empty() {
                        queue.rearm().await?;
                    }
                    queue.enqueue(&document).await?;
                }
                // A group (or an entry that is gone): any inventory's standing may have moved.
                Some(SubjectKind::Group) | None => {
                    if !rearmed {
                        queue.rearm().await?;
                        rearmed = true;
                    }
                }
            }
        }
        mirrors.refresh_policy().await?;
        queue
            .ingest(SOURCE, through, Default::default(), false)
            .await?;
    }
}
