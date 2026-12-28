//! The adapters between [`big_nodule_rt`] and [`BlobService`], so neither the nodule executor nor
//! the blob service depends on the other.
//!
//! [`BlobHandlers`] is the portable [`HandlerStore`]: it reads complete handler components from
//! [`BlobService`] and follows the service's availability feed so a handler whose bytes arrive
//! after `ensure` ran wakes its cartridge's reconcile without polling.
//!
//! `BlobMounts` (native only) makes each workload a `big_blobs_native::WorkingMount` of the blob
//! service and answers `materialize` with the service's own (`BlobService::materialize`): the
//! authority is the blobs handle the guest presents, under the workload's actor, and a blob the
//! node does not hold yet is waited for until the call's deadline, so the file is only ever whole.
//! The service follows the handle while the mount lives, which is how a retracted handle unlinks
//! its files. Boot the wasmtime backend with `WorkingMounts::root()` as its mount root.

use std::collections::BTreeMap;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;

use async_trait::async_trait;
use big_blobs::BlobService;
use big_blobs_core::BlobId;
#[cfg(not(target_arch = "wasm32"))]
use big_blobs_core::BlobsError;
#[cfg(not(target_arch = "wasm32"))]
use big_blobs_native::WorkingMount;
#[cfg(not(target_arch = "wasm32"))]
use big_blobs_native::WorkingMounts;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::Authorization;
use big_cartridges_core::CartridgeId;
use big_nodule_exec::executor::Reensure;
use big_nodule_rt::HandlerBytes;
use big_nodule_rt::HandlerStore;
#[cfg(not(target_arch = "wasm32"))]
use big_nodule_rt::Materialized;
#[cfg(not(target_arch = "wasm32"))]
use big_nodule_rt::Mount;
#[cfg(not(target_arch = "wasm32"))]
use big_nodule_rt::Mounts;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader as _;
use futures::FutureExt as _;
#[cfg(not(target_arch = "wasm32"))]
use service_utils_rs::RequestContext;
use service_utils_rs::StopToken;
use utils_rs::prelude::Res;

type Arrivals = Mutex<BTreeMap<BlobId, BTreeMap<CartridgeId, Reensure>>>;

/// [`HandlerStore`] over [`BlobService`], woken by the blob availability feed.
pub struct BlobHandlers {
    blobs: Arc<BlobService>,
    arrivals: Arc<Arrivals>,
}

/// Starts the availability follower and answers the [`BlobHandlers`] store it wakes.
///
/// `head` is read before returning, and `ensure` registers its waiter before checking the store:
/// any blob announced at or before `head` is already in the store, and any blob announced after
/// `head` is replayed by `open_availability(head)` however late the task opens it.
pub async fn handlers(blobs: Arc<BlobService>) -> Res<(Arc<BlobHandlers>, StopToken)> {
    let head = blobs.availability_revision().await?;
    let (stop, spawner) = StopToken::new();
    let arrivals = Arc::<Arrivals>::default();

    let watcher = spawner.clone();
    let watching = Arc::clone(&blobs);
    let waiting = Arc::clone(&arrivals);
    spawner
        .spawn(async move {
            let mut feed = watching
                .open_availability(head)
                .await
                .expect("opening the blob availability feed");
            let mut cancelled = std::pin::pin!(watcher.cancelled().fuse());
            loop {
                let read = futures::select! {
                    () = cancelled.as_mut() => return,
                    read = feed.next(RevisionReadLimits::default()).fuse() => {
                        read.expect("reading the blob availability feed")
                    }
                };
                let RevisionRead::Entries { entries, .. } = read else {
                    continue;
                };
                let mut waiting = waiting.lock().expect("arrivals lock");
                for entry in entries.into_iter().filter(|entry| entry.value.is_some()) {
                    for (_, reensure) in waiting.remove(&entry.key).into_iter().flatten() {
                        reensure.request();
                    }
                }
            }
        })
        .expect("a fresh stop token accepts tasks");

    Ok((Arc::new(BlobHandlers { blobs, arrivals }), stop))
}

#[async_trait]
impl HandlerStore for BlobHandlers {
    async fn read_all(&self, blob: &BlobId, max_octets: u64) -> HandlerBytes {
        let Some(info) = self.blobs.stat(blob).await.expect("blob store stat") else {
            return HandlerBytes::Missing;
        };
        if info.length_octets > max_octets {
            return HandlerBytes::TooLarge {
                octets: info.length_octets,
            };
        }
        match self
            .blobs
            .read_all(blob, max_octets)
            .await
            .expect("blob store read")
        {
            Some(bytes) => HandlerBytes::Present(bytes),
            None => HandlerBytes::Missing,
        }
    }

    fn wake_on_arrival(&self, blob: BlobId, wake: Reensure) {
        self.arrivals
            .lock()
            .expect("arrivals lock")
            .entry(blob)
            .or_default()
            .insert(wake.cartridge_id().clone(), wake);
    }

    fn forget(&self, cartridge_id: &CartridgeId) {
        let mut arrivals = self.arrivals.lock().expect("arrivals lock");
        arrivals.retain(|_, waiting| {
            waiting.remove(cartridge_id);
            !waiting.is_empty()
        });
    }
}

/// The mounts of the nodule executor, over one blob service and the [`WorkingMounts`] beside its
/// store.
#[cfg(not(target_arch = "wasm32"))]
pub struct BlobMounts {
    pub service: Arc<BlobService>,
    pub mounts: Arc<WorkingMounts>,
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait]
impl Mounts for BlobMounts {
    async fn create(&self) -> std::io::Result<Arc<dyn Mount>> {
        Ok(Arc::new(BlobMount {
            service: Arc::clone(&self.service),
            mount: self.mounts.create().await?,
        }))
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct BlobMount {
    service: Arc<BlobService>,
    mount: Arc<WorkingMount>,
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait]
impl Mount for BlobMount {
    fn dir(&self) -> &Path {
        self.mount.dir()
    }

    async fn materialize(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob: BlobId,
    ) -> Result<Materialized, BlobsError> {
        let materialized = self
            .mount
            .materialize(&self.service, context, authorization, blob)
            .await?;
        Ok(Materialized {
            info: materialized.info,
            name: materialized.name,
        })
    }

    async fn remove(&self) -> std::io::Result<()> {
        self.mount.remove().await
    }
}
