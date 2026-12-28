//! The memory backend, in both its modes, obeys the laws every `SyncBackend` runs.

use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::ObjPayload;
use utils_rs::prelude::Res;
use utils_rs::prelude::serde_json;

use crate::driver::backend_laws::BackendRig;
use crate::driver::backend_laws::sync_backend_laws;
use crate::driver::memory::LwwPayload;
use crate::driver::memory::MemoryBackend;
use crate::part_store::ObjState;
use crate::part_store::PartStoreRead;
use crate::part_store::PartStoreServe;
use crate::part_store::laws::stage;
use crate::part_store::oracle::PartWrite;

/// Memory backends share everything but where the payload comes from.
async fn observe(backend: &MemoryBackend, obj: &ObjKey) -> Res<Option<ObjState>> {
    Ok(backend
        .local()
        .obj_states(std::slice::from_ref(obj))
        .await?
        .remove(0))
}

/// Two writes of one object at the same time: the same `written_at`, told apart by the writer
/// alone, which is the order the memory backend breaks the tie by.
fn concurrent_payloads() -> (ObjPayload, ObjPayload) {
    let write = |value: u8, writer: u8| {
        LwwPayload {
            value: serde_json::json!(value),
            written_at: 5,
            writer_id: PeerKey::new(&[writer]),
        }
        .into_payload()
    };
    (write(1, 1), write(2, 2))
}

/// Downloads from a second store standing in for the peer.
struct Download;

impl BackendRig for Download {
    type Backend = MemoryBackend;
    type Stamp = Rev;
    const DOWNLOADS: bool = true;

    fn fresh(&self) -> MemoryBackend {
        MemoryBackend::new(
            crate::part_store::laws::memory_store(),
            crate::part_store::laws::memory_store(),
        )
    }

    async fn peer_holds(
        &self,
        backend: &MemoryBackend,
        obj: &ObjKey,
        payload: Option<&ObjPayload>,
    ) -> Res<()> {
        let source = backend.source().expect("a downloading backend");
        let mut tx = source.begin();
        let write = match payload {
            Some(payload) => PartWrite::SetPayloads(vec![(obj.clone(), payload.clone())]),
            None => PartWrite::DropPayloads(vec![obj.clone()]),
        };
        stage(source, &mut tx, write).await?;
        tx.commit();
        Ok(())
    }

    async fn member_added(&self, backend: &MemoryBackend, obj: &ObjKey, part: &PartKey) -> Res<()> {
        backend.member_added(obj, part).await
    }

    async fn member_removed(
        &self,
        backend: &MemoryBackend,
        obj: &ObjKey,
        part: &PartKey,
    ) -> Res<()> {
        backend.member_removed(obj, part).await
    }

    async fn observe(&self, backend: &MemoryBackend, obj: &ObjKey) -> Res<Option<ObjState>> {
        observe(backend, obj).await
    }

    async fn stamp(&self, backend: &MemoryBackend) -> Res<Rev> {
        backend.local().latest_rev().await
    }

    fn fail_next_write(&self, backend: &MemoryBackend) {
        backend.fail_next_write();
    }

    fn payload(value: u8) -> ObjPayload {
        LwwPayload::at(value)
    }

    fn concurrent_payloads(&self) -> (ObjPayload, ObjPayload) {
        concurrent_payloads()
    }
}

/// Takes the payload from the job: the peer holds nothing, and holds it nowhere.
struct Hinted;

impl BackendRig for Hinted {
    type Backend = MemoryBackend;
    type Stamp = Rev;
    const DOWNLOADS: bool = false;

    fn fresh(&self) -> MemoryBackend {
        MemoryBackend::hinted(crate::part_store::laws::memory_store())
    }

    async fn peer_holds(&self, _: &MemoryBackend, _: &ObjKey, _: Option<&ObjPayload>) -> Res<()> {
        Ok(())
    }

    async fn member_added(&self, backend: &MemoryBackend, obj: &ObjKey, part: &PartKey) -> Res<()> {
        backend.member_added(obj, part).await
    }

    async fn member_removed(
        &self,
        backend: &MemoryBackend,
        obj: &ObjKey,
        part: &PartKey,
    ) -> Res<()> {
        backend.member_removed(obj, part).await
    }

    async fn observe(&self, backend: &MemoryBackend, obj: &ObjKey) -> Res<Option<ObjState>> {
        observe(backend, obj).await
    }

    async fn stamp(&self, backend: &MemoryBackend) -> Res<Rev> {
        backend.local().latest_rev().await
    }

    fn fail_next_write(&self, backend: &MemoryBackend) {
        backend.fail_next_write();
    }

    fn payload(value: u8) -> ObjPayload {
        LwwPayload::at(value)
    }

    fn concurrent_payloads(&self) -> (ObjPayload, ObjPayload) {
        concurrent_payloads()
    }
}

#[tokio::test]
async fn the_downloading_memory_backend_obeys_the_backend_laws() -> Res<()> {
    sync_backend_laws(&Download).await
}

#[tokio::test]
async fn the_hinted_memory_backend_obeys_the_backend_laws() -> Res<()> {
    sync_backend_laws(&Hinted).await
}

/// Two peers of one node notify the same object in different parts, before the node is a member
/// of either. Each is fetched at once, and what both advertised merges: the newer payload wins
/// whichever peer's notification came first.
#[tokio::test]
async fn notifications_of_two_peers_before_membership_are_fetched_and_merged() -> Res<()> {
    use crate::driver::ObjJob;
    use crate::driver::Settle;
    use crate::driver::SyncBackend;
    use crate::part_store::laws::obj;
    use crate::part_store::laws::part;

    let (from_a, from_b) = (
        crate::part_store::laws::memory_store(),
        crate::part_store::laws::memory_store(),
    );
    let a = MemoryBackend::new(crate::part_store::laws::memory_store(), from_a.clone());
    let b = a.sibling(from_b.clone());
    for (store, value) in [(&from_a, 10), (&from_b, 11)] {
        let mut tx = store.begin();
        stage(
            store,
            &mut tx,
            PartWrite::SetPayloads(vec![(obj(1), LwwPayload::at(value))]),
        )
        .await?;
        tx.commit();
    }
    let job = |at: u8, value: u8| ObjJob {
        obj: obj(1),
        add: vec![part(at)],
        remove: vec![],
        payload: Some(LwwPayload::at(value)),
    };
    let payload_of = async || -> Res<Option<ObjPayload>> {
        Ok(observe(&a, &obj(1))
            .await?
            .and_then(|state| state.content.map(|(p, _)| p)))
    };
    for (backend, job) in [(&a, job(1, 10)), (&b, job(2, 11))] {
        assert_eq!(backend.record(job.clone()).await?, Settle::Fetch);
        backend.fetch(job).await?;
    }
    assert_eq!(
        payload_of().await?,
        Some(LwwPayload::at(11)),
        "both were fetched and the newer won"
    );
    Ok(())
}
