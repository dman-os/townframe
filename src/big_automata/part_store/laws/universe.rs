//! The small universe the laws draw from, and its writes by index, for the laws and the
//! crate's other tests over a part store.

use std::sync::Arc;

use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::part::ObjPayload;
use utils_rs::prelude::Res;
use utils_rs::prelude::serde_json;

use crate::part_store::AccessLevel;
use crate::part_store::Holding;
use crate::part_store::PartStoreWrite;
use crate::part_store::memory::MemoryAccessRows;
use crate::part_store::memory::MemoryPartStore;
use crate::part_store::memory::MemoryPartTx;
use crate::part_store::memory::MemoryPolicy;
use crate::part_store::memory::NamespacedMemoryStore;
use crate::part_store::oracle::PartWrite;

/// A store whose access policy is stored grants (`AccessRows`), which a law writes in the
/// store's transactions as the embedder would. The policy's writes are no part of
/// [`PartStoreWrite`]: the log is membership only.
pub trait GrantStore: PartStoreWrite {
    fn grant_access(
        &self,
        tx: &mut Self::Tx,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> impl Future<Output = Res<()>> + Send;
    fn revoke_access(
        &self,
        tx: &mut Self::Tx,
        revokes: &[(PartKey, PeerKey)],
    ) -> impl Future<Output = Res<()>> + Send;
}

impl GrantStore for NamespacedMemoryStore {
    fn grant_access(
        &self,
        tx: &mut MemoryPartTx,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.policy::<MemoryAccessRows>()
            .expect("a served namespace has its policy")
            .grant(tx, grants);
        std::future::ready(Ok(()))
    }

    fn revoke_access(
        &self,
        tx: &mut MemoryPartTx,
        revokes: &[(PartKey, PeerKey)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.policy::<MemoryAccessRows>()
            .expect("a served namespace has its policy")
            .revoke(tx, revokes);
        std::future::ready(Ok(()))
    }
}

/// The namespaces the laws and the crate's other tests run in: a store holds both, and the laws run
/// on each in turn with the other present and untouched, so a law that passes on both also shows
/// that a namespace is blind to its neighbour.
pub static NAMESPACE: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.part.test.one"));
pub static OTHER_NAMESPACE: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.part.test.two"));

/// A memory store holding [`NAMESPACE`] and [`OTHER_NAMESPACE`], served under their own stock
/// access rows, and its handle on `NAMESPACE`: the store of the crate's tests that need one
/// namespace.
pub fn memory_store() -> NamespacedMemoryStore {
    memory_store_on(&NAMESPACE)
}

/// [`memory_store`], as a handle on `namespace`, one of [`NAMESPACE`] and [`OTHER_NAMESPACE`].
pub fn memory_store_on(namespace: &Namespace) -> NamespacedMemoryStore {
    memory_store_with(Arc::new(crate::kit::Instant::now), None, namespace)
}

/// [`memory_store_on`] with its long-poll hubs on `clock` and its generations drawn from `mints` (see
/// [`MemoryPartStore::new`]): for tests that own time or replay a seed.
pub fn memory_store_with(
    clock: crate::kit::Clock,
    mints: Option<Arc<std::sync::atomic::AtomicU64>>,
    namespace: &Namespace,
) -> NamespacedMemoryStore {
    MemoryPartStore::new(
        clock,
        mints,
        [NAMESPACE.clone(), OTHER_NAMESPACE.clone()]
            .into_iter()
            .map(|name| {
                let rows = MemoryAccessRows::new(name.clone());
                (name, Holding::Served(Arc::new(rows) as MemoryPolicy))
            }),
    )
    .ns(namespace)
}

/// The small universe every law and generated sequence draws from.
pub fn obj(index: u8) -> ObjKey {
    ObjKey::new(&[index])
}
pub fn part(index: u8) -> PartKey {
    PartKey::new(&[100 + index])
}
pub fn principal(index: u8) -> PeerKey {
    PeerKey::new(&[200 + index])
}
pub fn payload(value: u8) -> ObjPayload {
    serde_json::json!(value)
}
pub(super) const OBJS: u8 = 4;
pub(super) const PARTS: u8 = 3;
pub(super) const PRINCIPALS: u8 = 3;

/// Stage one batch through the trait.
pub async fn stage<S: GrantStore>(store: &S, tx: &mut S::Tx, write: PartWrite) -> Res<()> {
    match write {
        PartWrite::EnsureParts(parts) => store.ensure_parts(tx, &parts).await,
        PartWrite::SetPayloads(payloads) => store.set_payloads(tx, payloads).await,
        PartWrite::AddMembers(members) => store.add_members(tx, &members).await,
        PartWrite::RemoveMembers(members) => store.remove_members(tx, &members).await,
        PartWrite::DropPayloads(objs) => store.drop_payloads(tx, &objs).await,
        PartWrite::DropPart(part) => store.drop_part(tx, &part).await,
        PartWrite::GrantAccess(grants) => store.grant_access(tx, &grants).await,
        PartWrite::RevokeAccess(revokes) => store.revoke_access(tx, &revokes).await,
    }
}

/// One batch over the universe by index: `(obj, part)` for members, `(obj, value)` for payloads,
/// `(part, principal)` for access (granted at [`AccessLevel::Read`]).
pub fn add(members: &[(u8, u8)]) -> PartWrite {
    PartWrite::AddMembers(members.iter().map(|&(o, p)| (obj(o), part(p))).collect())
}
pub fn remove(members: &[(u8, u8)]) -> PartWrite {
    PartWrite::RemoveMembers(members.iter().map(|&(o, p)| (obj(o), part(p))).collect())
}
pub fn set(payloads: &[(u8, u8)]) -> PartWrite {
    PartWrite::SetPayloads(
        payloads
            .iter()
            .map(|&(o, value)| (obj(o), payload(value)))
            .collect(),
    )
}
pub fn drop_payloads(objs: &[u8]) -> PartWrite {
    PartWrite::DropPayloads(objs.iter().map(|&o| obj(o)).collect())
}
pub fn drop_part(part_index: u8) -> PartWrite {
    PartWrite::DropPart(part(part_index))
}
pub fn grant(grants: &[(u8, u8)]) -> PartWrite {
    PartWrite::GrantAccess(
        grants
            .iter()
            .map(|&(p, u)| (part(p), principal(u), AccessLevel::Read))
            .collect(),
    )
}
pub fn revoke(revokes: &[(u8, u8)]) -> PartWrite {
    PartWrite::RevokeAccess(
        revokes
            .iter()
            .map(|&(p, u)| (part(p), principal(u)))
            .collect(),
    )
}
