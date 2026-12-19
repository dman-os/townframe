//! The small universe the laws draw from, and its writes by index, for the laws and the
//! crate's other tests over a part store.

use crate::interlude::*;
use crate::part_store::AccessLevel;
use crate::part_store::PartStoreWrite;
use crate::part_store::memory::MemoryAccessRows;
use crate::part_store::memory::MemoryPartStore;
use crate::part_store::memory::MemoryPartTx;
use crate::part_store::oracle::PartWrite;
use big_automata_rpc_core::part::ObjPayload;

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

impl GrantStore for MemoryPartStore<MemoryAccessRows> {
    fn grant_access(
        &self,
        tx: &mut MemoryPartTx,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.policy().grant(tx, grants);
        std::future::ready(Ok(()))
    }

    fn revoke_access(
        &self,
        tx: &mut MemoryPartTx,
        revokes: &[(PartKey, PeerKey)],
    ) -> impl Future<Output = Res<()>> + Send {
        self.policy().revoke(tx, revokes);
        std::future::ready(Ok(()))
    }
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
