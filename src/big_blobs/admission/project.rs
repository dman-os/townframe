use super::*;
use crate::BlobService;
use crate::encrypt::TAG_CT_PREFIX;
use crate::encrypt::TAG_PT_PREFIX;
use crate::parts::Parts;
use big_automata_rpc_core::ObjKey;
use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use iroh_blobs::BlobFormat;
use iroh_blobs::Hash;
use iroh_blobs::HashAndFormat;
use iroh_blobs::api::TempTag;
use iroh_blobs::store::virtual_blob::Provider as _;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use utils_rs::prelude::eyre;

#[derive(Clone)]
pub(crate) struct Projection {
    pub service: Arc<BlobService>,
    pub parts: Parts,
    pub hive: Arc<Hive>,
    pub acting: Acting,
}

impl Projection {
    pub async fn readable(&self, inventory: &DocId) -> Res<bool> {
        // readable by any local individual: a read carries no realm
        Ok(big_cabinet::hive::senior_reader(&self.hive, inventory)
            .await
            .is_some())
    }

    /// Publish the pair as decided at `generation`; see `Admission::publish`.
    pub async fn apply(
        &self,
        admission: &Admission,
        inventory: &DocId,
        digest: BlobId,
        generation: u64,
    ) -> Res<()> {
        let projection = self.clone();
        let inventory = inventory.clone();
        let target = inventory.clone();
        admission
            .publish(&inventory, digest, generation, move |mut state, length| {
                Box::pin(async move {
                    let ownership = projection.service.ownership.clone();
                    ownership
                        .publish(move |publication| {
                            Box::pin(async move {
                                let inventory = target;
                                let guards = local_bytes(&projection.service, digest).await?;
                                let available = guards.is_some();
                                state.bytes = available;
                                let authorized = projection.readable(&inventory).await?;
                                let part = crate::workers::inventory_part(&inventory);
                                let owner = format!("inventory:{inventory}:{digest}");
                                // What the part says of the pair is settled before the writer is
                                // taken: the reads above are snapshots of the database the
                                // transaction below writes, and on one connection a snapshot
                                // opened under the writer never begins.
                                let advertised = if state.advertisable() && authorized {
                                    let length =
                                        length.expect("an advertisable pair has a pin length");
                                    let info = projection
                                        .service
                                        .stat(&digest)
                                        .await?
                                        .expect("verified local bytes have a size");
                                    eyre::ensure!(
                                        info.length_octets == length,
                                        "inventory pin length disagrees with verified blob size"
                                    );
                                    Some(serde_json::json!({"lengthOctets": length}))
                                } else {
                                    None
                                };
                                let announced = advertised.is_some();
                                let retained = state.retains_bytes();
                                let parts = projection.parts.clone();
                                // The claim on the bytes and the part that lists them are one
                                // transaction: a peer never reads a part row whose bytes this
                                // node does not own, and the bytes are never released while a
                                // part row still lists them.
                                publication
                                    .transaction(&projection.parts, move |ownership| {
                                        Box::pin(async move {
                                            if retained {
                                                ownership.claim(&owner, &[digest]).await?;
                                            }
                                            let object = ObjKey::from(digest);
                                            match advertised {
                                                Some(payload) => {
                                                    parts
                                                        .publish(
                                                            ownership.parts(),
                                                            object,
                                                            payload,
                                                            part,
                                                        )
                                                        .await?;
                                                }
                                                None => {
                                                    parts
                                                        .withdraw(ownership.parts(), object, part)
                                                        .await?;
                                                }
                                            }
                                            if !retained {
                                                ownership.release(&owner).await?;
                                            }
                                            Ok(())
                                        })
                                    })
                                    .await?;
                                if announced {
                                    projection.service.announce(digest).await?;
                                }
                                drop(guards);
                                Ok(available)
                            })
                        })
                        .await
                })
            })
            .await
    }
}

pub(crate) async fn local_bytes(
    service: &BlobService,
    digest: BlobId,
) -> Res<Option<Vec<TempTag>>> {
    let store = service.store();
    let hash = Hash::from(digest.to_bytes32());
    let guard = store.tags().temp_tag(HashAndFormat::raw(hash)).await?;
    if service.stat(&digest).await?.is_none() {
        return Ok(None);
    }
    if store.blobs().sync_reader(hash).await?.is_some() {
        return Ok(Some(vec![guard]));
    }
    let Some(ciphertext) = store.tags().get(format!("{TAG_CT_PREFIX}{hash}")).await? else {
        return Ok(None);
    };
    if ciphertext.hash != hash
        || ciphertext.format != BlobFormat::Raw
        || service.provider.reader_for(&hash).is_none()
    {
        return Ok(None);
    }
    let Some(plaintext) = store.tags().get(format!("{TAG_PT_PREFIX}{hash}")).await? else {
        return Ok(None);
    };
    if plaintext.hash == hash || plaintext.format != BlobFormat::Raw {
        return Ok(None);
    }
    let plaintext_guard = store
        .tags()
        .temp_tag(HashAndFormat::raw(plaintext.hash))
        .await?;
    if service
        .stat(&BlobId::new(*plaintext.hash.as_bytes()))
        .await?
        .is_none()
        || store.blobs().sync_reader(plaintext.hash).await?.is_none()
    {
        return Ok(None);
    }
    Ok(Some(vec![guard, plaintext_guard]))
}
