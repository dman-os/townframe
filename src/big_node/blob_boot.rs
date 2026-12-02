use super::*;
#[cfg(test)]
use big_cabinet_core::authority::Authorization;
#[cfg(test)]
use big_cabinet_core::doc::DocsError;
#[cfg(test)]
use big_cabinet_core::doc::DocsProtocol;
#[cfg(test)]
use big_cabinet_core::doc::MintDocCapability;
#[cfg(test)]
use service_client_core_rs::transport::Client;
#[cfg(test)]
use std::collections::BTreeSet;

/// The one site where the blob workers are wired. It waits on `big_blobs` leaving `big_repo` and
/// `big_sync` (branch `stack/node-128-blobs-on-hive`); the drawers they maintain blobs for are then
/// the docs of the acting individual's drawers.
pub(super) async fn boot(
    _sql: Database,
    _blobs: &big_blobs::Blobs,
    _docs: &DocsRepo,
    _drawers: &DrawerHost,
    _stop: &mut StopToken,
) -> Res<big_blobs::workers::BlobWorkers> {
    todo!("blob workers on the hive (blobs lane)")
}

#[cfg(test)]
pub(super) fn metadata_capability(
    sql: Database,
    docs: Client<DocsProtocol>,
    signer: CapId,
) -> big_blobs::workers::MetadataCapability {
    Arc::new(move |scope| {
        let sql = sql.clone();
        let docs = docs.clone();
        Box::pin(async move {
            if !scope.create.is_empty()
                || !scope.drawers.is_empty()
                || (scope.read.is_empty() && scope.write.is_empty())
            {
                return Err(service_utils_rs::ClientError::Method(DocsError::Denied));
            }
            let write_docs: BTreeSet<_> = scope.write.keys().cloned().collect();
            let read_docs: BTreeSet<_> = scope.read.keys().cloned().collect();
            for document in read_docs.union(&write_docs) {
                let known = sql.query(
                    "SELECT EXISTS (
                         SELECT 1 FROM big_cabinet_drawers
                          WHERE (drawer_id = ?1 OR json_extract(descriptor_json, '$.layout.sensitiveRoot') = ?1)
                            AND json_extract(descriptor_json, '$.layout.$type') = 'org.example.daybook.drawer.singleGroup'
                         UNION ALL
                         SELECT 1 FROM big_cabinet_drawer_meta_docs WHERE doc_id = ?1
                     )",
                    (document.to_string(),),
                ).await
                    .map_err(|error| service_utils_rs::ClientError::Method(DocsError::Repository(error.to_string())))?
                    .one::<bool>()
                    .map_err(|error| service_utils_rs::ClientError::Method(DocsError::Repository(error.to_string())))?;
                if !known {
                    return Err(service_utils_rs::ClientError::Method(DocsError::Denied));
                }
            }
            docs.call_with(
                RequestContext::root(),
                Authorization::identity(signer).metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map(|issued| issued.capability_id)
        })
    })
}
