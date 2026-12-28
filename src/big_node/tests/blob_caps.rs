//! The blobs handles the suites that only pass bytes through the node mint. The blobs suites
//! (`blobs/`) keep their own copies until they are ported onto the hive; this is the part the
//! other suites need, so they do not depend on those.

use big_blobs_core::BlobId;
use big_blobs_core::BlobInfo;
use big_blobs_core::BlobsScope;
use big_blobs_core::MintBlobsCapability;
use method_core::ByteBody;

use super::*;

/// Puts `bytes` through the node's blobs service with a fresh put handle: the node's answer is the
/// authoritative [`BlobInfo`].
pub(super) async fn put_bytes(node: &BigNode, bytes: &[u8]) -> BlobInfo {
    node.core
        .blobs
        .put(
            RequestContext::root(),
            put_cap(node).await,
            ByteBody::from_bytes(bytes.to_vec()),
        )
        .await
        .unwrap()
}

/// A blobs handle the node operator mints over the wire, from its identity credential alone,
/// bound to `subject` or, when `None`, to the operator.
pub(super) async fn blob_cap(
    node: &BigNode,
    scope: BlobsScope,
    subject: Option<big_cabinet_core::dmeta::Uuid7>,
) -> CapId {
    node.core
        .blobs
        .client
        .call_with(
            RequestContext::root(),
            operator(node).metadata(),
            MintBlobsCapability {
                capability: None,
                scope,
                rights: Rights::USE,
                subject,
            },
        )
        .await
        .unwrap()
        .capability_id
}

pub(super) async fn put_cap(node: &BigNode) -> CapId {
    put_cap_for(node, None).await
}

/// [`put_cap`] bound to `subject`.
pub(super) async fn put_cap_for(
    node: &BigNode,
    subject: Option<big_cabinet_core::dmeta::Uuid7>,
) -> CapId {
    blob_cap(
        node,
        BlobsScope {
            put: true,
            ..Default::default()
        },
        subject,
    )
    .await
}

pub(super) async fn read_cap(node: &BigNode, blob: &BlobId) -> CapId {
    read_cap_for(node, blob, None).await
}

/// [`read_cap`] bound to `subject`.
pub(super) async fn read_cap_for(
    node: &BigNode,
    blob: &BlobId,
    subject: Option<big_cabinet_core::dmeta::Uuid7>,
) -> CapId {
    blob_cap(
        node,
        BlobsScope {
            read: BTreeSet::from([*blob]),
            ..Default::default()
        },
        subject,
    )
    .await
}

/// Every datum of `doc`, read as the operator.
pub(super) async fn all_datums(node: &BigNode, doc: &DocId) -> DatumsRead {
    let capability = operator_capability(
        node,
        DocScope {
            read: DocScope::read_all([doc.clone()]),
            ..DocScope::default()
        },
    )
    .await;
    node.core
        .docs
        .client
        .call_with(
            RequestContext::root(),
            operator(node).metadata(),
            ReadDatums {
                capability,
                doc_id: doc.clone(),
                at: At::Current,
                datums: None,
                optimistic: false,
            },
        )
        .await
        .unwrap()
}
