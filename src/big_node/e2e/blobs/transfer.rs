//! A blob travels to a node that is admitted to the drawer holding a document that references it:
//! the document's owner puts the bytes and files the document in a shared drawer, the member's
//! blob workers follow the drawer, read the owner's inventory and fetch the bytes from the owner.

use super::super::harness::Cluster;
use super::super::harness::Topology;
use super::*;
use big_cabinet_core::drawer::views::MemberLevel;

async fn a_member_receives_the_bytes_of_a_blob_a_drawer_document_references(level: MemberLevel) {
    let mut cluster = Cluster::boot(&["alice", "bob"]).await;
    cluster.connect(Topology::Pair).await;
    let (alice, bob) = (0, 1);
    let drawer = cluster.share_drawer(alice, &[]).await;
    cluster.admit(alice, bob, &drawer, level).await;

    let owner = cluster.node(alice);
    let info = put_bytes(owner, b"bytes a member has to fetch from the owner").await;
    let placement = format!("drawer {}", drawer.id());
    owner
        .core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: capability(
                    owner,
                    DocScope {
                        create: BTreeSet::from([placement.clone()]),
                        ..Default::default()
                    },
                )
                .await,
                command: "shared-blob-content".to_owned().try_into().unwrap(),
                placement,
                datums: BTreeMap::from([(
                    DatumKey::from_text(big_blobs_core::Blob::ID, "main").unwrap(),
                    json!({
                        "mime": "application/octet-stream",
                        "digest": info.blob_id.digest_str(),
                        "lengthOctets": info.length_octets,
                    }),
                )]),
            },
        )
        .await
        .unwrap();

    let member = cluster.node(bob);
    let mut waited = 0u32;
    while member
        .core
        .blobs
        .service
        .stat(&info.blob_id)
        .await
        .unwrap()
        .is_none()
    {
        waited += 1;
        if waited % 250 == 0 {
            tracing::info!(
                "INSTR the member still lacks the blob waited_ms={}",
                waited * 20
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edit_member_receives_the_bytes_of_a_blob_a_drawer_document_references() {
    a_member_receives_the_bytes_of_a_blob_a_drawer_document_references(MemberLevel::Edit).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_member_receives_the_bytes_of_a_blob_a_drawer_document_references() {
    a_member_receives_the_bytes_of_a_blob_a_drawer_document_references(MemberLevel::Read).await;
}
