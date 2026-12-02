//! A relay of a drawer (ADR 038, ADR 073): a node in the drawer's Relays role stores what it is
//! sent and cannot read it. These tests pin what the node and keyhive do for such a member.

use super::harness::Cluster;
use super::harness::Topology;
use super::*;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::drawer::views::MemberLevel;
use big_hive::OpenOptions;
use service_utils_rs::ClientError;

/// Whether `node` holds the document's history, readable or not.
async fn holds(node: &BigNode, doc: &DocId) -> bool {
    let document = big_cabinet::hive::document_id(doc).unwrap();
    node.hive
        .get_doc(node.acting.for_doc(doc), &document, OpenOptions::default())
        .await
        .unwrap()
        .is_held()
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_member_holds_a_drawer_it_cannot_read() {
    let mut cluster = Cluster::boot(&["dev", "relay"]).await;
    cluster.connect(Topology::Pair).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let note = cluster
        .create_note(0, &drawer, "for the relay's eyes only")
        .await;
    cluster.admit_relay(0, 1, &drawer).await;

    cluster
        .until(async |cluster| holds(cluster.node(1), &note).await)
        .await;

    let relay = cluster.node(1);
    let capability = capability(
        relay,
        DocScope {
            read: DocScope::read_all([note.clone()]),
            ..DocScope::default()
        },
    )
    .await;
    let read = relay
        .docs
        .client
        .call(
            RequestContext::root(),
            ReadDatums {
                capability,
                doc_id: note.clone(),
                at: At::Current,
                datums: None,
                optimistic: false,
            },
        )
        .await;
    // The relay is not refused: it holds the document's ciphertext but has no key for its
    // entries, so materializing never completes and a read stays pending.
    assert!(
        matches!(read, Err(ClientError::Method(DocsError::Pending { .. }))),
        "{read:?}"
    );
    cluster.stop_all().await;
}

/// The phone is linked only to the relay, so everything it reads reaches it through the relay. Dev
/// goes away once the phone can read, and the phone's read then holds with dev offline.
///
/// Dev must not stop before the phone can read. The phone's access is more than its delegation: the
/// relay cannot read, so it has no way to say it holds everything the phone needs, and the phone
/// reading is the observable that does.
#[tokio::test(flavor = "multi_thread")]
async fn a_phone_reads_a_drawer_through_a_relay_while_the_dev_node_is_offline() {
    let mut cluster = Cluster::boot(&["dev", "relay", "phone"]).await;
    cluster.connect(Topology::Line).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let note = cluster
        .create_note(0, &drawer, "written on the dev machine")
        .await;

    cluster.admit_relay(0, 1, &drawer).await;
    cluster.admit(0, 2, &drawer, MemberLevel::Read).await;

    cluster
        .until(async |cluster| cluster.read_note(2, &note).await.is_some())
        .await;
    cluster.stop(0).await;

    assert_eq!(
        cluster
            .read_note(2, &note)
            .await
            .unwrap()
            .text("main")
            .as_deref(),
        Some("written on the dev machine")
    );
    cluster.stop_all().await;
}
