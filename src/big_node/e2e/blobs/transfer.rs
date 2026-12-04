//! A blob travels to a node that is admitted to the drawer holding a document that references it:
//! the document's owner puts the bytes and files the document in a shared drawer, the member asks
//! to mirror the drawer's blob inventory, and its blob workers follow the drawer, read the owner's
//! inventory and fetch the bytes from the owner.

use super::super::harness::Cluster;
use super::super::harness::SharedDrawer;
use super::super::harness::Topology;
use super::*;
use big_cabinet_core::drawer::views::MemberLevel;

fn blob_datum(info: &BlobInfo, mime: &str) -> BTreeMap<DatumKey, serde_json::Value> {
    BTreeMap::from([(
        DatumKey::from_text(big_blobs_core::Blob::ID, "main").unwrap(),
        json!({
            "mime": mime,
            "digest": info.blob_id.digest_str(),
            "lengthOctets": info.length_octets,
        }),
    )])
}

/// `node` files a document that references the blob `info` in `drawer`.
async fn file_blob_doc(
    node: &BigNode,
    drawer: &SharedDrawer,
    command: &str,
    info: &BlobInfo,
) -> DocId {
    let placement = format!("drawer {}", drawer.id());
    node.core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability: capability(
                    node,
                    DocScope {
                        create: BTreeSet::from([placement.clone()]),
                        ..Default::default()
                    },
                )
                .await,
                command: command.to_owned().try_into().unwrap(),
                placement,
                datums: blob_datum(info, "application/octet-stream"),
            },
        )
        .await
        .unwrap()
        .doc_id
}

async fn a_member_receives_the_bytes_of_a_blob_a_drawer_document_references(level: MemberLevel) {
    let mut cluster = Cluster::boot(&["alice", "bob"]).await;
    cluster.connect(Topology::Pair).await;
    let (alice, bob) = (0, 1);
    let drawer = cluster.share_drawer(alice, &[]).await;
    cluster.admit(alice, bob, &drawer, level).await;
    cluster.mirror_blobs(bob, &drawer).await;

    let owner = cluster.node(alice);
    let info = put_bytes(owner, b"bytes a member has to fetch from the owner").await;
    file_blob_doc(owner, &drawer, "shared-blob-content", &info).await;

    let member = cluster.node(bob);
    // A transfer that completes moves the member's admission state after the bytes are whole in
    // its store, so each move of that state is a moment to look again and nothing is slept on: a
    // transfer that never happens runs into nextest's kill.
    let mut changes = member.core.blob_workers.mirrors.subscribe_changes();
    while member
        .core
        .blobs
        .service
        .stat(&info.blob_id)
        .await
        .unwrap()
        .is_none()
    {
        changes
            .changed()
            .await
            .expect("the member's blob workers outlive the wait");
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

/// The drawer follower passes when the listing moves or a followed drawer's descriptor does. Writes to
/// a doc a drawer already lists move neither, so a burst of them must not pass the follower again: a
/// follower woken by every move of the hive's Hub passes for each write, and reads the descriptor in
/// each pass, which moves the Hub again.
#[tokio::test(flavor = "multi_thread")]
async fn writes_to_a_listed_doc_do_not_pass_the_drawer_follower() {
    const WRITES: usize = 30;
    let mut cluster = Cluster::boot(&["alice"]).await;
    let drawer = cluster.share_drawer(0, &[]).await;
    let node = cluster.node(0);
    let info = put_bytes(node, b"bytes of a doc that is written over and over").await;
    let doc = file_blob_doc(node, &drawer, "follower-quiet", &info).await;
    let write = capability(
        node,
        DocScope {
            write: BTreeMap::from([(doc.clone(), big_cabinet_core::doc::DatumKinds::All)]),
            ..DocScope::default()
        },
    )
    .await;
    let drawers = &node.core.drawers.drawers;
    // What the follower may still owe when the writes start, with nothing slept on: one pass for
    // the listing's signal and one for the descriptor of each drawer it follows.
    let owed = 1 + u64::try_from(drawers.held_drawers().await.unwrap().len()).unwrap();
    let listing = drawers.listing().subscribe();
    let passes = || {
        node.core
            .blob_workers
            .follower_passes
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let (moves_before, passes_before) = (*listing.borrow(), passes());
    for round in 0..WRITES {
        node.core
            .docs
            .client
            .call(
                RequestContext::root(),
                big_cabinet_core::doc::WriteDatums {
                    drawer: drawer.reference.drawer,
                    capability: write,
                    command: None,
                    doc_id: doc.clone(),
                    mode: big_cabinet_core::doc::WriteMode::AtCurrent,
                    set: blob_datum(&info, &format!("text/{round}")),
                    remove: BTreeSet::new(),
                },
            )
            .await
            .unwrap();
    }
    let (moved, passed) = (*listing.borrow() - moves_before, passes() - passes_before);
    assert!(
        passed <= moved + owed,
        "{WRITES} writes to a listed doc passed the follower {passed} times: the listing moved \
         {moved} times and {owed} passes were owed"
    );
    cluster.stop_all().await;
}
