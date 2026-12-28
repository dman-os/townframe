//! A blob travels to a node that is admitted to the drawer holding a document that references it:
//! the document's owner puts the bytes and files the document in a shared drawer, the member asks
//! to mirror the drawer's blob inventory, and its blob workers follow the drawer, read the owner's
//! inventory and fetch the bytes from the owner.

use big_cabinet_core::drawer::views::MemberLevel;

use super::*;
use crate::tests::harness::Cluster;
use crate::tests::harness::SharedDrawer;
use crate::tests::harness::Topology;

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
pub(in crate::tests) async fn file_blob_doc(
    node: &BigNode,
    drawer: big_cabinet_core::drawer::node::DrawerId,
    command: &str,
    info: &BlobInfo,
) -> DocId {
    let placement = format!("drawer {drawer}");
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

// INSTR: who stands where over `drawer`'s main blob inventory, as each node's Keyline answers, and
// which individuals each node is connected to.
async fn inventory_standing(cluster: &Cluster, drawer: &SharedDrawer) -> String {
    use std::fmt::Write;

    use keyhive_crypto::identifier::Identifier;
    let hex = |id: Identifier| -> String {
        id.to_bytes()[..4]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    };
    let nodes = [("alice", cluster.node(0)), ("bob", cluster.node(1))];
    let inventory = nodes[0]
        .1
        .core
        .drawers
        .drawers
        .get(drawer.reference.clone())
        .await
        .unwrap()
        .descriptor()
        .inventory(big_cabinet_core::drawer::node::MAIN_INVENTORY)
        .expect("the main inventory is named")
        .clone();
    let resource = Identifier::from_bytes(inventory.to_bytes32().unwrap()).unwrap();
    let mut out = format!("inventory={inventory}");
    let mut subjects = Vec::new();
    for (name, node) in nodes {
        let core = &node.core;
        let identity = Identifier::from(core.acting.identity());
        subjects.push((format!("{name}.identity"), identity));
        write!(out, " | {name}: identity={}", hex(identity)).unwrap();
        for entry in core.drawers.drawers.realm_entries().await.unwrap() {
            if entry.realm.drawer != drawer.id() {
                continue;
            }
            let group = Identifier::from_bytes(entry.realm.group.0).unwrap();
            let (steward, device) = (
                Identifier::from(entry.realm.steward),
                Identifier::from(entry.realm.device),
            );
            write!(
                out,
                " realm(group={} steward={} device={})",
                hex(group),
                hex(steward),
                hex(device)
            )
            .unwrap();
            subjects.push((format!("{name}.group"), group));
            subjects.push((format!("{name}.steward"), steward));
            subjects.push((format!("{name}.device"), device));
        }
        let readers: Vec<String> = big_cabinet::hive::readers(&core.hive, &inventory)
            .await
            .into_iter()
            .map(|who| hex(Identifier::from(who)))
            .collect();
        let acting = core
            .acting
            .for_doc(&core.hive, &inventory)
            .await
            .map(|who| hex(Identifier::from(who)));
        let connected: Vec<String> = core
            .peers
            .as_ref()
            .expect("the cluster's nodes have peers")
            .connected()
            .await
            .unwrap()
            .into_iter()
            .map(hex)
            .collect();
        write!(
            out,
            " local_readers={readers:?} acting_for_doc={acting:?} connected_to={connected:?}"
        )
        .unwrap();
    }
    out.push_str(" | power over the inventory");
    for (label, subject) in subjects {
        write!(out, " {label}({}):", hex(subject)).unwrap();
        for (name, node) in nodes {
            let power = node.core.hive.agent_access_on(subject, resource).await;
            write!(out, " {name} says {power:?}").unwrap();
        }
        out.push(';');
    }
    out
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
    file_blob_doc(owner, drawer.id(), "shared-blob-content", &info).await;

    let member = cluster.node(bob);
    // A transfer that completes moves the member's admission state after the bytes are whole in
    // its store, so each move of that state is a moment to look again and nothing is slept on: a
    // transfer that never happens runs into nextest's kill.
    let mut changes = member.core.blob_workers.mirrors.subscribe_changes();
    let mut standing = String::new(); // INSTR
    while member
        .core
        .blobs
        .service
        .stat(&info.blob_id)
        .await
        .unwrap()
        .is_none()
    {
        let now = inventory_standing(&cluster, &drawer).await; // INSTR
        if now != standing {
            tracing::info!(target: "instr", standing = %now, "INSTR standing over the inventory"); // INSTR
            standing = now; // INSTR
        }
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

/// The ciphertext digest a document's blob representation pins, once the blob workers have
/// derived and written it.
async fn ciphertext_of(node: &BigNode, doc: &DocId) -> Option<BlobId> {
    let data = super::all_datums(node, doc).await;
    data.datums.iter().find_map(|(key, datum)| {
        if key.tag().as_str() != big_blobs_core::CipherBlob::ID {
            return None;
        }
        let DatumRead::Accepted { value, .. } = datum else {
            return None;
        };
        let cipher: big_blobs_core::CipherBlob = serde_json::from_value(value.clone()).ok()?;
        cipher.representation.digest.parse().ok()
    })
}

/// A member in the drawer's Relays role mirrors the drawer's main blob inventory on its own:
/// standing as a relay selects the main inventory once the drawer's descriptor names it, with no
/// explicit `select_drawer` call. The relay holds the ciphertext bytes it cannot read.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_mirrors_a_drawers_main_inventory_without_an_explicit_selection() {
    let mut cluster = Cluster::boot(&["alice", "relay"]).await;
    cluster.connect(Topology::Pair).await;
    let (alice, relay) = (0, 1);
    let drawer = cluster.share_drawer(alice, &[]).await;
    cluster.admit_relay(alice, relay, &drawer).await;

    let owner = cluster.node(alice);
    let info = put_bytes(owner, b"ciphertext bytes a relay is expected to mirror").await;
    let doc = file_blob_doc(owner, drawer.id(), "relay-mirrored-blob", &info).await;
    cluster
        .until(async |cluster| ciphertext_of(cluster.node(alice), &doc).await.is_some())
        .await;
    let ciphertext = ciphertext_of(owner, &doc)
        .await
        .expect("the blob workers wrote the cipherBlob datum");

    let member = cluster.node(relay);
    // A transfer that completes moves the relay's admission state after the ciphertext is whole in
    // its store, so each move of that state is a moment to look again and nothing is slept on: a
    // transfer that never happens runs into nextest's kill.
    let mut changes = member.core.blob_workers.mirrors.subscribe_changes();
    while member
        .core
        .blobs
        .service
        .stat(&ciphertext)
        .await
        .unwrap()
        .is_none()
    {
        changes
            .changed()
            .await
            .expect("the relay's blob workers outlive the wait");
    }
    // The relay holds the ciphertext whole, and none of the plaintext it cannot decrypt.
    let hash = iroh_blobs::Hash::from(ciphertext.to_bytes32());
    let bytes = member
        .core
        .blobs
        .service
        .store()
        .blobs()
        .get_bytes(hash)
        .await
        .unwrap();
    assert_eq!(iroh_blobs::Hash::new(&bytes), hash);
    assert!(
        member
            .core
            .blobs
            .service
            .stat(&info.blob_id)
            .await
            .unwrap()
            .is_none(),
        "a relay stores ciphertext only, never the plaintext digest"
    );
    cluster.stop_all().await;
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
    let doc = file_blob_doc(node, drawer.id(), "follower-quiet", &info).await;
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
