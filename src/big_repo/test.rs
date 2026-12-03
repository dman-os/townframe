use super::*;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;

use crate::encrypted_blob::decode_encrypted_blob;
use am_utils_rs::codecs::ThroughJson;
use automerge::ReadDoc;
use automerge::ScalarValue;
use automerge::transaction::Transactable;
use big_sync::HostPartStore;
use big_sync::SyncBackend;
use big_sync::backend::contract::SyncBackendHarness;
use big_sync::backend::contract::SyncBackendOutcome;
use big_sync::backend::contract::SyncBackendScenario;
use big_sync::backend::contract::{self};
use big_sync::stress_support;
use big_sync_core::ByteKey;
use big_sync_core::PartKey;
use big_sync_core::PeerKey;
use big_sync_core::SyncCompletionDeets;

/// The band these harnesses run: the one the embedder ships, so big_repo's tests exercise
/// bucket-diff. The offline-reopen stall this used to opt out for is covered by
/// `bucket_band_reconciles_after_offline_reopen`.
const HARNESS_SYNC_MODE: Option<big_sync::SyncMode> = Some(big_sync::SyncMode::Bucket);

/// The scope the machine's RPC calls carry. A peer's responder is looked up by this string, so
/// the node that serves the calls registers its store under it.
const BIG_SYNC_RPC_SCOPE: &str = "big-repo-test";

/// How long a caught-up live lane may park on the peer. The production hold is 15s and a test
/// that waits for convergence cannot pay that, so the client's own pacing knob is short here.
const HARNESS_REPLAY_HOLD_MS: u32 = 50;
use nonempty::NonEmpty;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use subduction_keyhive::KeyhivePeerId;
use tempfile::tempdir;
use tokio::sync::Notify;
use tokio::time::timeout;

/// The on-disk bindings for a repo rooted at `path`.
async fn disk_storage(path: &std::path::Path) -> Res<Storage> {
    Storage::in_directory(
        &sqlite_rs::SqliteRuntime::new(Default::default()),
        path,
        Some(Arc::new(secrets_rs::SecretStore::boot().await?)),
    )
}

pub async fn boot_repo() -> Res<(
    Arc<BigRepo>,
    Arc<big_sync::Ctx>,
    Box<dyn FnOnce() -> futures::future::BoxFuture<'static, Res<()>>>,
)> {
    utils_rs::testing::setup_tracing_once();
    let sqlite_runtime = Arc::new(sqlite_rs::SqliteRuntime::new(Default::default()));
    let (repo, stop) = BigRepo::boot(Config {
        node_identity_seed: [7_u8; 32],
        storage: Storage::memory(&sqlite_runtime).unwrap(),
        scope_key: Arc::from("big-repo-test"),
        hidden_parts: HashSet::new(),
        automerge_frontier_group_scope: Default::default(),
        causal_checkpoint_group_scope: Default::default(),
        group_part_group_scope: Default::default(),
        keyhive_change_notifs: true,
    })
    .await?;
    let shared_store = repo.shared_part_store();
    let (worker, big_sync_stop) = big_sync::spawn_big_sync_worker_with_options(
        Arc::clone(&shared_store),
        HashMap::new(),
        "big-repo-boot-repo",
        None,
        HARNESS_SYNC_MODE,
        Arc::from("big-repo-test"),
    )?;
    let big_sync_host = Arc::new(big_sync::Ctx {
        store: shared_store,
        worker,
    });
    Ok((
        repo,
        big_sync_host,
        Box::new(move || {
            async move {
                stop.stop().await?;
                big_sync_stop.stop().await?;
                // Jobs cancelled by the stops finish on the sqlite workers and
                // own a database handle (and the ephemeral directory) until
                // they do; a test that returns right after stopping would race
                // process exit.
                sqlite_runtime.drain_workers().await;
                eyre::Ok(())
            }
            .boxed()
        }),
    ))
}

pub async fn _boot_disk_repo(
    path: PathBuf,
) -> Res<(
    Arc<BigRepo>,
    Arc<big_sync::Ctx>,
    Box<dyn FnOnce() -> futures::future::BoxFuture<'static, Res<()>>>,
)> {
    std::fs::create_dir_all(&path)
        .wrap_err_with(|| format!("failed creating disk repo path: {}", path.display()))?;
    let (repo, stop) = BigRepo::boot(Config {
        node_identity_seed: [7_u8; 32],
        storage: disk_storage(&path).await?,
        scope_key: Arc::from("big-repo-test"),
        hidden_parts: HashSet::new(),
        automerge_frontier_group_scope: Default::default(),
        causal_checkpoint_group_scope: Default::default(),
        group_part_group_scope: Default::default(),
        keyhive_change_notifs: true,
    })
    .await?;
    let shared_store = repo.shared_part_store();
    let (worker, big_sync_stop) = big_sync::spawn_big_sync_worker_with_options(
        Arc::clone(&shared_store),
        HashMap::new(),
        "big-repo-boot-disk",
        None,
        HARNESS_SYNC_MODE,
        Arc::from("big-repo-test"),
    )?;
    let big_sync_host = Arc::new(big_sync::Ctx {
        store: shared_store,
        worker,
    });
    Ok((
        repo,
        big_sync_host,
        Box::new(move || {
            async move {
                stop.stop().await?;
                big_sync_stop.stop().await?;
                eyre::Ok(())
            }
            .boxed()
        }),
    ))
}

fn get_int_at_root(doc: &automerge::Automerge, key: &str) -> i64 {
    let value = doc
        .get(automerge::ROOT, key)
        .expect("failed reading document")
        .expect("missing key");
    let automerge::Value::Scalar(scalar) = value.0 else {
        panic!("expected scalar value at root");
    };
    match scalar.as_ref() {
        ScalarValue::Int(value) => *value,
        _ => panic!("expected int scalar"),
    }
}

fn get_str_at_root(doc: &automerge::Automerge, key: &str) -> String {
    let value = doc
        .get(automerge::ROOT, key)
        .expect("failed reading document")
        .expect("missing key");
    let automerge::Value::Scalar(scalar) = value.0 else {
        panic!("expected scalar value at root");
    };
    match scalar.as_ref() {
        ScalarValue::Str(value) => value.to_string(),
        _ => panic!("expected string scalar"),
    }
}

fn try_get_str_at_root(doc: &automerge::Automerge, key: &str) -> Option<String> {
    let (value, _) = doc
        .get(automerge::ROOT, key)
        .expect("failed reading document")?;
    let automerge::Value::Scalar(scalar) = value else {
        panic!("expected scalar value at root");
    };
    match scalar.as_ref() {
        ScalarValue::Str(value) => Some(value.to_string()),
        _ => panic!("expected string scalar"),
    }
}

async fn recv_change_batch(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<BigRepoChangeNotification>>,
) -> Vec<BigRepoChangeNotification> {
    rx.recv()
        .await
        .expect("change listener closed unexpectedly")
}

async fn recv_head_batch(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<super::changes::BigRepoHeadNotification>>,
) -> Vec<super::changes::BigRepoHeadNotification> {
    rx.recv().await.expect("head listener closed unexpectedly")
}

async fn get_keyhive_agent(repo: &Arc<BigRepo>, peer_id: PeerKey) -> Res<Option<BigKeyhiveAgent>> {
    let kh_peer_id = KeyhivePeerId::from_bytes(peer_id.to_bytes32().expect(ERROR_IMPOSSIBLE));
    repo.keyhive().get_agent_by_peer_id(&kh_peer_id).await
}

fn keyhive_document_id_for_big_repo_doc(
    doc_id: DocumentId,
) -> keyhive_core::principal::document::id::DocumentId {
    let doc_id_bytes = doc_id.to_bytes32().expect(ERROR_IMPOSSIBLE);
    let vk = ed25519_dalek::VerifyingKey::from_bytes(&doc_id_bytes)
        .expect("doc id should be a valid keyhive document id");
    keyhive_core::principal::document::id::DocumentId::from(
        keyhive_core::principal::identifier::Identifier::from(vk),
    )
}

async fn wait_for_document_access_notification(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<crate::changes::BigRepoDomainNotification>>,
    doc_id: DocumentId,
    member_id: PeerKey,
    expected_access: crate::changes::BigRepoAccess,
) -> Res<()> {
    loop {
        let notifications = rx.recv().await.expect("domain listener must remain open");
        if notifications.iter().any(|notification| {
            matches!(
                notification,
                crate::changes::BigRepoDomainNotification::DocumentAccessChanged {
                    doc_id: candidate_doc,
                    member_id: candidate_member,
                    access,
                } if *candidate_doc == doc_id
                    && *candidate_member == member_id
                    && *access == expected_access
            )
        }) {
            return Ok(());
        }
    }
}

#[tokio::test]
async fn causal_coverage_deduplicates_per_epoch_and_rotates_at_unchanged_frontier() -> Res<()> {
    let (repo, _part_store, stop) = boot_repo().await?;
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "stable-frontier"))
        .expect("failed seeding doc");
    let handle = repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    let initial_count = repo.inspect_stored_doc_blobs(doc_id.clone()).await?.len();

    assert!(repo.runtime.ensure_causal_coverage(doc_id.clone()).await?);
    assert_eq!(
        repo.inspect_stored_doc_blobs(doc_id.clone()).await?.len(),
        initial_count,
        "the initial ordinary write already covers its current epoch"
    );

    let kh_doc_id = keyhive_document_id_for_big_repo_doc(doc_id.clone());
    let keyhive = repo.keyhive().clone_keyhive();
    let (update, local_secret) = keyhive.force_pcs_update(kh_doc_id).await?;
    crate::runtime2::support::persist_cgka_updates_durably(
        &repo.keyhive_protocol,
        &repo.keyhive_storage,
        vec![update],
        vec![local_secret],
    )
    .await?;

    assert!(repo.runtime.ensure_causal_coverage(doc_id.clone()).await?);
    let rotated_count = repo.inspect_stored_doc_blobs(doc_id.clone()).await?.len();
    assert_eq!(
        rotated_count,
        initial_count + 1,
        "a new epoch at the same Automerge frontier needs one checkpoint"
    );
    for _ in 0..3 {
        assert!(repo.runtime.ensure_causal_coverage(doc_id.clone()).await?);
    }
    assert_eq!(
        repo.inspect_stored_doc_blobs(doc_id).await?.len(),
        rotated_count,
        "replayed attempts in one epoch must not mint duplicate checkpoints"
    );
    stop().await?;
    Ok(())
}

#[tokio::test]
async fn startup_audit_repairs_update_persisted_without_checkpoint() -> Res<()> {
    let temp_root = tempdir()?;
    let repo_path = temp_root.path().join("checkpoint-crash-window");
    let (repo, _part_store, stop) = _boot_disk_repo(repo_path.clone()).await?;
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "crash-window"))
        .expect("failed seeding doc");
    let handle = repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    let kh_doc_id = keyhive_document_id_for_big_repo_doc(doc_id.clone());
    let (update, local_secret) = repo
        .keyhive()
        .clone_keyhive()
        .force_pcs_update(kh_doc_id)
        .await?;
    crate::runtime2::support::persist_cgka_updates_durably(
        &repo.keyhive_protocol,
        &repo.keyhive_storage,
        vec![update],
        vec![local_secret],
    )
    .await?;

    drop(handle);
    stop().await?;
    drop(repo);

    let (reopened, _part_store, reopened_stop) = _boot_disk_repo(repo_path).await?;
    loop {
        let repaired = reopened
            .inspect_stored_doc_blobs(doc_id.clone())
            .await?
            .into_iter()
            .filter_map(|raw| decode_encrypted_blob(&raw).ok())
            .filter_map(|encrypted| encrypted.content_ref.try_into().ok())
            .map(sedimentree_core::loose_commit::id::CommitId::new)
            .any(crate::runtime2::support::is_causal_checkpoint_id);
        if repaired {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    reopened_stop().await?;
    Ok(())
}

/// A local commit stores its own Automerge change, not a materialization of the document: the
/// bytes a write adds to storage are bounded by the change it made, whatever the size of the
/// document it lands in. Loading the document is the sedimentree's job, from the fragments that
/// boundary commits compact plus the loose commits no fragment covers, so the test also writes
/// two boundary commits (each stores a fragment, and minimization discards the loose commits it
/// covers) and reloads the document from disk in a fresh repo.
#[tokio::test]
async fn local_commits_store_change_bytes_and_reload_from_fragments_and_loose_commits() -> Res<()> {
    // Per-blob cost a loose commit adds on top of its change bytes: the keyhive envelope
    // (nonce, content/pred refs, PCS hashes, one ancestor key per parent) and its encoding.
    const ENVELOPE_OVERHEAD: usize = 1024;
    const WRITES: usize = 64;
    const BOUNDARY_WRITES: [usize; 2] = [20, 45];

    /// Write note `index`, grinding a nonce into its body until the change hash lands on the
    /// requested side of the sedimentree boundary (a leading zero byte, the depth metric both
    /// Automerge's and sedimentree's fragments use). The commit time is pinned so the hash a
    /// probe on a clone finds is the hash the real write produces.
    fn write_note(doc: &mut automerge::Automerge, index: usize, boundary: bool) -> usize {
        let commit = |doc: &mut automerge::Automerge, nonce: u32| {
            doc.transact_with(
                |_| automerge::transaction::CommitOptions::default().with_time(0),
                |tx| {
                    tx.put(
                        automerge::ROOT,
                        format!("note-{index:03}"),
                        // Hash-derived text so the document cannot compress its notes away.
                        format!(
                            "{} #{nonce}",
                            blake3::hash(format!("note {index}").as_bytes()).to_hex()
                        ),
                    )
                },
            )
            .expect("failed writing note")
            .hash
            .expect("a put is a change")
        };
        let nonce = (0_u32..)
            .find(|nonce| (commit(&mut doc.clone(), *nonce).0[0] == 0) == boundary)
            .expect(ERROR_IMPOSSIBLE);
        let head = commit(doc, nonce);
        assert_eq!(
            head.0[0] == 0,
            boundary,
            "the probe and the write hash alike"
        );
        doc.get_change_by_hash(&head)
            .expect(ERROR_IMPOSSIBLE)
            .raw_bytes()
            .len()
    }

    let temp_root = tempdir()?;
    let repo_path = temp_root.path().join("change-bytes");
    let (repo, _part_store, stop) = _boot_disk_repo(repo_path.clone()).await?;
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "seed"))
        .expect("failed seeding doc");
    let handle = repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    let sed_id =
        sedimentree_core::id::SedimentreeId::new(doc_id.to_bytes32().expect(ERROR_IMPOSSIBLE));
    let stored_bytes = |blobs: Vec<Vec<u8>>| blobs.iter().map(Vec::len).sum::<usize>();
    let mut stored = stored_bytes(repo.inspect_stored_doc_blobs(doc_id.clone()).await?);

    let mut largest_change = 0;
    for index in 0..WRITES {
        let boundary = BOUNDARY_WRITES.contains(&index);
        let change_len = handle
            .with_document(|doc| write_note(doc, index, boundary))
            .await?;
        largest_change = largest_change.max(change_len);
        let next = stored_bytes(repo.inspect_stored_doc_blobs(doc_id.clone()).await?);
        if boundary {
            // The boundary commit stored its fragment, and minimization dropped the loose
            // commits it covers, the boundary's own among them.
            let head = handle.with_document_read(|doc| doc.get_heads()).await;
            let head_id = sedimentree_core::loose_commit::id::CommitId::new(head[0].0);
            let fragments = <SqliteBigRepoStore as subduction_core::storage::traits::Storage<
                future_form::Sendable,
            >>::load_fragment_metas(&repo.sqlite_store, sed_id)
            .await?;
            assert!(
                fragments.iter().any(|fragment| fragment.head() == head_id),
                "boundary commit should persist its requested fragment"
            );
            assert!(
                <SqliteBigRepoStore as subduction_core::storage::traits::Storage<
                    future_form::Sendable,
                >>::load_loose_commit(&repo.sqlite_store, sed_id, head_id)
                .await?
                .is_none(),
                "the persisted fragment should durably absorb its covered loose head"
            );
        } else {
            assert!(
                next <= stored + change_len + ENVELOPE_OVERHEAD,
                "write {index} grew storage by {} bytes for a {change_len} byte change",
                next.saturating_sub(stored),
            );
        }
        stored = next;
    }

    let (expected_content, expected_heads, materialized_len) = handle
        .with_document_read(|doc| {
            (
                serde_json::to_value(automerge::AutoSerde::from(doc)).expect(ERROR_IMPOSSIBLE),
                doc.get_heads(),
                doc.save().len(),
            )
        })
        .await;
    // The per-write bound above only discriminates once a materialized document outgrows a
    // change plus its envelope; past that, a loose commit carrying the document would fail it.
    assert!(
        materialized_len > 2 * (largest_change + ENVELOPE_OVERHEAD),
        "the document ({materialized_len} bytes) must outgrow a change for the bound to bite"
    );
    // O(writes × change), not O(writes × document).
    assert!(
        stored <= WRITES * (largest_change + ENVELOPE_OVERHEAD),
        "{WRITES} writes stored {stored} bytes; a materialized document is {materialized_len}"
    );
    drop(handle);
    stop().await?;
    drop(repo);

    let (reopened, _part_store, reopened_stop) = _boot_disk_repo(repo_path).await?;
    let DocLookup::Ready(reloaded) = reopened.get_doc(&doc_id).await? else {
        panic!("a fully local document must reload ready");
    };
    assert!(!reloaded.is_partially_decrypted());
    let (content, heads) = reloaded
        .with_document_read(|doc| {
            (
                serde_json::to_value(automerge::AutoSerde::from(doc)).expect(ERROR_IMPOSSIBLE),
                doc.get_heads(),
            )
        })
        .await;
    assert_eq!(heads, expected_heads);
    assert_eq!(content, expected_content);
    drop(reloaded);
    reopened_stop().await?;
    Ok(())
}

#[tokio::test]
async fn create_doc_with_group_parent_uses_public_group_api() -> Res<()> {
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 91, true).await?;
    let client = SyncRepoNode::boot(client_path, 92, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;

    owner_conn.sync_keyhive_with_peer().await?;

    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after keyhive sync");

    let group = owner.repo.create_group_with_parents(vec![]).await?;
    owner
        .repo
        .add_member_to_group(
            client_agent.clone(),
            &group,
            keyhive_core::access::Access::Read,
        )
        .await?;

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "seed"))
        .expect("failed seeding doc");
    let handle = owner
        .repo
        .create_doc_with_parents(doc, vec![group.clone().into()])
        .await?;
    let doc_id = handle.document_id();

    owner_conn.sync_keyhive_with_peer().await?;
    client_conn.sync_keyhive_with_peer().await?;

    client_conn.sync_doc_with_peer(doc_id.clone()).await?;
    let client_doc = wait_for_doc_handle(&client.repo, doc_id).await;
    let title = client_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "seed");

    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

/// ADR 012 decision 6: big_repo's harnesses run the band its embedder ships, and the reason
/// this embedder was opted out was the offline-reopen path — the machine starts
/// post-reopen and did not complete, blocking `wait_for_full_sync`. Nothing covered it, so
/// this is the coverage: a pair reconciles on the bucket band, the client goes offline, the
/// owner writes while it is gone, and the reopened client must reconcile again.
#[tokio::test]
async fn bucket_band_reconciles_after_offline_reopen() -> Res<()> {
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 211, true).await?;
    let client = SyncRepoNode::boot(client_path.clone(), 212, false).await?;

    let group = owner.repo.create_group_with_parents(vec![]).await?;
    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;
    owner_conn.sync_keyhive_with_peer().await?;

    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after keyhive sync");
    owner
        .repo
        .add_member_to_group(client_agent, &group, keyhive_core::access::Access::Read)
        .await?;

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "before-reopen"))
        .expect("failed seeding doc");
    let handle = owner
        .repo
        .create_doc_with_parents(doc, vec![group.clone().into()])
        .await?;
    let first_doc = handle.document_id();
    // The doc's content lives in the group part it was created in; `o:{doc}` is only the
    // subscription view of it, materialized lazily by whoever subscribes (decision 3). The
    // full-sync barrier can only name a part the worker registers, and the harness registers the
    // synthetic one on both nodes -- a real part is advertised by its holder alone, which the
    // puller is about to receive -- so the doc is given that membership too, as the other
    // big_repo sync tests do. That makes the band fence below real work rather than an empty
    // part, and the explicit doc sync is what a doc's payload travels by; a completed part sync
    // does not imply its members' payloads were fetched (see the payload-can-trail-membership
    // contract).
    owner
        .big_sync_store
        .add_obj_to_parts(first_doc.clone(), stress_support::test_parts())
        .await?;
    drop(handle);

    owner_conn.sync_keyhive_with_peer().await?;
    client_conn.sync_keyhive_with_peer().await?;
    // The delegations reach each node's local Keyhive asynchronously through its hub, and the
    // group part is registered from that membership view, so fence the reconciliation before
    // asking the worker which parts the peer advertises (the fence the access-matrix tests use).
    owner.repo.wait_for_keyhive_reconciliation().await?;
    client.repo.wait_for_keyhive_reconciliation().await?;
    wait_for_pair_full_sync(&owner, &client).await?;
    client_conn.sync_doc_with_peer(first_doc.clone()).await?;
    let client_doc = wait_for_doc_handle(&client.repo, first_doc).await;
    let title = client_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(
        title, "before-reopen",
        "the bucket band must move data, not merely complete"
    );

    // Take the client offline and let the owner write while it is gone.
    drop(owner_conn);
    drop(client_conn);
    client.shutdown().await?;

    let mut second = automerge::Automerge::new();
    second
        .transact(|tx| tx.put(automerge::ROOT, "title", "created-offline"))
        .expect("failed seeding doc");
    let handle = owner
        .repo
        .create_doc_with_parents(second, vec![group.clone().into()])
        .await?;
    let second_doc = handle.document_id();
    owner
        .big_sync_store
        .add_obj_to_parts(second_doc.clone(), stress_support::test_parts())
        .await?;
    drop(handle);

    // Reopen the client and reconcile again: this is the path that used to stall.
    let client = SyncRepoNode::boot(client_path, 212, false).await?;
    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;
    owner_conn.sync_keyhive_with_peer().await?;
    // A reopened node starts with an empty membership view, so it must pull and reconcile
    // before the pair can complete a full sync.
    owner.repo.wait_for_keyhive_reconciliation().await?;
    client.repo.wait_for_keyhive_reconciliation().await?;
    wait_for_pair_full_sync(&owner, &client).await?;

    client_conn.sync_doc_with_peer(second_doc.clone()).await?;
    let reopened_doc = wait_for_doc_handle(&client.repo, second_doc).await;
    let title = reopened_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "created-offline");

    drop(owner_conn);
    drop(client_conn);
    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn allocate_commit_abandon_id_lifecycle() -> Res<()> {
    let temp_root = tempdir()?;
    let owner = SyncRepoNode::boot(temp_root.path().join("owner"), 191, true).await?;
    let intended = owner.repo.create_group_with_parents(vec![]).await?;
    let doc_id = owner.repo.allocate_id().await?;

    assert!(!owner.repo.contains_sedimentree_id(doc_id.clone()).await?);
    assert!(
        !owner
            .repo
            .keyhive()
            .keyhive_document_exists(doc_id.clone())
            .await?
    );
    assert!(owner.repo.reserved_doc_ids().await?.contains(&doc_id));
    // A reservation is not yet a Keyhive authority: no group contains it.
    assert!(
        !owner
            .repo
            .documents_in_group(&intended)
            .await
            .contains(&doc_id)
    );

    let mut initial = automerge::Automerge::new();
    initial
        .transact(|tx| tx.put(automerge::ROOT, "id", doc_id.to_string()))
        .expect("failed creating initial document commit");
    let retry_initial = initial.clone();
    let handle = owner
        .repo
        .commit_id(
            doc_id.clone(),
            initial,
            Vec::new(),
            &[intended.clone().into()],
        )
        .await?;
    assert!(owner.repo.contains_sedimentree_id(doc_id.clone()).await?);
    assert!(
        owner
            .repo
            .keyhive()
            .keyhive_document_exists(doc_id.clone())
            .await?
    );
    assert!(
        owner
            .repo
            .documents_in_group(&intended)
            .await
            .contains(&doc_id),
        "the commit must member the document in the caller-passed coparents"
    );
    // commit_id deletes the reservation row as its final step, so a committed
    // id is no longer a recovery candidate.
    assert!(
        !owner.repo.reserved_doc_ids().await?.contains(&doc_id),
        "commit_id must drop the reservation"
    );
    let expected_export = handle.export().await;

    // Re-committing the same allocation is idempotent: it must neither re-stage
    // nor double-apply the authority creation, and the content is untouched.
    let recommitted = owner
        .repo
        .commit_id(
            doc_id.clone(),
            retry_initial,
            Vec::new(),
            &[intended.clone().into()],
        )
        .await?;
    assert_eq!(
        recommitted.export().await,
        expected_export,
        "the re-commit must reproduce the identical document"
    );
    let mut mismatch = automerge::Automerge::new();
    mismatch
        .transact(|tx| tx.put(automerge::ROOT, "different", true))
        .expect("failed creating mismatched document content");
    let mismatch_error = owner
        .repo
        .commit_id(doc_id.clone(), mismatch, Vec::new(), &[])
        .await
        .expect_err("different persisted content must be rejected");
    assert!(
        mismatch_error.to_string().contains("mismatch"),
        "unexpected error: {mismatch_error}"
    );
    assert!(
        owner
            .repo
            .documents_in_group(&intended)
            .await
            .contains(&doc_id),
        "the re-commit must not re-do any authority surgery"
    );

    // Abandon on an already-committed id is a no-op on the absent row: the
    // committed document stays exactly as it is.
    owner.repo.abandon_allocation(doc_id.clone()).await?;
    assert!(
        owner
            .repo
            .keyhive()
            .keyhive_document_exists(doc_id.clone())
            .await?
    );

    owner.shutdown().await?;
    Ok(())
}

/// Abandon is pure local bookkeeping: the reservation row goes (once, then
/// again without error), and no keyhive operation happens — the id becomes
/// uncommittable, and an id that was never allocated abandons silently too.
/// `commit_reserved` is the rescue verb for a commit crashed inside
/// `commit_id` after the keyhive authority was created but before the
/// Sedimentree persisted: the reservation still holds the staged record (and
/// the row), so the finish reproduces the identical document and deletes the
/// row like any successful commit.
#[tokio::test]
async fn commit_reserved_finishes_an_interrupted_commit() -> Res<()> {
    let temp_root = tempdir()?;
    let repo_path = temp_root
        .path()
        .join("reserved-document-interrupted-commit");
    let (repo, _part_store, stop) = _boot_disk_repo(repo_path.clone()).await?;
    let doc_id = repo.allocate_id().await?;
    let mut initial = automerge::Automerge::new();
    initial
        .transact(|tx| tx.put(automerge::ROOT, "id", doc_id.to_string()))
        .expect("failed creating staged initial document");
    let expected_bytes = initial.save();
    // Simulate the crash window precisely: stage the record, create the
    // keyhive authority from the reserved signer (events persisted), and stop
    // before any Sedimentree persistence. The interrupted `commit_id` leaves
    // the reservation row behind with everything else.
    repo.keyhive
        .stage_reserved_doc(
            doc_id.clone(),
            expected_bytes.clone(),
            Vec::new(),
            &repo.keyhive_storage,
        )
        .await?;
    let heads = initial
        .get_heads()
        .into_iter()
        .map(|head| head.0)
        .collect::<Vec<_>>();
    repo.keyhive
        .finalize_reserved_doc(
            doc_id.clone(),
            Vec::new(),
            nonempty::NonEmpty::from_vec(heads).expect("initial document has heads"),
            &repo.keyhive_protocol,
            &repo.keyhive_storage,
        )
        .await?;
    assert!(repo.keyhive.keyhive_document_exists(doc_id.clone()).await?);
    assert!(!repo.contains_sedimentree_id(doc_id.clone()).await?);
    stop().await?;
    drop(repo);

    let (reopened, _part_store, reopened_stop) = _boot_disk_repo(repo_path).await?;
    assert!(
        reopened.reserved_doc_ids().await?.contains(&doc_id),
        "the interrupted commit's reservation survives the restart"
    );
    let handle = reopened.commit_reserved(doc_id.clone(), &[]).await?;
    assert_eq!(
        handle.export().await,
        expected_bytes,
        "the finished commit must reproduce the staged bytes"
    );
    assert!(reopened.contains_sedimentree_id(doc_id.clone()).await?);
    assert!(
        !reopened.reserved_doc_ids().await?.contains(&doc_id),
        "the finished commit deletes the reservation row"
    );
    reopened_stop().await?;
    Ok(())
}

#[tokio::test]
async fn abandon_allocation_deletes_the_reservation_and_touches_nothing_else() -> Res<()> {
    let temp_root = tempdir()?;
    let owner = SyncRepoNode::boot(temp_root.path().join("owner"), 192, true).await?;

    let doc_id = owner.repo.allocate_id().await?;
    assert!(owner.repo.reserved_doc_ids().await?.contains(&doc_id));
    owner.repo.abandon_allocation(doc_id.clone()).await?;
    assert!(
        !owner.repo.reserved_doc_ids().await?.contains(&doc_id),
        "the abandon must drop the reservation"
    );
    // Idempotent: the second abandon finds no row and still succeeds.
    owner.repo.abandon_allocation(doc_id.clone()).await?;

    // An id that was never allocated abandons silently too.
    let never_allocated = DocumentId::new([0xEE; 32]);
    owner
        .repo
        .abandon_allocation(never_allocated.clone())
        .await?;

    // The abandoned id is finalizable by nobody: no reservation, no document.
    let mut phantom = automerge::Automerge::new();
    phantom
        .transact(|tx| tx.put(automerge::ROOT, "id", never_allocated.to_string()))
        .expect("failed creating phantom document");
    let error = owner
        .repo
        .commit_id(never_allocated, phantom, Vec::new(), &[])
        .await
        .expect_err("committing an abandoned (unallocated) id must fail");
    assert!(
        error.to_string().contains("no reservation"),
        "unexpected error: {error}"
    );
    owner.shutdown().await?;
    Ok(())
}

/// A crash between staging and committing is exactly what the reservation row
/// exists for: after a reopen, the re-run of `commit_id` with the staged
/// content reproduces the identical document, deletes the row and finishes.
#[tokio::test]
async fn commit_rerun_after_restart_reproduces_byte_identical_events() -> Res<()> {
    let temp_root = tempdir()?;
    let repo_path = temp_root.path().join("reserved-document-restart");
    let (repo, _part_store, stop) = _boot_disk_repo(repo_path.clone()).await?;
    let doc_id = repo.allocate_id().await?;
    let mut initial = automerge::Automerge::new();
    initial
        .transact(|tx| tx.put(automerge::ROOT, "id", doc_id.to_string()))
        .expect("failed creating staged initial document");
    let expected_bytes = initial.save();
    // Crash window: only the staged record exists (no keyhive document, no
    // sedimentree); the reservation row carries it.
    repo.keyhive
        .stage_reserved_doc(
            doc_id.clone(),
            expected_bytes.clone(),
            Vec::new(),
            &repo.keyhive_storage,
        )
        .await?;
    assert!(repo.reserved_doc_ids().await?.contains(&doc_id));
    assert!(!repo.contains_sedimentree_id(doc_id.clone()).await?);
    stop().await?;
    drop(repo);

    let (reopened, _part_store, reopened_stop) = _boot_disk_repo(repo_path).await?;
    let content = automerge::Automerge::load(&expected_bytes)?;
    let handle = reopened
        .commit_id(doc_id.clone(), content, Vec::new(), &[])
        .await?;
    assert!(reopened.contains_sedimentree_id(doc_id.clone()).await?);
    assert!(
        handle.export().await == expected_bytes,
        "the post-restart commit must reproduce the staged bytes exactly"
    );
    // A re-run over the now-committed id is the same idempotent no-op.
    let content = automerge::Automerge::load(&expected_bytes)?;
    let rerun = reopened
        .commit_id(doc_id.clone(), content, Vec::new(), &[])
        .await?;
    assert_eq!(
        rerun.export().await,
        handle.export().await,
        "the re-run must not change anything"
    );
    assert!(!reopened.reserved_doc_ids().await?.contains(&doc_id));
    reopened_stop().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_bidirectional_keyhive_sync_is_safe() -> Res<()> {
    let temp_root = tempdir()?;
    let owner = SyncRepoNode::boot(temp_root.path().join("owner"), 97, true).await?;
    let client = SyncRepoNode::boot(temp_root.path().join("client"), 98, false).await?;
    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;
    let (owner_sync, client_sync) = tokio::join!(
        owner_conn.sync_keyhive_with_peer(),
        client_conn.sync_keyhive_with_peer(),
    );
    owner_sync?;
    client_sync?;
    assert!(
        get_keyhive_agent(&owner.repo, client.peer_id())
            .await?
            .is_some()
    );
    assert!(
        get_keyhive_agent(&client.repo, owner.peer_id())
            .await?
            .is_some()
    );
    drop(owner_conn);
    drop(client_conn);
    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}
#[tokio::test]
async fn authorized_peer_reads_encrypted_doc_after_keyhive_change_notification_without_reboot()
-> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 95, true).await?;
    let client = SyncRepoNode::boot(client_path, 96, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;

    owner_conn.sync_keyhive_with_peer().await?;
    let client_agent = get_keyhive_agent(&owner.repo, client.peer_id())
        .await?
        .expect("client agent should be known after connection bootstrap");

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "seed"))
        .expect("failed seeding doc");
    let handle = owner.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();

    let (_access_registration, mut access_events) = client
        .repo
        .subscribe_domain_listener(BigRepoDomainFilter)
        .await?;
    owner
        .repo
        .grant_doc_access(
            doc_id.clone(),
            client_agent,
            keyhive_core::access::Access::Read,
        )
        .await?;

    wait_for_document_access_notification(
        &mut access_events,
        doc_id.clone(),
        client.peer_id(),
        BigRepoAccess::Read,
    )
    .await?;

    client_conn.sync_doc_with_peer(doc_id.clone()).await?;

    let client_doc = wait_for_doc_handle(&client.repo, doc_id.clone()).await;
    let title = client_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "seed");
    assert!(
        client
            .repo
            .doc_payload_heads(doc_id.clone())
            .await?
            .is_some(),
        "authorized client should have payload heads after RPC-triggered keyhive sync and doc sync"
    );

    let handle = client.repo.get_doc(&doc_id).await?.into_ready(doc_id)?;
    assert!(!handle.export().await.is_empty());

    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn client_keyhive_decrypts_postwrite_blob_after_edit_grant_sync() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 109, true).await?;
    let client = SyncRepoNode::boot(client_path.clone(), 110, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;

    owner_conn.sync_keyhive_with_peer().await?;
    let client_agent = get_keyhive_agent(&owner.repo, client.peer_id())
        .await?
        .expect("client agent should be known after connection bootstrap");

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "seed"))
        .expect("failed seeding doc");
    let handle = owner.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    let pregrant_head = handle
        .with_document_read(|doc| initial_content_heads(doc).map(|heads| heads.head.to_vec()))
        .await?;

    owner
        .repo
        .grant_doc_access(
            doc_id.clone(),
            client_agent,
            keyhive_core::access::Access::Edit,
        )
        .await?;

    owner_conn.sync_keyhive_with_peer().await?;

    handle
        .with_document(|doc| {
            doc.transact(|tx| {
                tx.put(automerge::ROOT, "body", "updated")
                    .expect("failed writing post-grant body");
                eyre::Ok(())
            })
            .expect("failed writing post-grant body");
        })
        .await?;
    let postwrite_head = handle
        .with_document_read(|doc| initial_content_heads(doc).map(|heads| heads.head.to_vec()))
        .await?;
    assert_ne!(
        postwrite_head, pregrant_head,
        "edit grant should allow a real automerge write to advance the owner head"
    );

    owner_conn.sync_keyhive_with_peer().await?;

    let stored_blobs = owner.repo.inspect_stored_doc_blobs(doc_id.clone()).await?;
    let postwrite_blob = stored_blobs
        .iter()
        .find_map(|raw| {
            let encrypted = decode_encrypted_blob(raw).ok()?;
            (encrypted.content_ref == postwrite_head).then_some(encrypted)
        })
        .expect("post-write blob should be stored under the new owner head");

    let client_kh_doc_id = keyhive_document_id_for_big_repo_doc(doc_id);
    let client_keyhive = client.repo.keyhive().clone_keyhive();
    let client_kh_doc = client_keyhive
        .get_document(client_kh_doc_id)
        .await
        .expect("client keyhive doc should exist after explicit sync");
    {
        let mut locked = client_kh_doc.lock().await;
        locked
            .try_decrypt_content_keyed(&postwrite_blob)
            .expect("client should decrypt the post-write blob after edit-grant sync");
    }

    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_writers_with_edit_access_converge_after_bidirectional_sync() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 108, true).await?;
    let client = SyncRepoNode::boot(client_path, 109, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;

    owner_conn.sync_keyhive_with_peer().await?;

    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after keyhive sync");

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| {
        tx.put(automerge::ROOT, "title", "base")
            .expect("failed seeding doc");
        eyre::Ok(())
    })
    .expect("failed creating doc");
    let handle = owner.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    owner
        .repo
        .grant_doc_access(
            doc_id.clone(),
            client_agent,
            keyhive_core::access::Access::Edit,
        )
        .await?;

    owner_conn.sync_keyhive_with_peer().await?;

    client_conn.sync_doc_with_peer(doc_id.clone()).await?;

    let owner_doc = owner
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&owner_doc, automerge::ActorId::from([108_u8; 16])).await?;
    set_doc_actor(&client_doc, automerge::ActorId::from([109_u8; 16])).await?;

    owner_doc
        .with_document(|doc| {
            doc.transact(|tx| {
                tx.put(automerge::ROOT, "owner_note", "one")
                    .expect("failed owner mutation");
                eyre::Ok(())
            })
            .expect("failed owner mutation");
        })
        .await?;
    client_doc
        .with_document(|doc| {
            doc.transact(|tx| {
                tx.put(automerge::ROOT, "client_note", "two")
                    .expect("failed client mutation");
                eyre::Ok(())
            })
            .expect("failed client mutation");
        })
        .await?;

    owner_conn.sync_keyhive_with_peer().await?;

    let (owner_sync, client_sync) = tokio::join!(
        owner_conn.sync_doc_with_peer(doc_id.clone()),
        client_conn.sync_doc_with_peer(doc_id.clone()),
    );
    owner_sync.expect("owner doc sync failed");
    client_sync.expect("client doc sync failed");

    let owner_doc = owner
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    let client_doc = client.repo.get_doc(&doc_id).await?.into_ready(doc_id)?;
    assert_eq!(
        owner_doc
            .with_document_read(|doc| get_str_at_root(doc, "title"))
            .await,
        "base"
    );
    assert_eq!(
        client_doc
            .with_document_read(|doc| get_str_at_root(doc, "title"))
            .await,
        "base"
    );
    assert_eq!(
        owner_doc
            .with_document_read(|doc| get_str_at_root(doc, "owner_note"))
            .await,
        "one"
    );
    assert_eq!(
        client_doc
            .with_document_read(|doc| get_str_at_root(doc, "owner_note"))
            .await,
        "one"
    );
    assert_eq!(
        owner_doc
            .with_document_read(|doc| get_str_at_root(doc, "client_note"))
            .await,
        "two"
    );
    assert_eq!(
        client_doc
            .with_document_read(|doc| get_str_at_root(doc, "client_note"))
            .await,
        "two"
    );

    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn granted_doc_requires_manual_sync_after_keyhive_notification() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 101, true).await?;
    let client = SyncRepoNode::boot(client_path, 102, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;

    owner_conn.sync_keyhive_with_peer().await?;

    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after initial keyhive sync");

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "pending"))
        .expect("failed seeding doc");
    let handle = owner.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    let missing_doc_id = DocumentId::new([0x42; 32]);

    let (_access_registration, mut access_events) = client
        .repo
        .subscribe_domain_listener(BigRepoDomainFilter)
        .await?;
    owner
        .repo
        .grant_doc_access(
            doc_id.clone(),
            client_agent,
            keyhive_core::access::Access::Read,
        )
        .await?;

    wait_for_document_access_notification(
        &mut access_events,
        doc_id.clone(),
        client.peer_id(),
        BigRepoAccess::Read,
    )
    .await?;

    // The grant is observable independently of payload discovery.
    assert!(
        client
            .repo
            .doc_payload_heads(doc_id.clone())
            .await?
            .is_none(),
        "doc should NOT have payload heads yet — no auto-sync has occurred"
    );

    // Since no automatic doc sync happens, the doc should be missing
    // (or pending materialization if the worker saw it but hasn't synced).
    match client.repo.get_doc(&doc_id).await? {
        DocLookup::Missing | DocLookup::PendingMaterialization => {}
        DocLookup::Ready(_) => {
            panic!("doc should not be materialized without explicit sync_doc_with_peer")
        }
    }

    client_conn.sync_doc_with_peer(doc_id.clone()).await?;

    assert!(
        matches!(
            client.repo.get_doc(&missing_doc_id).await?,
            DocLookup::Missing
        ),
        "missing docs should still be reported as missing"
    );
    // The sync receipt fences the document transfer, not the Keyhive epoch
    // that makes the transferred ciphertext readable: a grant can mint a
    // fresh CGKA epoch (and the checkpoint that bridges the pre-grant head)
    // that reaches this node on an independent Keyhive round. Materialization
    // is therefore eventually consistent after the explicit sync — wait for
    // the documented outcome rather than assuming the receipt orders both.
    let doc = wait_for_doc_handle(&client.repo, doc_id).await;
    let title = doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "pending");
    assert!(
        !doc.export().await.is_empty(),
        "granted client should export after doc sync"
    );

    owner.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn three_node_key_rotation_propagates_to_existing_reader() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let a_path = temp_root.path().join("a");
    let b_path = temp_root.path().join("b");
    let c_path = temp_root.path().join("c");
    let a = SyncRepoNode::boot(a_path, 201, true).await?;
    let b = SyncRepoNode::boot(b_path, 202, false).await?;
    let c = SyncRepoNode::boot(c_path, 203, false).await?;

    // Connect A↔B and A↔C.
    b.connect_to(&a).await?;
    a.wait_for_accepts(1).await;
    let a_b_conn = a.take_latest_accepted_connection().await;
    let b_a_conn = b.connection_to(&a).await;

    c.connect_to(&a).await?;
    a.wait_for_accepts(1).await;
    let a_c_conn = a.take_latest_accepted_connection().await;
    let c_a_conn = c.connection_to(&a).await;

    // Bootstrap keyhive for B and C with A.
    tracing::info!("THREE_NODE: before A↔B keyhive sync");
    a_b_conn.sync_keyhive_with_peer().await?;
    tracing::info!("THREE_NODE: A↔B sync done, before A↔C sync");
    a_c_conn.sync_keyhive_with_peer().await?;
    tracing::info!("THREE_NODE: both syncs done, looking up agents");

    let b_agent = get_keyhive_agent(&a.repo, b.peer_id())
        .await?
        .expect("B agent should be known after keyhive sync");
    let c_agent = get_keyhive_agent(&a.repo, c.peer_id())
        .await?
        .expect("C agent should be known after keyhive sync");

    // A creates a doc and grants B read access.
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "alpha"))
        .expect("failed seeding doc");
    let handle = a.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();

    let (_access_registration, mut access_events) = b
        .repo
        .subscribe_domain_listener(BigRepoDomainFilter)
        .await?;
    tracing::info!("THREE_NODE: granting B read access");
    a.repo
        .grant_doc_access(doc_id.clone(), b_agent, keyhive_core::access::Access::Read)
        .await?;

    tracing::info!("THREE_NODE: waiting for B's Keyhive access");
    wait_for_document_access_notification(
        &mut access_events,
        doc_id.clone(),
        b.peer_id(),
        BigRepoAccess::Read,
    )
    .await?;
    tracing::info!("THREE_NODE: B received Keyhive access, syncing doc");

    // B pulls the doc.
    b_a_conn.sync_doc_with_peer(doc_id.clone()).await?;
    tracing::info!("THREE_NODE: sync_doc_with_peer done, waiting for handle");
    let b_doc = wait_for_doc_handle(&b.repo, doc_id.clone()).await;
    tracing::info!("THREE_NODE: B got doc handle, reading title");
    let b_title = b_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    tracing::info!(?b_title, "THREE_NODE: B's doc title");
    assert_eq!(b_title, "alpha");

    // Now A grants C edit access — this rotates keys (CGKA op) and allows
    // C's later write to pass the storage access policy.
    a.repo
        .grant_doc_access(doc_id.clone(), c_agent, keyhive_core::access::Access::Edit)
        .await?;

    // Sync keyhive so C learns about the grant and B learns about the key
    // rotation (gossip propagates through the ephemeral notification path).
    a_c_conn.sync_keyhive_with_peer().await?;
    a_b_conn.sync_keyhive_with_peer().await?;

    // C pulls the doc.
    c_a_conn.sync_doc_with_peer(doc_id.clone()).await?;
    let c_title = loop {
        match c.repo.get_doc(&doc_id).await? {
            DocLookup::Ready(handle) => {
                let title = handle
                    .with_document_read(|doc| try_get_str_at_root(doc, "title"))
                    .await;
                if title.as_deref() == Some("alpha") {
                    break "alpha".to_owned();
                }
            }
            DocLookup::PendingMaterialization | DocLookup::Missing => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(c_title, "alpha");

    // A makes an edit.
    let a_handle = a.repo.get_doc(&doc_id).await?.into_ready(doc_id.clone())?;
    a_handle
        .with_document(|doc| {
            doc.transact(|tx| tx.put(automerge::ROOT, "title", "beta"))
                .expect("failed A edit");
        })
        .await?;

    // C makes an edit.
    let c_handle = c.repo.get_doc(&doc_id).await?.into_ready(doc_id.clone())?;
    c_handle
        .with_document(|doc| {
            doc.transact(|tx| tx.put(automerge::ROOT, "author", "carol"))
                .expect("failed C edit");
        })
        .await?;

    // A must pull C's local edit before B can obtain it from A.
    a_c_conn.sync_keyhive_with_peer().await?;
    a_c_conn.sync_doc_with_peer(doc_id.clone()).await?;
    loop {
        match a.repo.get_doc(&doc_id).await? {
            DocLookup::Ready(handle) => {
                let author = handle
                    .with_document_read(|doc| try_get_str_at_root(doc, "author"))
                    .await;
                if author.as_deref() == Some("carol") {
                    break;
                }
            }
            DocLookup::PendingMaterialization | DocLookup::Missing => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // B re-syncs keyhive and re-pulls — the key rotation from adding C means
    // B needs the new CGKA ops to decrypt A and C's edits. This proves the
    // gossip (ephemeral notification → keyhive sync) delivered the keys.
    b_a_conn.sync_keyhive_with_peer().await?;
    b_a_conn.sync_doc_with_peer(doc_id.clone()).await?;

    // B can now decrypt both edits.
    loop {
        match b.repo.get_doc(&doc_id).await? {
            DocLookup::Ready(handle) => {
                let title = handle
                    .with_document_read(|doc| try_get_str_at_root(doc, "title"))
                    .await;
                let author = handle
                    .with_document_read(|doc| try_get_str_at_root(doc, "author"))
                    .await;
                if title.as_deref() == Some("beta") && author.as_deref() == Some("carol") {
                    break;
                }
            }
            DocLookup::PendingMaterialization | DocLookup::Missing => {}
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    a.shutdown().await?;
    b.shutdown().await?;
    c.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn grant_doc_access_checkpoint_survives_reopen_and_sync() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let temp_root = tempdir()?;
    let owner_path = temp_root.path().join("owner");
    let client_path = temp_root.path().join("client");
    let owner = SyncRepoNode::boot(owner_path, 121, true).await?;
    let client = SyncRepoNode::boot(client_path.clone(), 122, false).await?;

    client.connect_to(&owner).await?;
    owner.wait_for_accepts(1).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;

    owner_conn.sync_keyhive_with_peer().await?;

    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after keyhive sync");

    let group = owner.repo.create_group_with_parents(vec![]).await?;
    owner
        .repo
        .add_member_to_group(
            client_agent.clone(),
            &group,
            keyhive_core::access::Access::Read,
        )
        .await?;

    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "pregrant"))
        .expect("failed seeding doc");
    let pregrant_head = initial_content_heads(&doc)?.head.to_vec();
    let handle = owner.repo.create_doc(doc).await?;
    let doc_id = handle.document_id();

    owner
        .repo
        .grant_doc_access(
            doc_id.clone(),
            group.clone(),
            keyhive_core::access::Access::Read,
        )
        .await?;

    owner_conn.sync_keyhive_with_peer().await?;

    client_conn.sync_doc_with_peer(doc_id.clone()).await?;
    let client_doc = wait_for_doc_handle(&client.repo, doc_id.clone()).await;
    let title = client_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "pregrant");

    let pregrant_historic_title = client_doc
        .with_document_read(|doc| {
            doc.get_at(automerge::ROOT, "title", &[change_hash(&pregrant_head)])
                .expect("failed reading pregrant title at head")
                .map(|(value, _)| match value {
                    automerge::Value::Scalar(scalar) => match scalar.as_ref() {
                        ScalarValue::Str(value) => value.to_string(),
                        _ => panic!("expected string scalar at pregrant head"),
                    },
                    _ => panic!("expected scalar value at pregrant head"),
                })
        })
        .await;
    assert_eq!(
        pregrant_historic_title.as_deref(),
        Some("pregrant"),
        "checkpoint grant should preserve pregrant content across sync"
    );

    let client_keyhive_storage = crate::keyhive_storage::BigRepoKeyhiveStorage::fs(
        client.repo.sqlite_store(),
        client_path.join("keyhive"),
    )
    .await?;
    let stored_events = subduction_keyhive::load_events::<Vec<u8>, _, future_form::Sendable>(
        &client_keyhive_storage,
    )
    .await?;
    let stored_cgka_ops = stored_events
        .iter()
        .filter(|(_, event)| {
            matches!(
                event,
                keyhive_core::event::static_event::StaticEvent::CgkaOperation(_)
            )
        })
        .count();
    assert!(
        stored_cgka_ops > 0,
        "client keyhive storage should contain synced CGKA ops before shutdown"
    );

    client.shutdown().await?;

    let client = SyncRepoNode::boot(client_path.clone(), 122, false).await?;
    client.connect_to(&owner).await?;
    owner.wait_for_accepts(2).await;
    let owner_conn = owner.take_latest_accepted_connection().await;
    let client_conn = client.connection_to(&owner).await;
    let owner_kh_peer_id =
        KeyhivePeerId::from_bytes(owner.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let grantee_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    owner_conn.sync_keyhive_with_peer().await?;
    let reopened_kh = client.repo.keyhive().clone_keyhive();
    let doc_id_bytes = doc_id.to_bytes32().expect(ERROR_IMPOSSIBLE);
    let reopened_kh_doc_id = keyhive_core::principal::document::id::DocumentId::from(
        keyhive_core::principal::identifier::Identifier::from(
            ed25519_dalek::VerifyingKey::from_bytes(&doc_id_bytes)
                .expect("doc id should remain a valid keyhive doc id"),
        ),
    );
    assert!(
        reopened_kh.get_document(reopened_kh_doc_id).await.is_some(),
        "reopened client should still know the granted keyhive document"
    );
    assert!(
        client
            .repo
            .keyhive()
            .get_agent_by_peer_id(&owner_kh_peer_id)
            .await?
            .is_some(),
        "reopened client should still know the owner agent after keyhive sync"
    );
    assert!(
        client
            .repo
            .keyhive()
            .get_agent_by_peer_id(&grantee_kh_peer_id)
            .await?
            .is_some(),
        "reopened client should still know its own agent after keyhive sync"
    );
    assert!(
        matches!(client.repo.get_doc(&doc_id).await?, DocLookup::Ready(_)),
        "reopened client should still be able to export the doc from storage before sync_doc"
    );
    // Reopened clients need their local big-sync membership restored explicitly;
    // that state is not persisted with the doc body itself.
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client_conn.sync_doc_with_peer(doc_id.clone()).await?;
    assert!(
        !client
            .big_sync_store
            .obj_parts(doc_id.clone())
            .await?
            .is_empty(),
        "reopened client should retain big_sync part registration for the doc"
    );
    assert!(
        client
            .repo
            .doc_payload_heads(doc_id.clone())
            .await?
            .is_some(),
        "sync_doc_with_peer should populate doc payload heads before materialization"
    );
    assert!(
        matches!(client.repo.get_doc(&doc_id).await?, DocLookup::Ready(_)),
        "reopened client should still be able to export the doc after sync_doc"
    );
    let reopened_doc = wait_for_doc_handle(&client.repo, doc_id).await;
    let reopened_title = reopened_doc
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(reopened_title, "pregrant");

    let reopened_historic_title = reopened_doc
        .with_document_read(|doc| {
            doc.get_at(automerge::ROOT, "title", &[change_hash(&pregrant_head)])
                .expect("failed reading pregrant title at head after reopen")
                .map(|(value, _)| match value {
                    automerge::Value::Scalar(scalar) => match scalar.as_ref() {
                        ScalarValue::Str(value) => value.to_string(),
                        _ => panic!("expected string scalar at pregrant head"),
                    },
                    _ => panic!("expected scalar value at pregrant head"),
                })
        })
        .await;
    assert_eq!(
        reopened_historic_title.as_deref(),
        Some("pregrant"),
        "checkpoint grant should survive reopen/sync"
    );

    client.shutdown().await?;
    owner.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn remote_change_and_head_notifications_survive_handle_reopen() -> Res<()> {
    let (repo, _part_store, stop) = boot_repo().await?;
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "seed"))
        .expect("failed seeding title");

    let handle = repo.create_doc(doc).await?;
    let doc_id = handle.document_id();
    drop(handle);
    let handle = repo.get_doc(&doc_id).await?.into_ready(doc_id.clone())?;

    let (_change_registration, mut change_rx) = repo
        .subscribe_change_listener(BigRepoChangeFilter {
            doc_id: Some(BigRepoDocIdFilter::new(doc_id.clone())),
            origin: Some(BigRepoOriginFilter::Remote),
            path: Vec::new(),
        })
        .await?;
    let (_head_registration, mut head_rx) = repo
        .change_manager
        .subscribe_head_listener(super::changes::HeadFilter {
            doc_id: Some(super::changes::DocIdFilter::new(doc_id.clone())),
        })
        .await?;

    handle
        .with_document_with_origin(
            |doc| {
                doc.transact(|tx| tx.put(automerge::ROOT, "title", "remote-after"))
                    .expect("failed mutating remote doc");
            },
            BigRepoChangeOrigin::Remote {
                peer_id: PeerKey::new([9_u8; 32]),
            },
        )
        .await?;

    let change_batch = recv_change_batch(&mut change_rx).await;
    assert!(matches!(
        change_batch.as_slice(),
        [BigRepoChangeNotification::DocChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Remote { .. },
            ..
        }] if *seen_doc_id == doc_id
    ));

    let head_batch: Vec<super::changes::BigRepoHeadNotification> =
        recv_head_batch(&mut head_rx).await;
    assert!(matches!(
        head_batch.as_slice(),
        [super::changes::BigRepoHeadNotification::SedimentreeHeadsChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Remote { .. },
            ..
        }] if *seen_doc_id == doc_id
    ));

    let title = repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id)?
        .with_document_read(|doc| get_str_at_root(doc, "title"))
        .await;
    assert_eq!(title, "remote-after");
    stop().await?;
    Ok(())
}

#[tokio::test]
async fn with_document_handles_concurrent_writers() -> Res<()> {
    let (repo, _part_store, stop) = boot_repo().await?;
    let handle = repo
        .create_doc({
            let mut d = automerge::Automerge::new();
            d.transact(|tx| {
                tx.put(automerge::ROOT, "_", "").unwrap();
                Ok::<_, automerge::AutomergeError>(())
            })
            .unwrap();
            d
        })
        .await?;
    let doc_id = handle.document_id();
    handle
        .with_document(|doc| {
            doc.transact(|tx| tx.put(automerge::ROOT, "count", 0))
                .expect("failed initializing count");
        })
        .await?;

    let writer_count = 8_u64;
    let increments_per_writer = 25_u64;
    let mut joins = Vec::new();
    for _ in 0..writer_count {
        let repo = Arc::clone(&repo);
        let doc_id = doc_id.clone();
        joins.push(tokio::spawn(async move {
            let handle = match repo.get_doc(&doc_id).await {
                Ok(DocLookup::Ready(handle)) => handle,
                Ok(DocLookup::PendingMaterialization) => {
                    panic!("doc should be ready for concurrent writers")
                }
                Ok(DocLookup::Missing) => panic!("doc should exist for concurrent writers"),
                Err(err) => panic!("failed finding doc: {err}"),
            };
            for _ in 0..increments_per_writer {
                handle
                    .with_document(|doc| {
                        doc.transact(|tx| {
                            let current = tx
                                .get(automerge::ROOT, "count")
                                .expect("failed reading count")
                                .map(|(value, _)| match value {
                                    automerge::Value::Scalar(scalar) => match scalar.as_ref() {
                                        ScalarValue::Int(value) => *value,
                                        _ => panic!("unexpected scalar for count"),
                                    },
                                    _ => panic!("unexpected value type for count"),
                                })
                                .unwrap_or(0);
                            tx.put(automerge::ROOT, "count", current + 1)
                        })
                        .expect("failed incrementing count");
                    })
                    .await
                    .expect("with_document failed");
            }
        }));
    }
    for join in joins {
        join.await.expect("writer task panicked");
    }

    let final_count = repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id)?
        .with_document_read(|doc| get_int_at_root(doc, "count"))
        .await;
    assert_eq!(final_count, (writer_count * increments_per_writer) as i64);
    stop().await?;
    Ok(())
}

const SYNC_DOC_ITEMS: usize = 32;
const SYNC_DOC_PAYLOAD_LEN: usize = 384;

#[derive(Clone, Copy, Debug)]
struct SyncMutation {
    item_idx: usize,
    note_key: &'static str,
    side_label: &'static str,
}

fn make_sync_doc_value(title: &str, item_count: usize, payload_len: usize) -> serde_json::Value {
    let payload = "v".repeat(payload_len.max(1));
    make_sync_doc_value_with_payload(title, item_count, &payload)
}

fn make_sync_doc_value_with_payload(
    title: &str,
    item_count: usize,
    payload: &str,
) -> serde_json::Value {
    serde_json::json!({
        "title": title,
        "items": (0..item_count)
            .map(|idx| serde_json::json!({
                "value": format!("{title}-{idx}-{payload}"),
                "note": ""
            }))
            .collect::<Vec<_>>(),
    })
}

fn apply_sync_mutation(doc: &mut serde_json::Value, mutation: SyncMutation, payload_len: usize) {
    let items = doc
        .get_mut("items")
        .and_then(serde_json::Value::as_array_mut)
        .expect("sync doc should contain an items array");
    let item = items
        .get_mut(mutation.item_idx)
        .and_then(serde_json::Value::as_object_mut)
        .expect("sync mutation item index should exist");
    item.insert(
        "note".into(),
        serde_json::Value::String(format!(
            "{}:{}:{}",
            mutation.side_label,
            mutation.note_key,
            "n".repeat(payload_len.max(1))
        )),
    );
}

fn sync_item_note(doc: &serde_json::Value, item_idx: usize) -> &str {
    doc.get("items")
        .and_then(serde_json::Value::as_array)
        .and_then(|items| items.get(item_idx))
        .and_then(serde_json::Value::as_object)
        .and_then(|item| item.get("note"))
        .and_then(serde_json::Value::as_str)
        .expect("sync doc item note should exist")
}

fn sync_note_snapshot(doc: &serde_json::Value, item_indices: &[usize]) -> Vec<(usize, String)> {
    item_indices
        .iter()
        .copied()
        .map(|item_idx| (item_idx, sync_item_note(doc, item_idx).to_string()))
        .collect()
}

fn apply_sync_mutation_in_place(
    doc: &mut automerge::Automerge,
    mutation: SyncMutation,
    payload_len: usize,
) {
    let note = format!(
        "{}:{}:{}",
        mutation.side_label,
        mutation.note_key,
        "n".repeat(payload_len.max(1))
    );
    let items_obj = doc
        .get(automerge::ROOT, "items")
        .expect("failed reading sync items list")
        .expect("sync doc should contain an items list")
        .1;
    let item_obj = doc
        .get(&items_obj, mutation.item_idx)
        .expect("failed reading sync item")
        .expect("sync mutation item index should exist")
        .1;
    doc.transact(|tx| {
        tx.put(&item_obj, "note", note.as_str())
            .expect("failed writing sync item note");
        eyre::Ok(())
    })
    .expect("failed applying sync mutation in place");
}

fn write_sync_doc_value(doc: &mut automerge::Automerge, value: &serde_json::Value) {
    let title = value
        .get("title")
        .and_then(serde_json::Value::as_str)
        .expect("sync doc should contain a title");
    let items = value
        .get("items")
        .and_then(serde_json::Value::as_array)
        .expect("sync doc should contain an items array");
    let has_placeholder = doc
        .get(automerge::ROOT, "_")
        .expect("failed reading sync placeholder")
        .is_some();
    doc.transact(|tx| {
        if has_placeholder {
            tx.delete(automerge::ROOT, "_")
                .expect("failed deleting sync placeholder");
        }
        tx.put(automerge::ROOT, "title", title)
            .expect("failed writing sync title");
        let items_obj = tx
            .put_object(automerge::ROOT, "items", automerge::ObjType::List)
            .expect("failed creating sync items list");
        for item in items.iter().rev() {
            let item_obj = tx
                .insert_object(&items_obj, 0, automerge::ObjType::Map)
                .expect("failed inserting sync item");
            let item_value = item
                .get("value")
                .and_then(serde_json::Value::as_str)
                .expect("sync item should contain a string value");
            let item_note = item
                .get("note")
                .and_then(serde_json::Value::as_str)
                .expect("sync item should contain a string note");
            tx.put(&item_obj, "value", item_value)
                .expect("failed writing sync item value");
            tx.put(&item_obj, "note", item_note)
                .expect("failed writing sync item note");
        }
        eyre::Ok(())
    })
    .expect("failed writing sync doc");
}

fn initial_content_heads(doc: &automerge::Automerge) -> Res<NonEmpty<[u8; 32]>> {
    NonEmpty::from_vec(doc.get_heads().into_iter().map(|head| head.0).collect())
        .ok_or_else(|| ferr!("automerge doc has no heads"))
}

fn change_hash(bytes: &[u8]) -> automerge::ChangeHash {
    automerge::ChangeHash(bytes.try_into().expect("expected 32-byte change hash"))
}

fn new_sync_doc(actor: automerge::ActorId, value: &serde_json::Value) -> automerge::Automerge {
    let mut doc = automerge::Automerge::new();
    doc.set_actor(actor);
    write_sync_doc_value(&mut doc, value);
    doc
}

fn sync_test_part() -> PartKey {
    PartKey(ByteKey::new([
        32, 12, 54, 54, 65, 112, 213, 43, 12, 54, 123, 123, 54, 23, 68, 12, //
        32, 12, 54, 54, 65, 112, 213, 43, 12, 54, 123, 123, 54, 23, 68, 12,
    ]))
}

fn sync_test_parts() -> Vec<PartKey> {
    vec![sync_test_part()]
}

fn sync_test_parts_multi() -> Vec<PartKey> {
    vec![sync_test_part(), PartKey(ByteKey::new([7; 32]))]
}

struct BigRepoSyncBackendContractHarness {
    backend: Arc<dyn SyncBackend>,
    store: Arc<dyn HostPartStore>,
}

#[async_trait::async_trait]
impl SyncBackendHarness for BigRepoSyncBackendContractHarness {
    fn backend(&self) -> &dyn SyncBackend {
        self.backend.as_ref()
    }

    fn store(&self) -> &dyn HostPartStore {
        self.store.as_ref()
    }
}

#[tracing::instrument(skip_all, fields(doc_id = %handle.document_id()))]
async fn read_json_doc(handle: &BigDocHandle) -> serde_json::Value {
    handle
        .with_document(|doc| {
            autosurgeon::hydrate::<_, ThroughJson<serde_json::Value>>(doc)
                .expect("failed hydrating sync doc")
                .0
        })
        .await
        .expect("sync doc should always hydrate as json")
}

#[tracing::instrument(skip_all, fields(doc_id = %handle.document_id()))]
async fn wait_for_json_doc(handle: &BigDocHandle, expected: &serde_json::Value) {
    loop {
        let actual = read_json_doc(handle).await;
        if actual == *expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_doc_handle(repo: &Arc<BigRepo>, doc_id: DocumentId) -> BigDocHandle {
    loop {
        match repo.get_doc(&doc_id).await.expect("doc lookup failed") {
            DocLookup::Ready(handle) => return handle,
            DocLookup::PendingMaterialization | DocLookup::Missing => {}
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn create_shared_sync_doc(
    owner: &SyncRepoNode,
    grantee: &SyncRepoNode,
    owner_conn: &BigRepoConnection,
    grantee_conn: &BigRepoConnection,
    value: &serde_json::Value,
    owner_actor: automerge::ActorId,
) -> Res<BigDocHandle> {
    owner_conn.sync_keyhive_with_peer().await?;

    let doc = new_sync_doc(owner_actor, value);
    let grantee_kh_peer_id =
        KeyhivePeerId::from_bytes(grantee.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let grantee_agent = owner
        .repo
        .keyhive()
        .get_agent_by_peer_id(&grantee_kh_peer_id)
        .await?
        .expect("grantee agent should be known after keyhive sync");
    let handle = owner
        .repo
        .create_doc_with_parents(doc, vec![grantee_agent.into()])
        .await?;

    owner_conn.sync_keyhive_with_peer().await?;
    grantee_conn.sync_keyhive_with_peer().await?;

    // Bootstrap the doc on the grantee so the fetch gate
    // (has_doc_worker || contains_sedimentree) passes for
    // subsequent sync scenarios.
    let doc_id = handle.document_id();
    // The store records the doc in seds_part_id() as soon as it holds the
    // sedimentree's content, which is what the bootstrap above makes true. A
    // grantee that restarted before that write happened holds no tree, so it
    // is the caller's job to restore it by writing the document again.
    // The delegations above reach each node's local Keyhive asynchronously
    // through its hub. Both the doc sync below and callers that write to the
    // document right after this helper would otherwise race their own
    // membership view: the sync is rejected as content whose author's edit
    // access is not visible yet, and the write as read-only. Fence the
    // reconciliation before doing either.
    owner.repo.wait_for_keyhive_reconciliation().await?;
    grantee.repo.wait_for_keyhive_reconciliation().await?;
    grantee_conn.sync_doc_with_peer(doc_id.clone()).await?;
    // The grant is announced to the grantee over an ephemeral Keyhive
    // notification, which is not admitted work: the reconciliation fence above
    // cannot see it. Wait until the grantee actually observes access, so
    // callers get a document they can both sync and write.
    let grantee_local = keyhive_core::principal::identifier::Identifier::from(
        ed25519_dalek::VerifyingKey::from_bytes(
            &grantee.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE),
        )
        .map_err(|_| crate::ferr!("grantee peer id is not a verifying key"))?,
    );
    let doc_ident = keyhive_core::principal::identifier::Identifier::from(
        ed25519_dalek::VerifyingKey::from_bytes(&doc_id.to_bytes32().expect(ERROR_IMPOSSIBLE))
            .map_err(|_| crate::ferr!("doc id is not a verifying key"))?,
    );
    while grantee
        .repo
        .keyhive()
        .agent_access_on(&grantee_local, doc_ident)
        .await
        .is_none()
    {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    Ok(handle)
}

#[derive(Clone, Debug)]
struct SubductionProtocolHandler {
    repo: Arc<BigRepo>,
    endpoint: iroh::Endpoint,
    track_accepts: bool,
    accept_count: Arc<AtomicUsize>,
    accept_notify: Arc<Notify>,
    accepted_connection: Arc<tokio::sync::Mutex<Option<BigRepoConnection>>>,
}

impl iroh::protocol::ProtocolHandler for SubductionProtocolHandler {
    async fn accept(
        &self,
        conn: iroh::endpoint::Connection,
    ) -> Result<(), iroh::protocol::AcceptError> {
        let connection = self
            .repo
            .accept_connection_iroh(conn, self.endpoint.clone(), None)
            .await
            .map_err(|err| iroh::protocol::AcceptError::from_boxed(err.into()))?;
        if self.track_accepts {
            *self.accepted_connection.lock().await = Some(connection.clone());
            self.accept_count.fetch_add(1, Ordering::SeqCst);
            self.accept_notify.notify_waiters();
        }
        Ok(())
    }
}

struct SyncRepoNode {
    #[expect(dead_code)] // kept alive by boot(); used for teardown diagnostics
    path: PathBuf,
    repo: Arc<BigRepo>,
    big_sync_store: SharedPartStore,
    big_sync_worker: big_sync::BigSyncWorkerHandle,
    connections: Arc<tokio::sync::Mutex<HashMap<PeerKey, BigRepoConnection>>>,
    stop_token: BigRepoStopToken,
    endpoint: iroh::Endpoint,
    router: iroh::protocol::Router,
    repo_rpc_stop: crate::rpc::BigRepoRpcStopToken,
    accept_count: Arc<AtomicUsize>,
    accept_notify: Arc<Notify>,
    accepted_connection: Arc<tokio::sync::Mutex<Option<BigRepoConnection>>>,
    big_sync_stop: big_sync::StopToken,
    /// The node's real big-sync responder, and the token that stops it. A peer in this process
    /// reaches it directly, so a call takes the same dispatch a socket would.
    big_sync_rpc: big_sync::rpc::BigSyncRpcHandle,
    big_sync_rpc_stop: big_sync::rpc::BigSyncRpcStopToken,
    sync_backend: Arc<BigRepoSyncBackend>,
}

impl SyncRepoNode {
    #[tracing::instrument(skip(path), fields(seed, accept_incoming))]
    async fn boot(path: PathBuf, seed: u8, accept_incoming: bool) -> Res<Self> {
        tracing::info!(path = %path.display(), "booting sync repo node");
        tokio::fs::create_dir_all(&path)
            .await
            .wrap_err_with(|| format!("failed creating sync repo path: {}", path.display()))?;
        let node_identity_seed = [seed; 32];
        let (repo, stop_token) = BigRepo::boot(Config {
            node_identity_seed,
            storage: disk_storage(&path).await?,
            scope_key: Arc::from("big-repo-sync-test"),
            hidden_parts: HashSet::new(),
            automerge_frontier_group_scope: Default::default(),
            causal_checkpoint_group_scope: Default::default(),
            group_part_group_scope: Default::default(),
            keyhive_change_notifs: true,
        })
        .await?;
        let shared_store = repo.shared_part_store();
        let (initial_worker, big_sync_stop) = big_sync::spawn_big_sync_worker_with_options(
            Arc::clone(&shared_store),
            HashMap::new(),
            "big-repo-sync-test",
            None,
            HARNESS_SYNC_MODE,
            Arc::from(BIG_SYNC_RPC_SCOPE),
        )?;
        let big_sync_host = Arc::new(big_sync::Ctx {
            store: shared_store,
            worker: initial_worker,
        });
        // The stress test part must exist before membership is written to it. It
        // must not be seeded with a synthetic object payload: every object in the
        // document scope has to be a document, which the frontier worker asserts
        // in test builds.
        big_sync_host
            .store
            .ensure_part(stress_support::test_part())
            .await?;
        big_sync_stop.stop().await?;

        let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .clear_ip_transports()
            .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))?
            .relay_mode(iroh::RelayMode::Disabled)
            .bind()
            .await
            .wrap_err("failed binding iroh endpoint")?;

        let sync_backend = Arc::new(
            BigRepoSyncBackend::boot(Arc::downgrade(&repo))
                .await
                .wrap_err("failed booting big repo sync backend")?,
        );
        let mut sync_backends = HashMap::new();
        sync_backends.insert(BigRepo::BACKEND_ID.into(), Arc::clone(&sync_backend) as _);
        // The node serves its own big-sync responder, so a peer's calls land on the production
        // dispatch without needing a socket. Built before the machine, so shutdown stops the
        // machine first.
        let (big_sync_rpc, big_sync_rpc_stop) =
            big_sync::rpc::spawn_big_sync_rpc(HashMap::from([(
                Arc::from(BIG_SYNC_RPC_SCOPE),
                Arc::clone(&big_sync_host.store),
            )]))
            .await?;
        let (big_sync_worker, big_sync_stop) = big_sync::spawn_big_sync_worker_with_options(
            Arc::clone(&big_sync_host.store),
            sync_backends,
            "big-repo-sync-test-main",
            None,
            HARNESS_SYNC_MODE,
            Arc::from(BIG_SYNC_RPC_SCOPE),
        )?;
        big_sync_worker
            .set_replay_hold_ms(HARNESS_REPLAY_HOLD_MS)
            .await?;

        let accept_count = Arc::new(AtomicUsize::new(0));
        let accept_notify = Arc::new(Notify::new());
        let accepted_connection = Arc::new(tokio::sync::Mutex::new(None));
        let (repo_rpc, repo_rpc_stop) = crate::rpc::spawn_repo_rpc(Arc::clone(&repo)).await?;
        let connections = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let router = iroh::protocol::Router::builder(endpoint.clone())
            .accept(
                subduction_iroh::ALPN,
                SubductionProtocolHandler {
                    repo: Arc::clone(&repo),
                    endpoint: endpoint.clone(),
                    track_accepts: accept_incoming,
                    accept_count: Arc::clone(&accept_count),
                    accept_notify: Arc::clone(&accept_notify),
                    accepted_connection: Arc::clone(&accepted_connection),
                },
            )
            .accept(crate::rpc::REPO_SYNC_ALPN, repo_rpc.protocol_handler())
            .spawn();

        tracing::info!(
            repo_peer_id = %repo.local_peer_id(),
            endpoint_id = %router.endpoint().addr().id,
            accept_incoming,
            "booted sync repo node"
        );

        Ok(Self {
            path,
            repo,
            big_sync_store: Arc::clone(&big_sync_host.store),
            big_sync_worker,
            connections,
            stop_token,
            big_sync_stop,
            big_sync_rpc,
            big_sync_rpc_stop,
            endpoint,
            router,
            repo_rpc_stop,
            accept_count,
            accept_notify,
            accepted_connection,
            sync_backend,
        })
    }

    fn peer_id(&self) -> PeerKey {
        self.repo.local_peer_id()
    }

    #[tracing::instrument(skip(self), fields(expected))]
    async fn wait_for_accepts(&self, expected: usize) {
        loop {
            if self.accept_count.load(Ordering::SeqCst) >= expected {
                break;
            }
            self.accept_notify.notified().await;
        }
    }

    /// Wait for an accepted connection on this node and take it.
    ///
    /// The peer's accept callback stores the connection asynchronously, so a
    /// caller that dials and then reads the slot immediately races it: the
    /// connection is not recorded yet and an `expect` here would panic. Wait
    /// for the callback instead of assuming the slot is already filled.
    async fn take_latest_accepted_connection(&self) -> BigRepoConnection {
        loop {
            let notified = self.accept_notify.notified();
            tokio::pin!(notified);
            // Register interest before checking the slot, so a store
            // landing between the check and the wait cannot be lost.
            notified.as_mut().enable();
            if let Some(connection) = self.accepted_connection.lock().await.take() {
                return connection;
            }
            notified.await;
        }
    }

    async fn connect_to(&self, remote: &SyncRepoNode) -> Res<()> {
        {
            let mut connections = self.connections.lock().await;
            if connections
                .get(&remote.peer_id())
                .is_some_and(|conn| !conn.is_closed())
            {
                return Ok(());
            }
            connections.remove(&remote.peer_id());
        }
        let conn = self
            .repo
            .open_connection_iroh(
                self.endpoint.clone(),
                remote.endpoint.addr(),
                remote.peer_id(),
                None,
            )
            .await?;
        // A part the scope does not hold answers as unknown, and a read is authorized per caller,
        // so the fixture states what the rest of the test assumes: these parts exist on both sides,
        // and each side may read the other's.
        for part in stress_support::test_parts() {
            for (store, reader) in [
                (Arc::clone(&remote.big_sync_store), self.peer_id()),
                (Arc::clone(&self.big_sync_store), remote.peer_id()),
            ] {
                store.ensure_part(part.clone()).await?;
                store
                    .add_part_member(part.clone(), reader, keyhive_core::access::Access::Read)
                    .await?;
            }
        }
        let parts = stress_support::test_parts()
            .into_iter()
            .map(|part_id| (part_id, BigRepo::BACKEND_ID.into()))
            .collect();
        self.big_sync_worker
            .set_peer(
                remote.peer_id(),
                Arc::new(remote.big_sync_rpc.in_memory_client(self.peer_id())),
                parts,
                HashMap::new(),
            )
            .await?;
        let parts = stress_support::test_parts()
            .into_iter()
            .map(|part_id| (part_id, BigRepo::BACKEND_ID.into()))
            .collect();
        remote
            .big_sync_worker
            .set_peer(
                self.peer_id(),
                Arc::new(self.big_sync_rpc.in_memory_client(remote.peer_id())),
                parts,
                HashMap::new(),
            )
            .await?;
        self.connections.lock().await.insert(remote.peer_id(), conn);
        Ok(())
    }

    async fn disconnect_from(&self, remote: &SyncRepoNode) -> Res<()> {
        let conn = self.connections.lock().await.remove(&remote.peer_id());
        if let Some(conn) = conn {
            conn.stop().await?;
        }
        self.big_sync_worker.remove_peer(remote.peer_id()).await?;
        remote.big_sync_worker.remove_peer(self.peer_id()).await?;
        Ok(())
    }

    async fn stop_big_sync_with(&self, remote: &SyncRepoNode) -> Res<()> {
        self.big_sync_worker.remove_peer(remote.peer_id()).await?;
        remote.big_sync_worker.remove_peer(self.peer_id()).await?;
        Ok(())
    }

    async fn connection_to(&self, remote: &SyncRepoNode) -> BigRepoConnection {
        self.connections
            .lock()
            .await
            .get(&remote.peer_id())
            .cloned()
            .expect("connection should exist")
    }

    #[tracing::instrument(skip(self))]
    async fn shutdown(self) -> Res<()> {
        tracing::info!(
            repo_peer_id = %self.repo.local_peer_id(),
            "shutting down sync repo node"
        );
        self.endpoint.close().await;
        self.stop_token.stop().await?;
        self.big_sync_stop.stop().await?;
        self.big_sync_rpc_stop.stop().await?;
        self.repo_rpc_stop.stop().await?;
        drop(self.router);
        Ok(())
    }
}

#[tracing::instrument(skip_all, fields(item_count, payload_len, ?local_mutation, ?remote_mutation))]
async fn run_sync_case(
    item_count: usize,
    payload_len: usize,
    local_mutation: Option<SyncMutation>,
    remote_mutation: Option<SyncMutation>,
    exit_after_put: bool,
) -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    tracing::info!("starting sync case");
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", item_count, payload_len);
    let mut client_expected_doc = expected_doc.clone();
    let mut server_expected_doc = expected_doc.clone();
    let mut base_doc = automerge::Automerge::new();
    write_sync_doc_value(&mut base_doc, &expected_doc);

    tracing::info!("booting server and client repos");
    let server = SyncRepoNode::boot(server_path, 51, true).await?;
    let client = SyncRepoNode::boot(client_path, 61, false).await?;

    tracing::info!("server creating minimal doc (content is added after grant)");
    let server_doc = {
        let mut d = automerge::Automerge::new();
        d.transact(|tx| {
            tx.put(automerge::ROOT, "_", "").unwrap();
            Ok::<_, automerge::AutomergeError>(())
        })
        .unwrap();
        server.repo.create_doc(d).await?
    };
    let doc_id = server_doc.document_id();

    if exit_after_put {
        tracing::info!("exiting sync case immediately after doc creation");
        server.shutdown().await?;
        client.shutdown().await?;
        return Ok(());
    }

    tracing::info!("connecting client to server");
    let client_conn = client
        .repo
        .open_connection_iroh(
            client.endpoint.clone(),
            server.endpoint.addr(),
            server.peer_id(),
            None,
        )
        .await?;
    server.wait_for_accepts(1).await;

    // Keyhive setup: contact cards + grant access
    let server_conn = server.take_latest_accepted_connection().await;
    client_conn.sync_keyhive_with_peer().await?;
    let client_kh_peer_id =
        KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
    let client_agent = server
        .repo
        .keyhive()
        .get_agent_by_peer_id(&client_kh_peer_id)
        .await?
        .expect("client agent should be known after keyhive sync");
    server
        .repo
        .grant_doc_access(
            doc_id.clone(),
            client_agent,
            keyhive_core::access::Access::Edit,
        )
        .await?;

    // Write actual content AFTER grant so the grant path only needs to
    // preserve future content keys.
    set_doc_actor(&server_doc, automerge::ActorId::from([51_u8; 16])).await?;
    server_doc
        .with_document(|doc| {
            write_sync_doc_value(doc, &make_sync_doc_value("base", item_count, payload_len));
        })
        .await?;

    if let Some(mutation) = remote_mutation {
        tracing::info!(?mutation, "applying remote mutation");
        server_doc
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, payload_len);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, payload_len);
        apply_sync_mutation(&mut server_expected_doc, mutation, payload_len);
    }

    // Sync the grant delegation + CGKA events before doc sync
    server_conn.sync_keyhive_with_peer().await?;

    // Client syncs doc from server (from empty tree)
    tracing::info!("client pulling doc from server");
    client_conn.sync_doc_with_peer(doc_id.clone()).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([61_u8; 16])).await?;

    if let Some(mutation) = local_mutation {
        tracing::info!(?mutation, "applying local mutation");
        client_doc
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, payload_len);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, payload_len);
        apply_sync_mutation(&mut client_expected_doc, mutation, payload_len);
    }

    if local_mutation.is_some() && remote_mutation.is_some() {
        tracing::info!(
            client_peer_id = %client_conn.peer_id(),
            server_peer_id = %server_conn.peer_id(),
            "running concurrent sync_doc_with_peer"
        );
        let (client_result, server_result) = tokio::join!(
            client_conn.sync_doc_with_peer(doc_id.clone()),
            server_conn.sync_doc_with_peer(doc_id.clone()),
        );
        let () = client_result?;
        let () = server_result?;

        drop(client_doc);
        drop(server_doc);

        let client_doc = client
            .repo
            .get_doc(&doc_id)
            .await?
            .into_ready(doc_id.clone())?;
        let server_doc = server.repo.get_doc(&doc_id).await?.into_ready(doc_id)?;
        let client_state = read_json_doc(&client_doc).await;
        let server_state = read_json_doc(&server_doc).await;
        tracing::info!(
            client_state = ?client_state,
            server_state = ?server_state,
            "post-sync diverged-head state"
        );
        tracing::info!(
            client_expected_notes = ?sync_note_snapshot(&client_expected_doc, &[5, 17]),
            server_expected_notes = ?sync_note_snapshot(&server_expected_doc, &[5, 17]),
            expected_notes = ?sync_note_snapshot(&expected_doc, &[5, 17]),
            client_state_notes = ?sync_note_snapshot(&client_state, &[5, 17]),
            server_state_notes = ?sync_note_snapshot(&server_state, &[5, 17]),
            "post-sync diverged-head note snapshot"
        );
        wait_for_json_doc(&client_doc, &expected_doc).await;
        wait_for_json_doc(&server_doc, &expected_doc).await;
    } else {
        if local_mutation.is_some() {
            client_conn.sync_keyhive_with_peer().await?;
            let () = server_conn.sync_doc_with_peer(doc_id).await?;
        }
        tracing::info!(
            peer_id = %client_conn.peer_id(),
            "verifying doc convergence"
        );
        wait_for_json_doc(&client_doc, &expected_doc).await;
        wait_for_json_doc(&server_doc, &expected_doc).await;
    }

    tracing::info!("closing client connection and shutting down repos");
    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tracing::instrument(
    skip_all,
    fields(item_count, payload_len, ?first_remote_mutation, ?second_local_mutation)
)]
async fn run_restart_reconnect_case(
    item_count: usize,
    payload_len: usize,
    first_remote_mutation: Option<SyncMutation>,
    second_local_mutation: Option<SyncMutation>,
) -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    tracing::info!("starting reconnect case");
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", item_count, payload_len);
    let server = SyncRepoNode::boot(server_path.clone(), 71, true).await?;
    let client = SyncRepoNode::boot(client_path, 81, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([71_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([81_u8; 16])).await?;
    client.disconnect_from(&server).await?;

    if let Some(mutation) = first_remote_mutation {
        tracing::info!(?mutation, "applying first remote mutation");
        server_doc
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, payload_len);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, payload_len);
    }

    tracing::info!("connecting client to server");
    let client_conn = client
        .repo
        .open_connection_iroh(
            client.endpoint.clone(),
            server.endpoint.addr(),
            server.peer_id(),
            None,
        )
        .await?;
    server.wait_for_accepts(1).await;

    tracing::info!("running initial sync before server shutdown");
    client_conn.sync_doc_with_peer(doc_id.clone()).await?;
    wait_for_json_doc(&client_doc, &expected_doc).await;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    tracing::info!("shutting down server while connection is still live");
    server.shutdown().await?;
    client_conn.stop().await?;

    tracing::info!("rebooting server from the same disk path");
    let server = SyncRepoNode::boot(server_path, 71, true).await?;
    let server_doc = server
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    if let Some(mutation) = second_local_mutation {
        tracing::info!(?mutation, "applying second local mutation after restart");
        client_doc
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, payload_len);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, payload_len);
    }

    tracing::info!("reconnecting after server restart");
    let client_conn = client
        .repo
        .open_connection_iroh(
            client.endpoint.clone(),
            server.endpoint.addr(),
            server.peer_id(),
            None,
        )
        .await?;
    server.wait_for_accepts(1).await;

    tracing::info!("running sync after restart");
    client_conn.sync_doc_with_peer(doc_id).await?;
    wait_for_json_doc(&client_doc, &expected_doc).await;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tracing::instrument(skip_all, fields(item_count, payload_len, ?remote_mutation))]
async fn run_remote_change_listener_without_live_handle_case(
    item_count: usize,
    payload_len: usize,
    remote_mutation: SyncMutation,
) -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    tracing::info!("starting remote listener without live handle case");
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", item_count, payload_len);

    let server = SyncRepoNode::boot(server_path, 91, true).await?;
    let client = SyncRepoNode::boot(client_path, 92, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([91_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([92_u8; 16])).await?;
    client.disconnect_from(&server).await?;

    let (_change_registration, mut change_rx) = server
        .repo
        .subscribe_change_listener(BigRepoChangeFilter {
            doc_id: Some(BigRepoDocIdFilter::new(doc_id.clone())),
            origin: Some(BigRepoOriginFilter::Remote),
            path: Vec::new(),
        })
        .await?;
    let (_head_registration, mut head_rx) = server
        .repo
        .change_manager
        .subscribe_head_listener(super::changes::HeadFilter {
            doc_id: Some(super::changes::DocIdFilter::new(doc_id.clone())),
        })
        .await?;

    drop(server_doc);
    tracing::info!("dropped the server doc handle before remote sync");

    client_doc
        .with_document(|doc| {
            apply_sync_mutation_in_place(doc, remote_mutation, payload_len);
        })
        .await?;
    apply_sync_mutation(&mut expected_doc, remote_mutation, payload_len);

    let client_conn = connect_sync_pair(&client, &server).await?;
    server.wait_for_accepts(1).await;
    let server_conn = server.take_latest_accepted_connection().await;

    server_conn.sync_keyhive_with_peer().await?;
    server_conn.sync_doc_with_peer(doc_id.clone()).await?;

    assert!(
        timeout(Duration::from_millis(250), change_rx.recv())
            .await
            .is_err(),
        "a document without a live handle must not emit materialized change notifications"
    );
    let head_batch: Vec<super::changes::BigRepoHeadNotification> =
        recv_head_batch(&mut head_rx).await;
    assert!(matches!(
        head_batch.as_slice(),
        [super::changes::BigRepoHeadNotification::ColdSedimentreeHeadsUpdated {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Remote { .. },
        }] if *seen_doc_id == doc_id
    ));

    let reopened = server.repo.get_doc(&doc_id).await?.into_ready(doc_id)?;
    wait_for_json_doc(&reopened, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

#[tracing::instrument(skip_all, fields(doc_id = %handle.document_id()))]
async fn set_doc_actor(handle: &BigDocHandle, actor: automerge::ActorId) -> Res<()> {
    handle
        .with_document(|doc| {
            doc.set_actor(actor);
        })
        .await?;
    Ok(())
}

#[tracing::instrument(skip_all, fields(doc_id = %doc_id, ?mutation))]
async fn apply_local_sync_mutation_and_assert_notifications(
    repo: &Arc<BigRepo>,
    stale_peer_conn: &BigRepoConnection,
    handle: &BigDocHandle,
    doc_id: DocumentId,
    mutation: SyncMutation,
    payload_len: usize,
) -> Res<()> {
    let (_change_registration, mut change_rx) = repo
        .subscribe_change_listener(BigRepoChangeFilter {
            doc_id: Some(BigRepoDocIdFilter::new(doc_id.clone())),
            origin: Some(BigRepoOriginFilter::Local),
            path: Vec::new(),
        })
        .await?;
    let (_head_registration, mut head_rx) = repo
        .change_manager
        .subscribe_head_listener(super::changes::HeadFilter {
            doc_id: Some(super::changes::DocIdFilter::new(doc_id.clone())),
        })
        .await?;

    handle
        .with_document(|doc| {
            apply_sync_mutation_in_place(doc, mutation, payload_len);
        })
        .await?;

    let change_batch = recv_change_batch(&mut change_rx).await;
    assert!(matches!(
        change_batch.as_slice(),
        [BigRepoChangeNotification::DocChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Local,
            ..
        }] if *seen_doc_id == doc_id
    ));

    let head_batch: Vec<super::changes::BigRepoHeadNotification> =
        recv_head_batch(&mut head_rx).await;
    assert!(matches!(
        head_batch.as_slice(),
        [super::changes::BigRepoHeadNotification::SedimentreeHeadsChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Local,
            ..
        }] if *seen_doc_id == doc_id
    ));

    stale_peer_conn.sync_keyhive_with_peer().await?;
    stale_peer_conn.sync_doc_with_peer(doc_id).await?;
    Ok(())
}

async fn connect_sync_pair(client: &SyncRepoNode, server: &SyncRepoNode) -> Res<BigRepoConnection> {
    // client.connect_to(server).await?;
    // Ok(client
    //     .connections
    //     .lock()
    //     .await
    //     .get(&server.peer_id())
    //     .cloned()
    //     .expect(ERROR_IMPOSSIBLE))
    let conn = client
        .repo
        .open_connection_iroh(
            client.endpoint.clone(),
            server.endpoint.addr(),
            server.peer_id(),
            None,
        )
        .await?;
    Ok(conn)
}

#[tracing::instrument(
    skip_all,
    fields(?local_mutation, ?remote_mutation, ?expected_deets, expect_client_doc)
)]
async fn run_sync_backend_case(
    local_mutation: Option<SyncMutation>,
    remote_mutation: Option<SyncMutation>,
    expected_deets: SyncCompletionDeets,
    expect_client_doc: bool,
    sync_part_hints: Vec<PartKey>,
    remote_payload_missing: bool,
) -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    tracing::info!("starting sync backend case");
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN);
    let mut base_doc = automerge::Automerge::new();
    write_sync_doc_value(&mut base_doc, &expected_doc);

    let server = SyncRepoNode::boot(server_path, 131, true).await?;
    let client = SyncRepoNode::boot(client_path, 132, false).await?;

    // Connect and exchange contact cards first
    client.connect_to(&server).await?;
    let client_conn = client
        .connections
        .lock()
        .await
        .get(&server.peer_id())
        .cloned()
        .expect("connection should exist after connect_to");
    client_conn.sync_keyhive_with_peer().await?;

    // Create a minimal doc to get a keyhive document ID. The content written
    // after the grant exercises the post-grant encryption path.
    let server_doc = {
        let mut d = automerge::Automerge::new();
        d.transact(|tx| {
            tx.put(automerge::ROOT, "_", "").unwrap();
            Ok::<_, automerge::AutomergeError>(())
        })
        .unwrap();
        server.repo.create_doc(d).await?
    };
    let doc_id = server_doc.document_id();
    set_doc_actor(&server_doc, automerge::ActorId::from([131_u8; 16])).await?;

    // Grant client access and sync keyhive to propagate the new
    // CGKA tree state. Any content written after this will use a
    // PCS key that includes the client's leaf.
    {
        let client_kh_peer_id =
            KeyhivePeerId::from_bytes(client.peer_id().to_bytes32().expect(ERROR_IMPOSSIBLE));
        let client_agent = server
            .repo
            .keyhive()
            .get_agent_by_peer_id(&client_kh_peer_id)
            .await?
            .expect("client agent should be known after keyhive sync");
        server
            .repo
            .grant_doc_access(
                doc_id.clone(),
                client_agent,
                keyhive_core::access::Access::Edit,
            )
            .await?;
    }
    client_conn.sync_keyhive_with_peer().await?;
    // Stop background big-sync in *both* directions before the document is
    // published, so the case's premise ("the client does not have this
    // object") cannot be invalidated by a notification-driven part or
    // document sync racing the explicit backend call below. The transport
    // connection stays up: the backend fetch under test is a runtime document
    // sync, which does not use the background object-sync routes.
    client.stop_big_sync_with(&server).await?;
    client.repo.wait_for_quiescence(None).await?;
    server.repo.wait_for_quiescence(None).await?;

    // Write the real content now that the client is a member.
    // The encrypt here produces a PCS key the client can derive.
    server_doc
        .with_document(|doc| {
            write_sync_doc_value(
                doc,
                &make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN),
            );
        })
        .await?;
    client_conn.sync_keyhive_with_peer().await?;

    // Register for sync
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;

    let client_doc = if expect_client_doc {
        // Bootstrap cases that exercise updates to an existing client document.
        // The added-member case intentionally leaves the document absent.
        client
            .big_sync_store
            .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
            .await?;
        client_conn.sync_doc_with_peer(doc_id.clone()).await?;
        let doc = client
            .repo
            .get_doc(&doc_id)
            .await?
            .into_ready(doc_id.clone())?;
        set_doc_actor(&doc, automerge::ActorId::from([132_u8; 16])).await?;
        Some(doc)
    } else {
        None
    };

    if let Some(mutation) = local_mutation {
        tracing::info!(?mutation, "applying local mutation");
        client_doc
            .as_ref()
            .expect("client doc should exist for local mutation")
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, SYNC_DOC_PAYLOAD_LEN);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, SYNC_DOC_PAYLOAD_LEN);
    }
    if let Some(mutation) = remote_mutation {
        tracing::info!(?mutation, "applying remote mutation");
        server_doc
            .with_document(|doc| {
                apply_sync_mutation_in_place(doc, mutation, SYNC_DOC_PAYLOAD_LEN);
            })
            .await?;
        apply_sync_mutation(&mut expected_doc, mutation, SYNC_DOC_PAYLOAD_LEN);
    }

    // Sync keyhive again after any encrypt-generating mutations
    client_conn.sync_keyhive_with_peer().await?;

    let backend = Arc::clone(&client.sync_backend);
    let local_payload = client.big_sync_store.obj_payload(doc_id.clone()).await?;
    let remote_payload = server.big_sync_store.obj_payload(doc_id.clone()).await?;
    // A prior subscription may deliver the remote mutation — or the whole
    // object — before this backend invocation: a subscribed part plus eager
    // replication means the client can fetch the document on its own. The
    // completion describes work performed by *this* invocation, so an object
    // that is already present (or already matches the peer) is correctly a
    // no-op.
    //
    // When the case models a missing peer payload *and* expects the object to
    // be absent locally, no payload comparison is possible; if eager
    // replication already delivered it, the backend's document-sync fallback
    // can only confirm convergence. Report that explicitly so a premise that
    // was won by the background route is visible instead of looking like a
    // wrong completion.
    let converged_before_call = local_payload == remote_payload
        || (remote_payload_missing && !expect_client_doc && local_payload.is_some());
    let expected_deets =
        if expected_deets == SyncCompletionDeets::ChangedObject && converged_before_call {
            if remote_payload_missing && !expect_client_doc && local_payload.is_some() {
                tracing::warn!(
                    doc_id = %doc_id,
                    ?local_payload,
                    ?remote_payload,
                    "object already present before the explicit fetch: expecting a no-op completion"
                );
            }
            SyncCompletionDeets::Noop
        } else {
            expected_deets
        };
    let expected_parts = {
        let base = if sync_part_hints.is_empty() {
            client.big_sync_store.obj_parts(doc_id.clone()).await?
        } else {
            sync_part_hints.clone()
        };
        // The store adds a document to `/seds` when it writes the tree's content, which is what
        // makes it a locally available sedimentree. Include it in expectations.
        let mut parts = base;
        if !parts.contains(&crate::seds_part_id()) {
            parts.push(crate::seds_part_id());
        }
        parts
    };
    let scenario = SyncBackendScenario {
        name: "big_repo_sync_backend_case",
        peer_id: server.peer_id(),
        obj_id: doc_id.clone(),
        initial_payload: local_payload.clone(),
        initial_parts: sync_part_hints.clone(),
        remote_payload: if remote_payload_missing {
            None
        } else {
            remote_payload.clone()
        },
        expected_outcome: SyncBackendOutcome::Completion(expected_deets.clone()),
        expected_parts,
    };
    let harness = BigRepoSyncBackendContractHarness {
        backend,
        store: Arc::clone(&client.big_sync_store),
    };
    contract::assert_sync_backend_case(&harness, &scenario).await?;

    if let Some(client_doc) = &client_doc {
        wait_for_json_doc(client_doc, &expected_doc).await;
    } else {
        let imported_client_doc = client.repo.get_doc(&doc_id).await?.into_ready(doc_id)?;
        wait_for_json_doc(&imported_client_doc, &expected_doc).await;
    }
    wait_for_json_doc(&server_doc, &expected_doc).await;

    client.disconnect_from(&server).await?;
    server.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

async fn run_sync_backend_changed_object_case(remote_mutation: Option<SyncMutation>) -> Res<()> {
    run_sync_backend_case(
        None,
        remote_mutation,
        SyncCompletionDeets::ChangedObject,
        false,
        sync_test_parts(),
        false,
    )
    .await
}

async fn run_sync_backend_remote_payload_missing_noop_case() -> Res<()> {
    run_sync_backend_case(
        None,
        None,
        SyncCompletionDeets::Noop,
        true,
        sync_test_parts(),
        true,
    )
    .await
}

async fn run_sync_backend_missing_local_and_remote_payload_case() -> Res<()> {
    run_sync_backend_case(
        None,
        None,
        SyncCompletionDeets::ChangedObject,
        false,
        sync_test_parts(),
        true,
    )
    .await
}

async fn run_sync_backend_remote_payload_missing_changed_case(
    sync_part_hints: Vec<PartKey>,
) -> Res<()> {
    run_sync_backend_case(
        None,
        Some(SyncMutation {
            item_idx: 29,
            note_key: "remote_missing",
            side_label: "remote",
        }),
        SyncCompletionDeets::ChangedObject,
        true,
        sync_part_hints,
        true,
    )
    .await
}

async fn run_sync_backend_put_doc_conflict_case() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    tracing::info!("starting sync backend put-doc-conflict case");
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN);

    let server = SyncRepoNode::boot(server_path, 131, true).await?;
    let client = SyncRepoNode::boot(client_path, 132, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([131_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([132_u8; 16])).await?;
    // Isolate the backend call under test before publishing the remote mutation.
    // Otherwise BigSync can legitimately win the race and make the explicit call a no-op.
    client.stop_big_sync_with(&server).await?;

    let remote_mutation = SyncMutation {
        item_idx: 21,
        note_key: "remote_conflict",
        side_label: "remote",
    };
    server_doc
        .with_document(|doc| {
            apply_sync_mutation_in_place(doc, remote_mutation, SYNC_DOC_PAYLOAD_LEN);
        })
        .await?;
    apply_sync_mutation(&mut expected_doc, remote_mutation, SYNC_DOC_PAYLOAD_LEN);

    client_conn.sync_keyhive_with_peer().await?;

    client
        .big_sync_store
        .remove_obj_from_part(doc_id.clone(), sync_test_part())
        .await?;

    let remote_payload = server.big_sync_store.obj_payload(doc_id.clone()).await?;
    let outcome = client
        .sync_backend
        .sync_obj(
            client_conn.peer_id(),
            doc_id.clone(),
            Vec::new(),
            remote_payload.clone(),
        )
        .await?;
    assert!(
        matches!(
            outcome,
            big_sync::SyncTaskRunOutcome::Completion(big_sync_core::SyncTaskCompletion {
                deets: SyncCompletionDeets::ChangedObject,
                ..
            })
        ),
        "unexpected sync outcome for put_doc_conflict_retries_sync_and_materializes_heads: {outcome:?}"
    );
    assert_eq!(
        client.big_sync_store.obj_payload(doc_id).await?,
        remote_payload,
        "unexpected payload after put_doc_conflict_retries_sync_and_materializes_heads"
    );

    wait_for_json_doc(&client_doc, &expected_doc).await;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    Ok(())
}

async fn wait_for_pair_full_sync(left: &SyncRepoNode, right: &SyncRepoNode) -> Res<()> {
    left.big_sync_worker
        .wait_for_full_sync([right.peer_id()], stress_support::test_parts())
        .await?;
    right
        .big_sync_worker
        .wait_for_full_sync([left.peer_id()], stress_support::test_parts())
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_returns_noop_when_heads_match() -> Res<()> {
    run_sync_backend_case(
        None,
        None,
        SyncCompletionDeets::Noop,
        true,
        sync_test_parts(),
        false,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_applies_remote_update() -> Res<()> {
    run_sync_backend_case(
        None,
        Some(SyncMutation {
            item_idx: 17,
            note_key: "remote_backend",
            side_label: "remote",
        }),
        SyncCompletionDeets::ChangedObject,
        true,
        sync_test_parts(),
        false,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_applies_remote_update_with_empty_part_hints() -> Res<()> {
    run_sync_backend_case(
        None,
        Some(SyncMutation {
            item_idx: 18,
            note_key: "remote_backend_empty",
            side_label: "remote",
        }),
        SyncCompletionDeets::ChangedObject,
        true,
        vec![],
        false,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_applies_remote_update_with_multiple_part_hints() -> Res<()> {
    run_sync_backend_case(
        None,
        Some(SyncMutation {
            item_idx: 19,
            note_key: "remote_backend_multi",
            side_label: "remote",
        }),
        SyncCompletionDeets::ChangedObject,
        true,
        sync_test_parts_multi(),
        false,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_returns_noop_when_remote_payload_is_missing() -> Res<()> {
    run_sync_backend_remote_payload_missing_noop_case().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_fetches_missing_doc_when_remote_payload_is_missing() -> Res<()> {
    run_sync_backend_missing_local_and_remote_payload_case().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_applies_remote_update_when_remote_payload_is_missing() -> Res<()> {
    run_sync_backend_remote_payload_missing_changed_case(sync_test_parts()).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_adds_missing_doc() -> Res<()> {
    run_sync_backend_changed_object_case(Some(SyncMutation {
        item_idx: 23,
        note_key: "added_member",
        side_label: "remote",
    }))
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn big_repo_sync_backend_recovers_from_put_doc_conflict() -> Res<()> {
    run_sync_backend_put_doc_conflict_case().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_both_diverged_loses_remote_change() -> Res<()> {
    run_sync_case(
        SYNC_DOC_ITEMS,
        SYNC_DOC_PAYLOAD_LEN,
        Some(SyncMutation {
            item_idx: 5,
            note_key: "local_note",
            side_label: "local",
        }),
        Some(SyncMutation {
            item_idx: 17,
            note_key: "remote_note",
            side_label: "remote",
        }),
        false,
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_survives_repo_restart_with_live_connection() -> Res<()> {
    run_restart_reconnect_case(
        SYNC_DOC_ITEMS,
        SYNC_DOC_PAYLOAD_LEN,
        Some(SyncMutation {
            item_idx: 7,
            note_key: "remote_note",
            side_label: "remote",
        }),
        Some(SyncMutation {
            item_idx: 3,
            note_key: "local_after_restart",
            side_label: "local",
        }),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_local_write_emits_notifications_while_connected() -> Res<()> {
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN);

    let server = SyncRepoNode::boot(server_path, 101, true).await?;
    let client = SyncRepoNode::boot(client_path, 102, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([101_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([102_u8; 16])).await?;

    apply_local_sync_mutation_and_assert_notifications(
        &client.repo,
        &server_conn,
        &client_doc,
        doc_id,
        SyncMutation {
            item_idx: 4,
            note_key: "local_connected",
            side_label: "local",
        },
        SYNC_DOC_PAYLOAD_LEN,
    )
    .await?;
    apply_sync_mutation(
        &mut expected_doc,
        SyncMutation {
            item_idx: 4,
            note_key: "local_connected",
            side_label: "local",
        },
        SYNC_DOC_PAYLOAD_LEN,
    );

    wait_for_json_doc(&client_doc, &expected_doc).await;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    eyre::Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_remote_change_notifies_without_live_handle() -> Res<()> {
    run_remote_change_listener_without_live_handle_case(
        SYNC_DOC_ITEMS,
        SYNC_DOC_PAYLOAD_LEN,
        SyncMutation {
            item_idx: 13,
            note_key: "remote_no_handle",
            side_label: "remote",
        },
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_remote_change_notifies_with_live_handle_and_listeners() -> Res<()> {
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN);

    let server = SyncRepoNode::boot(server_path, 111, true).await?;
    let client = SyncRepoNode::boot(client_path, 112, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([111_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([112_u8; 16])).await?;

    let (_change_registration, mut change_rx) = server
        .repo
        .subscribe_change_listener(BigRepoChangeFilter {
            doc_id: Some(BigRepoDocIdFilter::new(doc_id.clone())),
            origin: Some(BigRepoOriginFilter::Remote),
            path: Vec::new(),
        })
        .await?;
    let (_head_registration, mut head_rx) = server
        .repo
        .change_manager
        .subscribe_head_listener(super::changes::HeadFilter {
            doc_id: Some(super::changes::DocIdFilter::new(doc_id.clone())),
        })
        .await?;

    client_doc
        .with_document(|doc| {
            apply_sync_mutation_in_place(
                doc,
                SyncMutation {
                    item_idx: 7,
                    note_key: "remote_with_handle",
                    side_label: "remote",
                },
                SYNC_DOC_PAYLOAD_LEN,
            );
        })
        .await?;
    apply_sync_mutation(
        &mut expected_doc,
        SyncMutation {
            item_idx: 7,
            note_key: "remote_with_handle",
            side_label: "remote",
        },
        SYNC_DOC_PAYLOAD_LEN,
    );

    server_conn.sync_keyhive_with_peer().await?;
    server_conn.sync_doc_with_peer(doc_id.clone()).await?;

    let change_batch = recv_change_batch(&mut change_rx).await;
    assert!(matches!(
        change_batch.as_slice(),
        [BigRepoChangeNotification::DocChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Remote { .. },
            ..
        }] if *seen_doc_id == doc_id
    ));

    let head_batch: Vec<super::changes::BigRepoHeadNotification> =
        recv_head_batch(&mut head_rx).await;
    assert!(matches!(
        head_batch.as_slice(),
        [super::changes::BigRepoHeadNotification::SedimentreeHeadsChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Remote { .. },
            ..
        }] if *seen_doc_id == doc_id
    ));

    wait_for_json_doc(&server_doc, &expected_doc).await;
    wait_for_json_doc(&client_doc, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    eyre::Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_with_peer_local_change_without_change_listener_only_emits_heads() -> Res<()> {
    let temp_root = tempdir()?;
    let server_path = temp_root.path().join("server");
    let client_path = temp_root.path().join("client");

    let mut expected_doc = make_sync_doc_value("base", SYNC_DOC_ITEMS, SYNC_DOC_PAYLOAD_LEN);

    let server = SyncRepoNode::boot(server_path, 121, true).await?;
    let client = SyncRepoNode::boot(client_path, 122, false).await?;
    client.connect_to(&server).await?;
    let client_conn = client.connection_to(&server).await;
    let server_conn = server.take_latest_accepted_connection().await;
    let server_doc = create_shared_sync_doc(
        &server,
        &client,
        &server_conn,
        &client_conn,
        &expected_doc,
        automerge::ActorId::from([121_u8; 16]),
    )
    .await?;
    let doc_id = server_doc.document_id();

    // Pre-sync so client has the doc under the same ID
    server
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    client
        .big_sync_store
        .add_obj_to_parts(doc_id.clone(), stress_support::test_parts())
        .await?;
    wait_for_pair_full_sync(&server, &client).await?;
    let client_doc = client
        .repo
        .get_doc(&doc_id)
        .await?
        .into_ready(doc_id.clone())?;
    set_doc_actor(&client_doc, automerge::ActorId::from([122_u8; 16])).await?;

    let (_head_registration, mut head_rx) = client
        .repo
        .change_manager
        .subscribe_head_listener(super::changes::HeadFilter {
            doc_id: Some(super::changes::DocIdFilter::new(doc_id.clone())),
        })
        .await?;
    assert!(
        !client
            .repo
            .change_manager
            .has_change_listener_interest(doc_id.clone(), &BigRepoChangeOrigin::Local),
        "no change listeners should be interested before mutation"
    );

    client_doc
        .with_document(|doc| {
            apply_sync_mutation_in_place(
                doc,
                SyncMutation {
                    item_idx: 2,
                    note_key: "heads_only",
                    side_label: "local",
                },
                SYNC_DOC_PAYLOAD_LEN,
            );
        })
        .await?;
    apply_sync_mutation(
        &mut expected_doc,
        SyncMutation {
            item_idx: 2,
            note_key: "heads_only",
            side_label: "local",
        },
        SYNC_DOC_PAYLOAD_LEN,
    );

    let head_batch: Vec<super::changes::BigRepoHeadNotification> =
        recv_head_batch(&mut head_rx).await;
    assert!(matches!(
        head_batch.as_slice(),
        [super::changes::BigRepoHeadNotification::SedimentreeHeadsChanged {
            doc_id: seen_doc_id,
            origin: BigRepoChangeOrigin::Local,
            ..
        }] if *seen_doc_id == doc_id
    ));

    server_conn.sync_keyhive_with_peer().await?;
    server_conn.sync_doc_with_peer(doc_id).await?;

    wait_for_json_doc(&client_doc, &expected_doc).await;
    wait_for_json_doc(&server_doc, &expected_doc).await;

    client_conn.stop().await?;
    server.shutdown().await?;
    client.shutdown().await?;
    eyre::Ok(())
}

/// A document governed by a group makes the keyhive's `Arc` graph cyclic (the
/// group's shared delegation store holds the delegation naming the group as its
/// delegate), so keyhive state outlives the repo. Stopping the repo must still
/// release its database, and with it an ephemeral database's temp directory.
#[tokio::test]
async fn stop_releases_the_database_despite_the_keyhive_reference_cycle() -> Res<()> {
    let sqlite_runtime = Arc::new(sqlite_rs::SqliteRuntime::new(Default::default()));
    let (repo, stop) = BigRepo::boot(Config {
        node_identity_seed: [7_u8; 32],
        storage: Storage::memory(&sqlite_runtime).unwrap(),
        scope_key: Arc::from("big-repo-test"),
        hidden_parts: HashSet::new(),
        automerge_frontier_group_scope: Default::default(),
        causal_checkpoint_group_scope: Default::default(),
        group_part_group_scope: Default::default(),
        keyhive_change_notifs: true,
    })
    .await?;
    let group = repo.create_group_with_parents(vec![]).await?;
    let mut doc = automerge::Automerge::new();
    doc.transact(|tx| tx.put(automerge::ROOT, "title", "governed"))
        .expect("failed seeding doc");
    let handle = repo
        .create_doc_with_parents(doc, vec![group.clone().into()])
        .await?;
    assert_eq!(sqlite_runtime.live_database_count(), 1);
    drop((handle, group));
    stop.stop().await?;
    drop(repo);
    // Statements cancelled by the stop still finish on the sqlite workers and
    // own a database handle until they do.
    sqlite_runtime.drain_workers().await;
    assert_eq!(
        sqlite_runtime.live_database_count(),
        0,
        "the stopped repo's database is still held by leaked keyhive state"
    );
    Ok(())
}

/// Two repos may share one database when their scope keys differ: every durable cursor (the
/// keyhive admission consumers' walker progress and retention registrations included) is keyed
/// by scope. The second repo boots after the first has admitted keyhive events, so a cursor
/// shared between them would stand ahead of the second repo's own empty admission log and its
/// consumers would fail replaying.
#[tokio::test]
async fn repos_with_distinct_scope_keys_share_a_database() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[])?;
    let mut repos = Vec::new();
    for (seed, scope_key) in [(1_u8, "first"), (2, "second")] {
        let (repo, stop) = BigRepo::boot(Config {
            node_identity_seed: [seed; 32],
            storage: Storage {
                sql: sql.clone(),
                keyhive: KeyhiveStorage::Memory,
            },
            scope_key: Arc::from(scope_key),
            hidden_parts: HashSet::new(),
            automerge_frontier_group_scope: Default::default(),
            causal_checkpoint_group_scope: Default::default(),
            group_part_group_scope: Default::default(),
            keyhive_change_notifs: true,
        })
        .await?;
        let group = repo.create_group_with_parents(vec![]).await?;
        let mut doc = automerge::Automerge::new();
        doc.transact(|tx| tx.put(automerge::ROOT, "title", "shared database"))
            .expect("failed seeding doc");
        let handle = repo
            .create_doc_with_parents(doc, vec![group.clone().into()])
            .await?;
        repo.wait_for_quiescence(None).await?;
        drop((handle, group));
        repos.push((repo, stop));
    }
    for (repo, stop) in repos {
        drop(repo);
        stop.stop().await?;
    }
    drop(sql);
    runtime.drain_workers().await;
    assert_eq!(runtime.live_database_count(), 0);
    Ok(())
}
