use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet::SchemaRegistration;
use big_cabinet::SchemaRegistrationGroup;
use big_cabinet::index::DatumMembership;
use big_cabinet::index::DatumRoute;
use big_cabinet::index::DatumSetQuery;
use big_cabinet::index::DatumSetStore;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteReceipt;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStore;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use serde_json::Value;
use serde_json::json;

use super::*;

mod anchoring;
mod blob_caps;
mod blobs;
mod boot;
mod cartridges;
mod costs;
mod dispatch;
mod dispatch_nodules;
mod harness;
mod invites;
mod ladder;
mod listeners;
mod listeners_nodules;
mod many_nodes;
mod micros;
mod network;
mod nodule_wasm;
mod peers;
mod realms;
mod relay;
mod stress;

// `blobs/` and `blob_discovery/` are the blobs lane's; `blob_caps` holds the handful of blobs
// handles the other suites mint.

const NOTE: &str = "org.example.note";

fn key() -> DatumKey {
    format!("{NOTE}/main").parse().unwrap()
}

fn schemas() -> Arc<SchemaRepo> {
    Arc::new(
        SchemaRepo::open([SchemaRegistrationGroup::new(
            None,
            [SchemaRegistration::new(
                NOTE,
                json!({
                    "lexicon": 1,
                    "id": NOTE,
                    "defs": {"main": {"type": "record", "key": "tid", "record": {
                        "type": "object",
                        "required": ["value"],
                        "properties": {"value": {"type": "string"}}
                    }}}
                }),
            )],
            Vec::new(),
        )])
        .unwrap(),
    )
}

async fn secrets() -> Arc<SecretStore> {
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    Arc::new(SecretStore::boot_with_store(keyring).await.unwrap())
}

fn config(secrets: Arc<SecretStore>, sql: Database) -> Config {
    Config {
        identity_seed: [47; 32],
        hive: Default::default(),
        sql,
        schemas: schemas(),
        secrets,
        index_concurrency: NonZeroUsize::new(2).unwrap(),
        blob_storage: big_blobs_native::memory().unwrap(),
        listeners: Default::default(),
        peers: None,
        allow_slot_takeover: false,
        allow_host_loopback: false,
        upload_hold_grace: None,
    }
}

/// A docs handle bound to the drawers actor. Only a call that reaches the docs service
/// directly, with no credential, may present it: through dispatch the presenter is the caller,
/// and a handle bound to another actor is refused (ADR 037 §2). Use [`operator_capability`] there.
async fn capability(node: &BigNode, scope: DocScope) -> CapId {
    mint_capability(
        node,
        Authorization::identity(node.core.drawers_actor.capability),
        scope,
    )
    .await
}

/// A docs handle bound to the operator, for calls that present the operator's credential.
async fn operator_capability(node: &BigNode, scope: DocScope) -> CapId {
    mint_capability(
        node,
        Authorization::identity(node.core.authority.root),
        scope,
    )
    .await
}

async fn mint_capability(node: &BigNode, minter: Authorization, scope: DocScope) -> CapId {
    try_mint_capability(node, minter, scope).await.unwrap()
}

/// [`mint_capability`], or the refusal: a handle over a document the node does not stand in yet is
/// refused at mint, not at the read.
async fn try_mint_capability(
    node: &BigNode,
    minter: Authorization,
    scope: DocScope,
) -> Result<CapId, service_utils_rs::ClientError<big_cabinet_core::doc::DocsError>> {
    node.core
        .docs
        .client
        .call_with(
            RequestContext::root(),
            minter.metadata(),
            MintDocCapability {
                capability: None,
                scope,
                rights: Rights::USE,
                subject: None,
            },
        )
        .await
        .map(|minted| minted.capability_id)
}

/// The placement of a document the node creates for itself: its default drawer, which the drawer
/// host creates on first use.
async fn placement(node: &BigNode) -> String {
    format!(
        "drawer {}",
        node.core
            .drawers
            .node_default_drawer()
            .await
            .unwrap()
            .drawer
    )
}

/// The node's default drawer as the docs service names it in a scope or a placement.
async fn default_drawer(node: &BigNode) -> DocId {
    DocId::new(
        node.core
            .drawers
            .node_default_drawer()
            .await
            .unwrap()
            .drawer
            .node()
            .0,
    )
}

/// The drawer the node keeps its cartridges and its configuration in, as [`default_drawer`] names one.
async fn system_drawer(node: &BigNode) -> DocId {
    let drawer = node.core.drawers.node_system_drawer().await.unwrap().drawer;
    DocId::new(drawer.node().0)
}

/// The operator's credential, which the node presents on calls made as the operator.
fn operator(node: &BigNode) -> Authorization {
    Authorization::identity(node.core.authority.root)
}

async fn create(node: &BigNode, command: &str, value: Value) -> WriteReceipt {
    create_at(node, placement(node).await, command, value).await
}

async fn create_at(node: &BigNode, placement: String, command: &str, value: Value) -> WriteReceipt {
    let capability = capability(
        node,
        DocScope {
            create: BTreeSet::from([placement.clone()]),
            ..DocScope::default()
        },
    )
    .await;
    node.core
        .docs
        .client
        .call(
            RequestContext::root(),
            CreateDoc {
                capability,
                command: CommandId::try_from(command.to_owned()).unwrap(),
                placement,
                datums: BTreeMap::from([(key(), value)]),
            },
        )
        .await
        .unwrap()
}

async fn read(node: &BigNode, document: &DocId) -> DatumsRead {
    let capability = capability(
        node,
        DocScope {
            read: DocScope::read_all([document.clone()]),
            ..DocScope::default()
        },
    )
    .await;
    node.core
        .docs
        .client
        .call(
            RequestContext::root(),
            ReadDatums {
                capability,
                doc_id: document.clone(),
                at: At::Current,
                datums: Some(BTreeSet::from([key()])),
                optimistic: false,
            },
        )
        .await
        .unwrap()
}

async fn indexed(node: &BigNode, receipt: &WriteReceipt) {
    let route = DatumRoute {
        doc_id: receipt.doc_id.clone(),
        datum_key: key(),
    };
    let mut reader = node
        .core
        .indexes
        .datum_set
        .open(route.datum_key.tag().clone(), 0)
        .await
        .unwrap();
    loop {
        let RevisionRead::Entries { entries, .. } =
            reader.next(RevisionReadLimits::default()).await.unwrap()
        else {
            continue;
        };
        if entries.into_iter().any(|entry| {
            entry.key == route
                && matches!(
                    entry.value,
                    Some(DatumMembership::Present { doc_heads, .. }) if doc_heads == receipt.heads
                )
        }) {
            break;
        }
    }
    let records = node
        .core
        .indexes
        .datum_set
        .query(DatumSetQuery::Route(route))
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].doc_heads, receipt.heads);
}

async fn shutdown(node: BigNode, stop: StopToken) {
    let hive = Arc::downgrade(&node.core.hive);
    let docs = Arc::downgrade(&node.core.docs.host);
    let drawers = Arc::downgrade(&node.core.drawers.host);
    let nodules = Arc::downgrade(&node.core.nodules.host);
    let cartridges = Arc::downgrade(&node.core.cartridges.host);
    let authority = Arc::downgrade(&node.core.authority.host);
    let authority_service = Arc::downgrade(&node.core.authority.service);
    let indexes = Arc::clone(&node.core.indexes);
    // One live task: `datum_set` is the sole index worker (ADR 024 folds the
    // datum_ref edge projection into it; `datum_ref` is a read surface only).
    assert_eq!(indexes.live_tasks(), 1);
    drop(node);
    stop.stop().await.unwrap();
    assert_eq!(indexes.live_tasks(), 0);
    drop(indexes);
    assert!(nodules.upgrade().is_none());
    assert!(cartridges.upgrade().is_none());
    assert!(docs.upgrade().is_none());
    assert!(drawers.upgrade().is_none());
    assert!(hive.upgrade().is_none());
    assert!(authority.upgrade().is_none());
    assert!(authority_service.upgrade().is_none());
}

#[tokio::test]
async fn memory_boot_owns_and_joins_every_component() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(Arc::clone(&secrets), sql.clone()))
        .await
        .unwrap();
    let value = json!({"$type": NOTE, "value": "memory"});
    let receipt = create(&node, "memory-note", value.clone()).await;
    let read = read(&node, &receipt.doc_id).await;
    assert!(
        matches!(&read.datums[&key()], DatumRead::Accepted { value: accepted, .. } if *accepted == value)
    );
    indexed(&node, &receipt).await;
    shutdown(node, stop).await;
    drop(sql);
}

/// A node config over the on-disk layout under `directory`. The database records the blob pairs of
/// the core cartridge's handler artifact, so the blob store they point into has to outlive the node
/// as well, as it does in production.
async fn disk_config(secrets: &Arc<SecretStore>, sql: &Database, directory: &Path) -> Config {
    let mut config = config(Arc::clone(secrets), sql.clone());
    config.blob_storage = big_blobs_native::filesystem(directory.join("blobs"))
        .await
        .unwrap();
    config
}

#[tokio::test]
async fn disk_reopen_recovers_identity_drawers_documents_commands_and_index_cursor() {
    let directory = tempfile::tempdir().unwrap();
    let sql_path = directory.path().join("cabinet.sqlite");
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let secrets = secrets().await;
    let sql = runtime.database(&sql_path, &[], "_sqlite_rs_migrations");
    let (node, stop) = BigNode::boot(disk_config(&secrets, &sql, directory.path()).await)
        .await
        .unwrap();
    let identity = (
        node.core.node_id.clone(),
        node.core.authority.node_issuer.clone(),
        node.core.docs_actor.actor.actor_id,
        node.core.docs_actor.actor.public_key.clone(),
        node.core.drawers_actor.actor.actor_id,
        node.core.drawers_actor.actor.public_key.clone(),
        node.core.docs_namespace.namespace_id,
        node.core.drawers_namespace.namespace_id,
    );
    let default_drawer = node.core.drawers.node_default_drawer().await.unwrap();
    let value = json!({"$type": NOTE, "value": "persisted"});
    let receipt = create(&node, "persistent-note", value.clone()).await;
    let before = read(&node, &receipt.doc_id).await;
    assert!(
        matches!(&before.datums[&key()], DatumRead::Accepted { value: accepted, .. } if *accepted == value)
    );
    indexed(&node, &receipt).await;
    let index = Arc::clone(&node.core.indexes.datum_set);
    shutdown(node, stop).await;
    let cursor = index.source_revision().await.unwrap();
    let output_revision = index.latest_revision().await.unwrap();
    assert!(cursor > 0);
    assert!(output_revision > 0);
    let records = index
        .query(DatumSetQuery::Doc(receipt.doc_id.clone()))
        .await
        .unwrap();
    assert!(!records.is_empty());
    drop(index);
    drop(sql);
    drop(runtime);

    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.database(&sql_path, &[], "_sqlite_rs_migrations");
    let persisted = DatumSetStore::new(sql.clone(), schemas()).await.unwrap();
    assert_eq!(persisted.source_revision().await.unwrap(), cursor);
    assert_eq!(persisted.latest_revision().await.unwrap(), output_revision);
    assert_eq!(
        persisted
            .query(DatumSetQuery::Doc(receipt.doc_id.clone()))
            .await
            .unwrap(),
        records
    );
    drop(persisted);
    let (node, stop) = BigNode::boot(disk_config(&secrets, &sql, directory.path()).await)
        .await
        .unwrap();
    assert_eq!(
        (
            node.core.node_id.clone(),
            node.core.authority.node_issuer.clone(),
            node.core.docs_actor.actor.actor_id,
            node.core.docs_actor.actor.public_key.clone(),
            node.core.drawers_actor.actor.actor_id,
            node.core.drawers_actor.actor.public_key.clone(),
            node.core.docs_namespace.namespace_id,
            node.core.drawers_namespace.namespace_id,
        ),
        identity,
    );
    assert_eq!(
        node.core.drawers.node_default_drawer().await.unwrap(),
        default_drawer
    );
    assert_eq!(read(&node, &receipt.doc_id).await, before);
    assert_eq!(create(&node, "persistent-note", value).await, receipt);
    let new_receipt = create(
        &node,
        "after-reopen",
        json!({"$type": NOTE, "value": "new"}),
    )
    .await;
    assert_ne!(new_receipt.doc_id, receipt.doc_id);
    indexed(&node, &new_receipt).await;
    shutdown(node, stop).await;
    drop(sql);
}

#[tokio::test]
async fn failed_docs_recovery_unwinds_the_partial_node() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (_, _, filename): (i64, String, String) = sql
        .query("PRAGMA database_list", &[])
        .await
        .unwrap()
        .one()
        .unwrap();
    let database = std::path::PathBuf::from(filename);
    sql.execute_batch("CREATE TABLE big_cabinet_commands (command_id TEXT PRIMARY KEY) STRICT")
        .await
        .unwrap();
    let error = match BigNode::boot(config(Arc::clone(&secrets), sql.clone())).await {
        Err(error) => error,
        Ok((node, stop)) => {
            shutdown(node, stop).await;
            panic!("a malformed command ledger must reject Docs recovery");
        }
    };
    assert!(
        matches!(
            error.downcast_ref::<big_cabinet::keyline_drawers::host::HostError>(),
            Some(big_cabinet::keyline_drawers::host::HostError::Commands(
                big_cabinet_core::doc::DocsError::Repository(message)
            ))
                if message.contains("command ledger:") && message.contains("no such column: kind")
        ),
        "unexpected boot error: {error:#}"
    );
    assert!(database.exists());
    drop(sql);
    assert!(
        !database.exists(),
        "partial-node cleanup retained a Cabinet SQL context"
    );
}

/// A boot that fails after the drawers service is up still stops everything it started. The node
/// boots once so that every migration is recorded, and then a table one step reads is replaced:
/// that step fails with its own parts already running, not in its migrations before it started any.
#[tokio::test]
async fn a_boot_that_fails_late_unwinds_the_partial_node() {
    for (step, table) in [
        ("blob admission", "big_blobs_admission_pairs"),
        ("cartridge registry", "cartridges_first_seen"),
        ("nodule service", "nodule_applied_settings"),
    ] {
        let secrets = secrets().await;
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let directory = tempfile::tempdir().unwrap();
        let sql = runtime.ephemeral(&[]).unwrap();
        let (_, _, filename): (i64, String, String) = sql
            .query("PRAGMA database_list", &[])
            .await
            .unwrap()
            .one()
            .unwrap();
        let database = std::path::PathBuf::from(filename);
        let (node, stop) = BigNode::boot(disk_config(&secrets, &sql, directory.path()).await)
            .await
            .unwrap();
        shutdown(node, stop).await;
        sql.execute_batch(&format!(
            "ALTER TABLE {table} RENAME TO displaced; CREATE TABLE {table} (unusable TEXT) STRICT"
        ))
        .await
        .unwrap();
        let rebooted = BigNode::boot(disk_config(&secrets, &sql, directory.path()).await).await;
        let error = match rebooted {
            Err(error) => format!("{error:#}"),
            Ok((node, stop)) => {
                shutdown(node, stop).await;
                panic!("a malformed {table} must fail the {step}");
            }
        };
        assert!(error.contains("no such column"), "{step}: {error}");
        assert!(database.exists());
        drop(sql);
        assert!(
            !database.exists(),
            "a failed {step} boot retained the node's database: {error}"
        );
    }
}
