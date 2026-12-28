//! Native opt-in ciphertext host fixture for browser e2e tests (`src/big_node_web/e2e`).
//!
//! Takes the plain-HTTP `iroh-relay` URL as its single CLI argument, boots a real [`BigNode`]
//! with `accept_anchoring: true` connected only through that relay, and prints one JSON line:
//!
//! ```json
//! {"host_ticket":"...","host_node_id":"..."}
//! ```
//!
//! Stdin carries commands, one per line, and the process exits cleanly on EOF:
//! - `holds <doc_id>`: answers `yes` if the host holds non-empty ciphertext history for `<doc_id>`
//!   with zero local readers and only inbound peer connections, `no` if not yet held, or `err ...`.

#![expect(
    clippy::print_stdout,
    reason = "the parent reads the ticket and the answers from stdout"
)]

use std::io::BufRead as _;
use std::num::NonZeroUsize;
use std::sync::Arc;

use big_cabinet::SchemaRepo;
use big_cabinet_core::DocId;
use big_node::BigNode;
use big_node::Bindings;
use big_node::Config;
use big_node_core::peers::Direction;
use big_node_core::peers::PeersConfig;
use big_node_core::peers::parse_relay_url;
use secret_utils_rs::SecretStore;
use sqlite_rs::SqliteRuntime;

#[tokio::main]
async fn main() {
    let relay_url = std::env::args()
        .nth(1)
        .expect("usage: cipher_host_fixture <relay_url>");
    let relay = parse_relay_url(&relay_url).expect("valid relay URL");

    let dir = tempfile::tempdir().expect("tempdir for cipher host fixture");
    let runtime = SqliteRuntime::new(Default::default());
    let bindings = Bindings::in_directory(&runtime, dir.path())
        .await
        .expect("open bindings");
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    let secrets = Arc::new(SecretStore::boot_with_store(keyring).await.unwrap());

    let cfg = Config {
        identity_seed: [0x5a; 32],
        hive: Default::default(),
        sql: bindings.sql,
        schemas: Arc::new(SchemaRepo::open([]).expect("empty schema repo")),
        secrets,
        index_concurrency: NonZeroUsize::new(2).unwrap(),
        blob_storage: bindings.blobs,
        listeners: Default::default(),
        peers: Some(PeersConfig {
            accept_anchoring: true,
            relays: vec![relay],
            ..Default::default()
        }),
        allow_slot_takeover: false,
        allow_host_loopback: false,
        upload_hold_grace: None,
    };

    let (node, stop) = BigNode::boot(cfg).await.expect("boot cipher host");
    let peers = node.core.peers.as_ref().expect("peers attached");
    // The ticket below is dialed by browsers, which need the relay URL in it.
    peers.wait_online().await;
    println!(
        "{}",
        serde_json::json!({
            "host_ticket": peers.ticket(),
            "host_node_id": node.core.node_id,
        })
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            match line {
                Ok(line) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });

    while let Some(line) = rx.recv().await {
        let line = line.trim();
        if let Some(doc_text) = line.strip_prefix("holds ") {
            let reply = match doc_text.parse::<DocId>() {
                Ok(doc_id) => match big_cabinet::hive::document_id(&doc_id) {
                    Ok(document) => {
                        let held = node
                            .core
                            .hive
                            .tree_heads(&document)
                            .await
                            .is_some_and(|heads| !heads.is_empty());
                        if !held {
                            "no".to_owned()
                        } else if !big_cabinet::hive::readers(&node.core.hive, &doc_id)
                            .await
                            .is_empty()
                        {
                            "err host can read hosted document".to_owned()
                        } else if !peers
                            .live_pairs()
                            .borrow()
                            .values()
                            .all(|(direction, _)| *direction == Direction::Incoming)
                        {
                            "err host holds an outbound peer session".to_owned()
                        } else {
                            "yes".to_owned()
                        }
                    }
                    Err(error) => format!("err invalid doc id: {error}"),
                },
                Err(error) => format!("err parse doc id: {error}"),
            };
            println!("{reply}");
        } else if !line.is_empty() {
            println!("err unknown command: {line}");
        }
    }

    drop(node);
    stop.stop().await.expect("stop cipher host");
}
