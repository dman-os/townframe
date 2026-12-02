//! The peers attachment end to end: nodes that know each other only through a node ticket (an
//! endpoint address and the contact card of the node's individual), dialing over `big_hive_iroh`.
//! What a connection carries (documents, parts) is the hive's, keyhive-bounded; the hive's own
//! suites cover it.

use super::*;
use crate::peers::PeersConfig;
use crate::peers::PeersEvent;

async fn node(
    seed: u8,
    secrets: Arc<SecretStore>,
    runtime: &Arc<SqliteRuntime>,
    peers: PeersConfig,
) -> (BigNode, StopToken) {
    let mut cfg = config(secrets, runtime.ephemeral(&[]).unwrap());
    cfg.identity_seed = [seed; 32];
    cfg.peers = Some(peers);
    BigNode::boot(cfg).await.unwrap()
}

/// A node restarted over what it keeps: the same database holds its authority (so the node key, and with it the
/// individual, is the same) and the blob pairs of the core cartridge's artifact, so the blob stores they point
/// into (`directory`) have to outlive the node as well, as they do in production.
async fn node_on(
    seed: u8,
    secrets: Arc<SecretStore>,
    sql: Database,
    runtime: &Arc<SqliteRuntime>,
    directory: &std::path::Path,
    peers: PeersConfig,
) -> (BigNode, StopToken) {
    let mut cfg = config(secrets, sql);
    cfg.blob_storage = big_blobs::Storage::filesystem(directory.join("blobs"))
        .await
        .unwrap();
    cfg.blob_parts = runtime.database(
        directory.join("blob-parts.sqlite"),
        &[],
        "_sqlite_rs_migrations",
    );
    cfg.identity_seed = [seed; 32];
    cfg.peers = Some(peers);
    BigNode::boot(cfg).await.unwrap()
}

fn loopback() -> PeersConfig {
    PeersConfig {
        loopback_only: true,
        ..Default::default()
    }
}

/// The endpoint's key is the node's own: not its individual's, and the same across restarts because it
/// is kept in the node's secrets.
#[tokio::test(flavor = "multi_thread")]
async fn the_endpoint_key_is_the_nodes_own_and_survives_restarts() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let secrets = secrets().await;
    let mut ids = Vec::new();
    for _ in 0..2 {
        let (node, stop) = node(160, Arc::clone(&secrets), &runtime, loopback()).await;
        let id = *node.peers.as_ref().unwrap().addr().id.as_bytes();
        assert_ne!(id, node.contact_card().await.id().to_bytes());
        ids.push(id);
        shutdown(node, stop).await;
    }
    assert_eq!(ids[0], ids[1]);
}

/// A node with no network config has no peers attachment.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_network_config_has_no_peers() {
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let cfg = config(secrets().await, runtime.ephemeral(&[]).unwrap());
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    assert!(node.peers.is_none());
    shutdown(node, stop).await;
}

/// A node ticket reads back as the address and the contact card it was made from, and a ticket
/// with no card is no ticket.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_ticket_carries_the_address_and_the_contact_card() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = node(165, secrets().await, &runtime, loopback()).await;
    let peers = node.peers.as_ref().unwrap();
    let parsed = crate::peers::parse_ticket(&peers.ticket()).unwrap();
    assert_eq!(parsed.addr, peers.addr());
    assert_eq!(parsed.card, node.contact_card().await);
    let bare = peers.addr();
    let bare = iroh_tickets::endpoint::EndpointTicket::from(bare).to_string();
    assert!(crate::peers::parse_ticket(&bare).is_err());
    shutdown(node, stop).await;
}

/// The node info operation answers through dispatch with the node's id, and, with a peers
/// attachment, its dialable ticket and the peers it is connected to: the facts a client of a
/// daemon cannot read in process. A node that dials the other's ticket shows it as connected.
#[tokio::test(flavor = "multi_thread")]
async fn node_info_reports_the_id_the_address_and_the_connected_peers() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (dialed, dialed_stop) = node(163, secrets().await, &runtime, loopback()).await;
    let (dialer, dialer_stop) = node(164, secrets().await, &runtime, loopback()).await;
    let bare = {
        let cfg = config(secrets().await, runtime.ephemeral(&[]).unwrap());
        BigNode::boot(cfg).await.unwrap()
    };

    async fn info(node: &BigNode) -> crate::NodeInfo {
        let output = node
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(node.authority.root).metadata(),
                big_dispatch_core::Invoke::json(
                    crate::GET_NODE_INFO,
                    json!({}),
                    Default::default(),
                ),
            )
            .await
            .unwrap();
        serde_json::from_value(output.body.into_json()).unwrap()
    }

    let before = info(&dialer).await;
    assert_eq!(before.node_id, crate::node_id(&[164; 32]));
    assert_eq!(before.node_id, dialer.node_id);
    assert_eq!(
        before.peers.as_ref().unwrap().connected,
        Vec::<String>::new()
    );

    let dialed_info = info(&dialed).await;
    let ticket = dialed_info.peers.as_ref().unwrap().address.clone();
    let parsed = crate::peers::parse_ticket(&ticket).unwrap();
    assert_eq!(parsed.addr, dialed.peers.as_ref().unwrap().addr());
    let connected = dialer.peers.as_ref().unwrap().connect(parsed).await.unwrap();
    assert_eq!(
        connected.to_bytes(),
        dialed.contact_card().await.id().to_bytes()
    );
    assert_eq!(
        info(&dialer).await.peers.unwrap().connected,
        vec![data_encoding::HEXLOWER.encode(&dialed.contact_card().await.id().to_bytes())]
    );

    // No peers attachment: the node still says who it is.
    let (bare_node, bare_stop) = bare;
    let bare_info = info(&bare_node).await;
    assert_eq!(bare_info.node_id, crate::node_id(&[47; 32]));
    assert!(bare_info.peers.is_none());

    shutdown(bare_node, bare_stop).await;
    shutdown(dialer, dialer_stop).await;
    shutdown(dialed, dialed_stop).await;
}

/// A node that lists another's ticket dials it at boot, the dialed node sees the connection as
/// incoming, and when the dialed node goes away the dialer reports it disconnected and, once the
/// dialed node is back on the same port, connects again by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_bootstrap_ticket_is_dialed_and_redialed_after_the_connection_ends() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let port = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let pinned = || PeersConfig {
        loopback_only: true,
        listen_port: Some(port),
        ..Default::default()
    };
    let dialed_secrets = secrets().await;
    let dialed_sql = runtime.ephemeral(&[]).unwrap();
    let dialed_directory = tempfile::tempdir().unwrap();
    let (dialed, dialed_stop) = node_on(
        166,
        Arc::clone(&dialed_secrets),
        dialed_sql.clone(),
        &runtime,
        dialed_directory.path(),
        pinned(),
    )
    .await;
    let ticket = dialed.peers.as_ref().unwrap().node_ticket();
    let dialed_key = dialed.contact_card().await.id();
    let (dialer, dialer_stop) = node(
        167,
        secrets().await,
        &runtime,
        PeersConfig {
            dial: vec![ticket],
            initial_backoff: std::time::Duration::from_millis(50),
            ..loopback()
        },
    )
    .await;
    let peers = dialer.peers.as_ref().unwrap();
    let mut events = peers.subscribe();
    let mut incoming = dialed.peers.as_ref().unwrap().subscribe();
    let connected = async |events: &mut tokio::sync::broadcast::Receiver<PeersEvent>| loop {
        match events.recv().await.unwrap() {
            PeersEvent::Connected { peer, direction } => return (peer, direction),
            PeersEvent::Disconnected { .. } => {}
        }
    };
    // the dial may have landed before the subscription: the current connections count too
    if peers.connected().await.unwrap().is_empty() {
        let (peer, direction) = connected(&mut events).await;
        assert_eq!(peer.to_bytes(), dialed_key.to_bytes());
        assert_eq!(direction, crate::peers::Direction::Outgoing);
    }
    assert_eq!(peers.connected().await.unwrap().len(), 1);
    let dialed_peers = dialed.peers.as_ref().unwrap();
    if dialed_peers.connected().await.unwrap().is_empty() {
        let (_, direction) = connected(&mut incoming).await;
        assert_eq!(direction, crate::peers::Direction::Incoming);
    }

    let dialed_peer = peers.connected().await.unwrap()[0];
    shutdown(dialed, dialed_stop).await;
    peers.wait_disconnected(&dialed_peer).await;
    let (again, again_stop) = node_on(
        166,
        dialed_secrets,
        dialed_sql,
        &runtime,
        dialed_directory.path(),
        pinned(),
    )
    .await;
    let (peer, _) = connected(&mut events).await;
    assert_eq!(peer, dialed_peer);
    shutdown(again, again_stop).await;
    shutdown(dialer, dialer_stop).await;
}

/// A pinned listen port is the port the endpoint binds and advertises, and it survives a restart,
/// so a peer holding the node's ticket can still dial it; an unpinned node takes a free port.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_listen_port_is_the_advertised_port_across_restarts() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    // A port the OS just handed out and released: free for the boot that follows.
    let port = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let pinned = || PeersConfig {
        loopback_only: true,
        listen_port: Some(port),
        ..Default::default()
    };
    let ports = |node: &BigNode| -> Vec<u16> {
        node.peers
            .as_ref()
            .unwrap()
            .addr()
            .ip_addrs()
            .map(std::net::SocketAddr::port)
            .collect()
    };
    for _ in 0..2 {
        let (node, stop) = node(171, secrets().await, &runtime, pinned()).await;
        assert_eq!(ports(&node), vec![port]);
        shutdown(node, stop).await;
    }
    let (unpinned, stop) = node(
        172,
        secrets().await,
        &runtime,
        PeersConfig {
            loopback_only: true,
            ..Default::default()
        },
    )
    .await;
    assert!(!ports(&unpinned).is_empty());
    assert!(!ports(&unpinned).contains(&0));
    shutdown(unpinned, stop).await;
}

