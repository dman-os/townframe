//! The peers attachment end to end: nodes that know each other only through a node ticket (an
//! endpoint address and the contact card of the node's individual), dialing over `big_hive_iroh`.
//! What a connection carries (documents, parts) is the hive's, keyhive-bounded; the hive's own
//! suites cover it.

use super::*;
use big_node_core::peers::DialTarget;
use big_node_core::peers::PeersConfig;
use big_node_core::peers::PeersEvent;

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

async fn disk_node(
    seed: u8,
    secrets: Arc<SecretStore>,
    runtime: &Arc<SqliteRuntime>,
    home: &Path,
    peers: PeersConfig,
) -> (BigNode, StopToken) {
    std::fs::create_dir_all(home).unwrap();
    let sql = runtime.database(home.join("node.sqlite"), &[], "_sqlite_rs_migrations");
    let mut cfg = disk_config(&secrets, &sql, home).await;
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

/// A port the OS just handed out and released: free for the boot that follows.
fn free_port() -> u16 {
    std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A durable node on a pinned port serving its default realm: the card and address a dialer needs
/// to record a realm dial to it, and the home it reboots from.
async fn realm_server(
    seed: u8,
    secrets: Arc<SecretStore>,
    runtime: &Arc<SqliteRuntime>,
    home: &Path,
    port: u16,
) -> (
    BigNode,
    StopToken,
    keyhive_core::contact_card::ContactCard,
    iroh::EndpointAddr,
) {
    let (node, stop) = disk_node(
        seed,
        secrets,
        runtime,
        home,
        PeersConfig {
            loopback_only: true,
            listen_port: Some(port),
            ..Default::default()
        },
    )
    .await;
    let drawer = node
        .core
        .drawers
        .node_default_drawer()
        .await
        .unwrap()
        .drawer;
    let card = node.core.realm_card(drawer).await.unwrap();
    let addr = node.core.peers.as_ref().unwrap().addr();
    (node, stop, card, addr)
}

/// A durable node whose default realm device is the local end of a realm dial, booted with
/// `peers`.
async fn realm_client(
    seed: u8,
    secrets: Arc<SecretStore>,
    runtime: &Arc<SqliteRuntime>,
    home: &Path,
    peers: PeersConfig,
) -> (
    BigNode,
    StopToken,
    keyhive_core::principal::individual::id::IndividualId,
    keyhive_core::contact_card::ContactCard,
) {
    let (node, stop) = disk_node(seed, secrets, runtime, home, peers).await;
    let drawer = node
        .core
        .drawers
        .node_default_drawer()
        .await
        .unwrap()
        .drawer;
    let local = node
        .core
        .drawers
        .drawers
        .realm(drawer)
        .await
        .unwrap()
        .device;
    let card = node.core.realm_card(drawer).await.unwrap();
    (node, stop, local, card)
}

async fn wait_for_individuals(
    node: &BigNode,
    events: &mut tokio::sync::broadcast::Receiver<PeersEvent>,
    expected: &[keyhive_crypto::identifier::Identifier],
) {
    let peers = node.core.peers.as_ref().unwrap();
    loop {
        let connected = peers.connected().await.unwrap();
        if expected.iter().all(|peer| connected.contains(peer)) {
            return;
        }
        match events.recv().await.unwrap() {
            PeersEvent::Connected { .. } | PeersEvent::Disconnected { .. } => {}
        }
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
        let id = *node.core.peers.as_ref().unwrap().addr().id.as_bytes();
        assert_ne!(id, node.core.contact_card().await.id().to_bytes());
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
    assert!(node.core.peers.is_none());
    shutdown(node, stop).await;
}

/// A node ticket reads back as the address and the contact card it was made from, and a ticket
/// with no card is no ticket.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_ticket_carries_the_address_and_the_contact_card() {
    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = node(165, secrets().await, &runtime, loopback()).await;
    let peers = node.core.peers.as_ref().unwrap();
    let parsed = big_node_core::peers::parse_ticket(&peers.ticket()).unwrap();
    assert_eq!(parsed.addr, peers.addr());
    assert_eq!(parsed.card, node.core.contact_card().await);
    let bare = peers.addr();
    let bare = iroh_tickets::endpoint::EndpointTicket::from(bare).to_string();
    assert!(big_node_core::peers::parse_ticket(&bare).is_err());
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

    async fn info(node: &BigNode) -> big_node_core::NodeInfo {
        let output = node
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(node.core.authority.root).metadata(),
                big_dispatch_core::Invoke::json(
                    big_node_core::GET_NODE_INFO,
                    json!({}),
                    Default::default(),
                ),
            )
            .await
            .unwrap();
        serde_json::from_value(output.body.into_json()).unwrap()
    }

    let before = info(&dialer).await;
    assert_eq!(before.node_id, big_node_core::node_id(&[164; 32]));
    assert_eq!(before.node_id, dialer.core.node_id);
    assert_eq!(
        before.peers.as_ref().unwrap().connected,
        Vec::<String>::new()
    );

    let dialed_info = info(&dialed).await;
    let ticket = dialed_info.peers.as_ref().unwrap().address.clone();
    let parsed = big_node_core::peers::parse_ticket(&ticket).unwrap();
    assert_eq!(parsed.addr, dialed.core.peers.as_ref().unwrap().addr());
    let connected = dialer
        .core
        .peers
        .as_ref()
        .unwrap()
        .connect(parsed)
        .await
        .unwrap();
    assert_eq!(
        connected.to_bytes(),
        dialed.core.contact_card().await.id().to_bytes()
    );
    assert_eq!(
        info(&dialer).await.peers.unwrap().connected,
        vec![dialed_info.node_id.clone()]
    );

    // No peers attachment: the node still says who it is.
    let (bare_node, bare_stop) = bare;
    let bare_info = info(&bare_node).await;
    assert_eq!(bare_info.node_id, big_node_core::node_id(&[47; 32]));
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
    let (dialed, dialed_stop) = node(166, Arc::clone(&dialed_secrets), &runtime, pinned()).await;
    let ticket = dialed.core.peers.as_ref().unwrap().node_ticket();
    let dialed_key = dialed.core.contact_card().await.id();
    let (dialer, dialer_stop) = node(
        167,
        secrets().await,
        &runtime,
        PeersConfig {
            dial: vec![ticket.into()],
            initial_backoff: std::time::Duration::from_millis(50),
            ..loopback()
        },
    )
    .await;
    let peers = dialer.core.peers.as_ref().unwrap();
    let mut events = peers.subscribe();
    let mut incoming = dialed.core.peers.as_ref().unwrap().subscribe();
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
        assert_eq!(direction, big_node_core::peers::Direction::Outgoing);
    }
    assert_eq!(peers.connected().await.unwrap().len(), 1);
    let dialed_peers = dialed.core.peers.as_ref().unwrap();
    if dialed_peers.connected().await.unwrap().is_empty() {
        let (_, direction) = connected(&mut incoming).await;
        assert_eq!(direction, big_node_core::peers::Direction::Incoming);
    }

    let dialed_peer = peers.connected().await.unwrap()[0];
    shutdown(dialed, dialed_stop).await;
    peers.wait_disconnected(&dialed_peer).await;
    let (again, again_stop) = node(166, dialed_secrets, &runtime, pinned()).await;
    let (peer, _) = connected(&mut events).await;
    assert_eq!(peer, dialed_peer);
    shutdown(again, again_stop).await;
    shutdown(dialer, dialer_stop).await;
}

/// Configured individual sessions are dialed at boot and redialed after a disconnect. Two local
/// individuals may keep independent sessions to the same remote individual and endpoint.
#[tokio::test(flavor = "multi_thread")]
async fn configured_individuals_are_boot_dialed_and_redialed_independently() {
    utils_rs::testing::setup_tracing_once();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let remote_secrets = secrets().await;
    let dialer_secrets = secrets().await;
    let port = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let remote_config = || PeersConfig {
        loopback_only: true,
        listen_port: Some(port),
        ..Default::default()
    };
    let remote_home = directory.path().join("remote");
    let dialer_home = directory.path().join("dialer");
    let (remote, remote_stop) = disk_node(
        180,
        Arc::clone(&remote_secrets),
        &runtime,
        &remote_home,
        remote_config(),
    )
    .await;
    let remote_drawer = remote
        .core
        .drawers
        .node_default_drawer()
        .await
        .unwrap()
        .drawer;
    let remote_card = remote.core.realm_card(remote_drawer).await.unwrap();
    let remote_addr = remote.core.peers.as_ref().unwrap().addr();
    let (dialer, dialer_stop) = disk_node(
        181,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        loopback(),
    )
    .await;
    let first = dialer
        .core
        .drawers
        .node_default_drawer()
        .await
        .unwrap()
        .drawer;
    let second = dialer
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            operator(&dialer).metadata(),
            big_cabinet_core::drawer::service::CreateDrawer {
                capability: None,
                accepts: None,
            },
        )
        .await
        .unwrap()
        .drawer;
    let mut local = Vec::new();
    for drawer in [first, second] {
        let device = dialer
            .core
            .drawers
            .drawers
            .realm(drawer)
            .await
            .unwrap()
            .device;
        let card = dialer.core.realm_card(drawer).await.unwrap();
        remote
            .core
            .peers
            .as_ref()
            .unwrap()
            .introduce_realm(card.clone())
            .await
            .unwrap();
        local.push((device, card));
    }
    let dial = local
        .iter()
        .map(|(local, _)| DialTarget::Individual {
            local: *local,
            addr: remote_addr.clone(),
            card: remote_card.clone(),
        })
        .collect::<Vec<_>>();
    let expected = local
        .iter()
        .map(|(local, _)| keyhive_crypto::identifier::Identifier::from(*local))
        .collect::<Vec<_>>();
    shutdown(dialer, dialer_stop).await;

    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    let (dialer, dialer_stop) = disk_node(
        181,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        PeersConfig {
            dial,
            initial_backoff: std::time::Duration::from_millis(50),
            ..loopback()
        },
    )
    .await;
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    let remote_peer = keyhive_crypto::identifier::Identifier::from(remote_card.id());
    shutdown(remote, remote_stop).await;
    dialer
        .core
        .peers
        .as_ref()
        .unwrap()
        .wait_disconnected(&remote_peer)
        .await;
    let (remote, remote_stop) =
        disk_node(180, remote_secrets, &runtime, &remote_home, remote_config()).await;
    for (_, card) in &local {
        remote
            .core
            .peers
            .as_ref()
            .unwrap()
            .introduce_realm(card.clone())
            .await
            .unwrap();
    }
    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    shutdown(remote, remote_stop).await;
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
        node.core
            .peers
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

/// A dial recorded by a successful invite or admission is reopened after a restart even with no
/// configured dial at all: the session survives the process, not just the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_recorded_realm_dial_is_redialed_after_a_restart_without_configuration() {
    utils_rs::testing::setup_tracing_once();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let remote_secrets = secrets().await;
    let dialer_secrets = secrets().await;
    let port = free_port();
    let remote_home = directory.path().join("remote");
    let dialer_home = directory.path().join("dialer");
    let (remote, remote_stop, remote_card, remote_addr) = realm_server(
        182,
        Arc::clone(&remote_secrets),
        &runtime,
        &remote_home,
        port,
    )
    .await;
    let (dialer, dialer_stop, local, card) = realm_client(
        183,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        loopback(),
    )
    .await;
    remote
        .core
        .peers
        .as_ref()
        .unwrap()
        .introduce_realm(card)
        .await
        .unwrap();
    dialer
        .core
        .peers
        .as_ref()
        .unwrap()
        .remember_realm_dial(remote_addr, local, remote_card)
        .await
        .unwrap();
    shutdown(dialer, dialer_stop).await;

    // No `dial`: only the row the invite wrote can bring the session back.
    let expected = [keyhive_crypto::identifier::Identifier::from(local)];
    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    let (dialer, dialer_stop, _, _) =
        realm_client(183, dialer_secrets, &runtime, &dialer_home, loopback()).await;
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    shutdown(dialer, dialer_stop).await;
    shutdown(remote, remote_stop).await;
}

/// Forgetting a realm's recorded dial stops it coming back: a restart dials nothing, and no
/// connection re-forms however long the node stays up.
#[tokio::test(flavor = "multi_thread")]
async fn a_forgotten_realm_dial_is_not_redialed_after_a_restart() {
    utils_rs::testing::setup_tracing_once();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let remote_secrets = secrets().await;
    let dialer_secrets = secrets().await;
    let port = free_port();
    let remote_home = directory.path().join("remote");
    let dialer_home = directory.path().join("dialer");
    let (remote, remote_stop, remote_card, remote_addr) = realm_server(
        184,
        Arc::clone(&remote_secrets),
        &runtime,
        &remote_home,
        port,
    )
    .await;
    let (dialer, dialer_stop, local, card) = realm_client(
        185,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        loopback(),
    )
    .await;
    remote
        .core
        .peers
        .as_ref()
        .unwrap()
        .introduce_realm(card)
        .await
        .unwrap();
    dialer
        .core
        .peers
        .as_ref()
        .unwrap()
        .remember_realm_dial(remote_addr, local, remote_card)
        .await
        .unwrap();
    shutdown(dialer, dialer_stop).await;

    let expected = [keyhive_crypto::identifier::Identifier::from(local)];
    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    let (dialer, dialer_stop, _, _) = realm_client(
        185,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        loopback(),
    )
    .await;
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    dialer
        .core
        .peers
        .as_ref()
        .unwrap()
        .forget_realm_dial(local)
        .await
        .unwrap();
    shutdown(dialer, dialer_stop).await;
    remote
        .core
        .peers
        .as_ref()
        .unwrap()
        .wait_disconnected(&keyhive_crypto::identifier::Identifier::from(local))
        .await;

    let (dialer, dialer_stop, _, _) =
        realm_client(185, dialer_secrets, &runtime, &dialer_home, loopback()).await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        dialer
            .core
            .peers
            .as_ref()
            .unwrap()
            .connected()
            .await
            .unwrap()
            .is_empty(),
        "the forgotten dial was reopened"
    );
    assert!(
        !remote
            .core
            .peers
            .as_ref()
            .unwrap()
            .connected()
            .await
            .unwrap()
            .contains(&keyhive_crypto::identifier::Identifier::from(local)),
        "the remote saw the forgotten session return"
    );

    shutdown(dialer, dialer_stop).await;
    shutdown(remote, remote_stop).await;
}

/// Recording a dial the operator already configured does not make it the realm's: forgetting the
/// realm leaves the configured session dialed, including after the listener restarts.
#[tokio::test(flavor = "multi_thread")]
async fn forgetting_a_realm_dial_leaves_the_same_configured_session_dialed() {
    utils_rs::testing::setup_tracing_once();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let remote_secrets = secrets().await;
    let dialer_secrets = secrets().await;
    let port = free_port();
    let remote_home = directory.path().join("remote");
    let dialer_home = directory.path().join("dialer");
    let (remote, remote_stop, remote_card, remote_addr) = realm_server(
        186,
        Arc::clone(&remote_secrets),
        &runtime,
        &remote_home,
        port,
    )
    .await;
    // The dialer's own realm device dialing the remote's: the one `(local, peer)` key a record
    // and the configuration can share.
    let (dialer, dialer_stop, local, card) = realm_client(
        187,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        loopback(),
    )
    .await;
    remote
        .core
        .peers
        .as_ref()
        .unwrap()
        .introduce_realm(card.clone())
        .await
        .unwrap();
    shutdown(dialer, dialer_stop).await;

    let dial = DialTarget::Individual {
        local,
        addr: remote_addr.clone(),
        card: remote_card.clone(),
    };
    let expected = [keyhive_crypto::identifier::Identifier::from(local)];
    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    let (dialer, dialer_stop, _, _) = realm_client(
        187,
        Arc::clone(&dialer_secrets),
        &runtime,
        &dialer_home,
        PeersConfig {
            dial: vec![dial.clone()],
            initial_backoff: std::time::Duration::from_millis(50),
            ..loopback()
        },
    )
    .await;
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    let peers = dialer.core.peers.as_ref().unwrap();
    peers
        .remember_realm_dial(remote_addr, local, remote_card.clone())
        .await
        .unwrap();
    peers.forget_realm_dial(local).await.unwrap();
    assert!(
        peers
            .connected()
            .await
            .unwrap()
            .contains(&keyhive_crypto::identifier::Identifier::from(
                remote_card.id()
            )),
        "forgetting the record closed the configured session"
    );

    // The configured target is still dialed when the listener comes back.
    shutdown(remote, remote_stop).await;
    peers
        .wait_disconnected(&keyhive_crypto::identifier::Identifier::from(
            remote_card.id(),
        ))
        .await;
    let (remote, remote_stop) = disk_node(
        186,
        remote_secrets,
        &runtime,
        &remote_home,
        PeersConfig {
            loopback_only: true,
            listen_port: Some(port),
            ..Default::default()
        },
    )
    .await;
    remote
        .core
        .peers
        .as_ref()
        .unwrap()
        .introduce_realm(card)
        .await
        .unwrap();
    let mut incoming = remote.core.peers.as_ref().unwrap().subscribe();
    wait_for_individuals(&remote, &mut incoming, &expected).await;

    shutdown(dialer, dialer_stop).await;
    shutdown(remote, remote_stop).await;
}
