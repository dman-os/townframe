//! The peers attachment end to end: nodes that know each other only through a node ticket (an
//! endpoint address and the contact card of the node's individual), dialing over `big_hive_iroh`.
//! What a connection carries (documents, parts) is the hive's, keyhive-bounded; the hive's own
//! suites cover it.

use big_node_core::peers::DialTarget;
use big_node_core::peers::PeersConfig;
use big_node_core::peers::PeersEvent;

use super::*;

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

    let before = node_info(&dialer).await;
    assert_eq!(before.node_id, big_node_core::node_id(&[164; 32]));
    assert_eq!(before.node_id, dialer.core.node_id);
    assert_eq!(
        before.peers.as_ref().unwrap().connected,
        Vec::<String>::new()
    );

    let dialed_info = node_info(&dialed).await;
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
    let after = node_info(&dialer).await;
    let after_peers = after.peers.as_ref().unwrap();
    assert_eq!(after_peers.connected, vec![dialed_info.node_id.clone()]);
    assert!(after_peers.relays.is_empty());
    assert_eq!(after_peers.connections.len(), 1);
    assert_eq!(after_peers.connections[0].local, after.node_id);
    assert_eq!(after_peers.connections[0].peer, dialed_info.node_id);
    assert_eq!(after_peers.connections[0].direction, "outgoing");
    assert_eq!(after_peers.connections[0].scope, "node");
    assert_eq!(after_peers.connections[0].drawer, None);
    assert!(after.default_mother.is_none());

    // No peers attachment: the node still says who it is.
    let (bare_node, bare_stop) = bare;
    let bare_info = node_info(&bare_node).await;
    assert_eq!(bare_info.node_id, big_node_core::node_id(&[47; 32]));
    assert!(bare_info.peers.is_none());
    assert!(bare_info.default_mother.is_none());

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
    let outgoing = peers.live_pairs();
    let accepted = dialed_peers.live_pairs();
    let ((local, remote), (direction, first)) = outgoing
        .borrow()
        .iter()
        .next()
        .map(|(pair, value)| (*pair, value.clone()))
        .unwrap();
    assert_eq!(remote, dialed_peer);
    assert_eq!(direction, big_node_core::peers::Direction::Outgoing);
    assert_eq!(
        accepted.borrow()[&(remote, local)].0,
        big_node_core::peers::Direction::Incoming
    );
    shutdown(dialed, dialed_stop).await;
    assert!(accepted.borrow().is_empty());
    peers.wait_disconnected(&dialed_peer).await;
    assert!(outgoing.borrow().is_empty());
    // The initial snapshot may have already contained the first dial, leaving its
    // Connected broadcast unread. Only observe events after the acknowledged loss.
    let mut events = peers.subscribe();
    let (again, again_stop) = node(166, dialed_secrets, &runtime, pinned()).await;
    let (peer, _) = connected(&mut events).await;
    assert_eq!(peer, dialed_peer);
    assert_ne!(first, outgoing.borrow()[&(local, remote)].1);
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
                command: big_cabinet_core::doc::CommandId::try_from("second-realm".to_owned())
                    .unwrap(),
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

/// A node whose relay is unreachable boots, serves its own documents and says it is not reachable.
/// It issues no invite then, because the link would name an address nobody can dial, and becomes
/// reachable on its own once the relay answers.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_boots_without_its_relay_and_is_reachable_once_the_relay_answers() {
    use std::net::Ipv4Addr;

    use big_cabinet_core::drawer::service::IssueInvite;
    use big_cabinet_core::invite::InviteNotice;
    use big_cabinet_core::invite::KnownInviteGrantRole;
    use big_cabinet_core::invite::KnownInviteNoticeTier;
    use iroh_relay::server::RelayConfig;
    use iroh_relay::server::Server;
    use iroh_relay::server::ServerConfig;

    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    // Hold the port only long enough to learn a free one: nothing listens there at boot.
    let port = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let relay_url =
        big_node_core::peers::parse_relay_url(&format!("http://127.0.0.1:{port}")).unwrap();
    let (node, stop) = node(
        166,
        secrets().await,
        &runtime,
        PeersConfig {
            relays: vec![relay_url.clone()],
            ..Default::default()
        },
    )
    .await;
    let peers = node.core.peers.as_ref().unwrap();
    assert!(!peers.online());

    let drawer = node.core.default_drawer.clone();
    let issue = || {
        node.core.drawers.client.call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            IssueInvite {
                host: None,
                capability: None,
                drawer: drawer.clone(),
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice {
                    tier: KnownInviteNoticeTier::Detailed.into(),
                    title: None,
                    summary: None,
                    extra: Default::default(),
                },
                expires_at: None,
                base_url: None,
            },
        )
    };
    let refused = issue().await.unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("no reachable invitation address"),
        "{refused}"
    );

    let mut config = ServerConfig::default();
    config.relay = Some(RelayConfig::new((Ipv4Addr::LOCALHOST, port)));
    let relay = Server::spawn(config).await.unwrap();
    peers.wait_online().await;
    assert!(peers.online());
    assert!(peers.addr().relay_urls().any(|url| *url == relay_url));
    issue().await.unwrap();

    shutdown(node, stop).await;
    relay.shutdown().await.unwrap();
}

async fn node_info(node: &BigNode) -> big_node_core::NodeInfo {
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

async fn admit_reader(
    owner: &BigNode,
    reader: &BigNode,
    drawer: &big_cabinet_core::drawer::node::DrawerRef,
) {
    use big_cabinet_core::drawer::DrawerAccess;
    use big_cabinet_core::drawer::service::ChangeMembers;
    use big_cabinet_core::drawer::service::HostScope;
    use big_cabinet_core::drawer::service::MemberChange;
    use big_cabinet_core::drawer::service::PrepareAdmission;
    use big_cabinet_core::drawer::views::MemberLevel;

    let prepared = reader
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(reader.core.authority.root).metadata(),
            PrepareAdmission {
                capability: None,
                drawer: drawer.clone(),
            },
        )
        .await
        .unwrap();
    let proof: Vec<Vec<u8>> = prepared
        .proof
        .iter()
        .map(|event| {
            data_encoding::BASE32_NOPAD
                .decode(event.to_uppercase().as_bytes())
                .unwrap()
        })
        .collect();
    let card_bytes = data_encoding::BASE32_NOPAD
        .decode(prepared.card.to_uppercase().as_bytes())
        .unwrap();
    let reader_card = keyhive_core::contact_card::ContactCard::from_bytes(&card_bytes).unwrap();
    owner
        .core
        .welcome_group(&prepared.group, &reader_card, &proof)
        .await
        .unwrap();
    owner
        .core
        .peers
        .as_ref()
        .unwrap()
        .introduce_realm(reader_card)
        .await
        .unwrap();
    let owner_card = owner.core.realm_card(drawer.drawer).await.unwrap();
    let reader_device = reader
        .core
        .drawers
        .drawers
        .realm(drawer.drawer)
        .await
        .unwrap()
        .device;
    reader
        .core
        .peers
        .as_ref()
        .unwrap()
        .connect_realm(
            owner.core.peers.as_ref().unwrap().addr(),
            reader_device,
            owner_card,
        )
        .await
        .unwrap();
    let capability = owner
        .core
        .drawers
        .mint_capability(
            &RequestContext::root(),
            Authorization::identity(owner.core.authority.root),
            HostScope {
                drawers: std::collections::BTreeMap::from([(drawer.drawer, DrawerAccess::Admin)]),
                create: false,
                drawer_steward: false,
            },
            big_cabinet_core::authority::Rights::USE,
        )
        .await
        .unwrap()
        .capability_id;
    owner
        .core
        .drawers
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(owner.core.authority.root).metadata(),
            ChangeMembers {
                capability,
                drawer: drawer.clone(),
                change: MemberChange::AddMember {
                    who: prepared.group,
                    level: MemberLevel::Read,
                },
            },
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn default_mother_ignores_self_and_keeps_one_request_across_restarts() {
    use big_cabinet::keyline_drawers::anchoring::Store;
    use big_cabinet_core::drawer::node::DocKind;
    use big_node_core::peers::DefaultMotherConfig;

    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let home = tempfile::tempdir().unwrap();
    let keys = secrets().await;
    let boot = |peers| disk_node(184, Arc::clone(&keys), &runtime, home.path(), peers);
    let (first, stop) = boot(loopback()).await;
    let own = first.core.peers.as_ref().unwrap().node_ticket();
    shutdown(first, stop).await;
    let config = |ticket, auto_anchor| PeersConfig {
        default_mother: Some(DefaultMotherConfig {
            ticket,
            auto_anchor,
            connect_on_boot: false,
        }),
        ..loopback()
    };
    let (second, stop) = boot(config(own, true)).await;
    assert!(node_info(&second).await.default_mother.is_none());
    shutdown(second, stop).await;

    let (other, stop) = node(185, secrets().await, &runtime, loopback()).await;
    let ticket = other.core.peers.as_ref().unwrap().node_ticket();
    shutdown(other, stop).await;
    let (disabled, stop) = boot(config(ticket.clone(), false)).await;
    let drawer = disabled
        .core
        .drawers
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let info = node_info(&disabled).await;
    assert!(!info.default_mother.unwrap().auto_anchor);
    assert!(info.peers.unwrap().connections.is_empty());
    assert!(
        Store::for_drawers(&disabled.core.drawers.drawers)
            .records()
            .await
            .unwrap()
            .is_empty()
    );
    shutdown(disabled, stop).await;

    let mut previous = None;
    for _ in 0..2 {
        let (owner, stop) = boot(config(ticket.clone(), true)).await;
        let store = Store::for_drawers(&owner.core.drawers.drawers);
        let mut moves = owner.core.hive.moves();
        let records = loop {
            let records = store.records().await.unwrap();
            if !records.is_empty() {
                break records;
            }
            moves.changed().await.unwrap();
        };
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1.drawer, drawer);
        if let Some(before) = previous.replace(records.clone()) {
            assert_eq!(records, before);
        }
        drop(store);
        shutdown(owner, stop).await;
    }
}

/// Default mother config:
/// - ignored on a host node (`accept_anchoring: true`)
/// - dials on boot when `connect_on_boot` is set, exposing `defaultMother` and a `node`-scoped
///   connection even before any drawer is anchored
/// - auto-anchors newly created owned drawers (reaching `Active` on the mother) while skipping
///   `default_drawer` and non-owned drawers, and surfaces a `realm`-scoped connection with `drawer`
#[tokio::test(flavor = "multi_thread")]
async fn default_mother_dials_auto_anchors_owned_drawers_and_skips_default_and_host() {
    use big_cabinet::keyline_drawers::anchoring::Store;
    use big_cabinet_core::anchoring::Side;
    use big_cabinet_core::anchoring::Status;
    use big_cabinet_core::drawer::node::DocKind;
    use big_node_core::peers::DefaultMotherConfig;

    utils_rs::testing::setup_tracing_once();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (dummy, dummy_stop) = node(170, secrets().await, &runtime, loopback()).await;
    let dummy_ticket = dummy.core.peers.as_ref().unwrap().node_ticket();
    let (mother, mother_stop) = node(
        171,
        secrets().await,
        &runtime,
        PeersConfig {
            accept_anchoring: true,
            default_mother: Some(DefaultMotherConfig {
                ticket: dummy_ticket,
                auto_anchor: true,
                connect_on_boot: true,
            }),
            ..loopback()
        },
    )
    .await;
    let mother_info = node_info(&mother).await;
    assert!(
        mother_info.default_mother.is_none(),
        "accept_anchoring hosts must ignore default_mother"
    );
    let mother_ticket = mother.core.peers.as_ref().unwrap().node_ticket();
    let mother_host = mother_ticket.card.id().to_bytes();

    let (alice, alice_stop) = node(
        172,
        secrets().await,
        &runtime,
        PeersConfig {
            default_mother: Some(DefaultMotherConfig {
                ticket: mother_ticket.clone(),
                auto_anchor: true,
                connect_on_boot: true,
            }),
            initial_backoff: std::time::Duration::from_millis(50),
            ..loopback()
        },
    )
    .await;

    let alice_peers = alice.core.peers.as_ref().unwrap();
    let mut alice_events = alice_peers.subscribe();
    if !alice_peers
        .connected()
        .await
        .unwrap()
        .iter()
        .any(|peer| peer.to_bytes() == mother_host)
    {
        loop {
            if let PeersEvent::Connected { peer, .. } = alice_events.recv().await.unwrap()
                && peer.to_bytes() == mother_host
            {
                break;
            }
        }
    }

    let before = node_info(&alice).await;
    let dm = before.default_mother.as_ref().expect("defaultMother set");
    assert_eq!(dm.node_id, mother_info.node_id);
    assert!(dm.auto_anchor);
    assert!(dm.connect_on_boot);
    assert!(
        before.peers.as_ref().unwrap().connections.iter().any(|c| {
            c.scope == "node" && c.direction == "outgoing" && c.peer == mother_info.node_id
        }),
        "expected node-scoped outgoing session to mother on boot"
    );

    let created = alice
        .core
        .drawers
        .drawers
        .create(DocKind::everything(), false)
        .await
        .unwrap();
    let store = Store::for_drawers(&alice.core.drawers.drawers);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let active = loop {
        let records = store.records().await.unwrap();
        let matching: Vec<_> = records
            .into_iter()
            .filter(|(_, r)| r.side == Side::Requester && r.counterparty.0 == mother_host)
            .collect();
        assert!(
            matching
                .iter()
                .all(|(_, r)| r.drawer.drawer != alice.core.default_drawer.drawer),
            "default_drawer must not be auto-anchored"
        );
        if let Some((_, record)) = matching
            .iter()
            .find(|(_, r)| r.drawer.drawer == created.drawer)
            && record.status == Status::Active
        {
            break matching;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for auto-anchor to activate on mother"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert_eq!(active.len(), 1, "only the newly created drawer is anchored");

    drop(store);
    let after = node_info(&alice).await;
    assert!(
        after
            .peers
            .as_ref()
            .unwrap()
            .connections
            .iter()
            .any(|c| c.scope == "realm" && c.drawer == Some(created.drawer)),
        "expected realm-scoped connection for auto-anchored drawer"
    );

    // Non-owned drawer joined via admission must not be auto-anchored by bob.
    let (bob, bob_stop) = node(
        173,
        secrets().await,
        &runtime,
        PeersConfig {
            default_mother: Some(DefaultMotherConfig {
                ticket: mother_ticket,
                auto_anchor: true,
                connect_on_boot: false,
            }),
            ..loopback()
        },
    )
    .await;
    admit_reader(&alice, &bob, &created).await;
    let bob_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let views = bob.core.drawers.drawers.list_drawers().await.unwrap();
        if views.iter().any(|v| v.drawer.drawer == created.drawer) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < bob_deadline,
            "bob did not learn of admitted drawer"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let bob_store = Store::for_drawers(&bob.core.drawers.drawers);
    assert!(
        bob_store.records().await.unwrap().is_empty(),
        "non-owned drawer must not be auto-anchored"
    );
    drop(bob_store);

    shutdown(bob, bob_stop).await;
    shutdown(alice, alice_stop).await;
    shutdown(mother, mother_stop).await;
    shutdown(dummy, dummy_stop).await;
}
