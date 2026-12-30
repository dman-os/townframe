//! End-to-end tests for the `day` CLI, in two layers.
//!
//! - **Library layer** (`mod library`): the polymorphic [`NodeClient`] against real nodes, with
//!   the server served inside the test process by [`crate::cmds::serve::serve`]. It proves that
//!   one call gives one answer whichever way the node is reached, and covers the lock and the
//!   stale socket. Readiness is the server's own `ready` callback and shutdown is its `shutdown`
//!   future, so nothing sleeps or polls. The keyring is the in-process mock that `secret_utils_rs`
//!   selects under its `test-support` feature.
//! - **Blackbox layer** (`mod blackbox`): the real `day` binary in a sandbox directory, asserting
//!   only on process behavior (exit codes, merged stdout and stderr, state left by earlier
//!   invocations). Cases are literate trycmd `.md` files: one file is one sandbox, and every
//!   ```console fence in it runs in order in the same directory. A case needs a sibling
//!   `*.out/` directory (with at least a `.keep`) to opt into the sandbox. This layer uses the
//!   platform keyring, since the server and the commands are separate processes: each case runs
//!   with its node and its runtime directory in a sandbox of the test's own, and the node's
//!   keyring entries are deleted when the case ends, whether it passed or not.
//!
//! The blackbox layer needs `cargo build -p day_cli` first, as cargo does not build a package's
//! binary for its own unit tests; it refuses a binary older than the CLI's sources.

mod library {
    use std::sync::Arc;

    use big_blobs_core::protocol::BlobsScope;
    use big_blobs_core::protocol::MintBlobsCapability;
    use big_node_core::peers::Peers;
    use big_nodule_core::protocol::ListNodules;
    use day_node::Booted;
    use day_node::LockRole;
    use day_node::NodeDir;
    use day_node::SocketState;
    use method_core::Method;
    use serde_json::json;
    use tokio::sync::oneshot;
    use utils_rs::default;
    use utils_rs::prelude::Res;
    use utils_rs::prelude::eyre;

    use crate::client::Mode;
    use crate::client::NodeClient;
    use crate::client::Reply;

    mod invite;

    fn connect(dir: &NodeDir) -> impl Future<Output = Res<NodeClient>> {
        NodeClient::connect(dir, day_node::CONNECT_DEADLINE)
    }

    /// A directory under `/tmp` rather than `$TMPDIR`: a socket named by a 64 character node id
    /// has ~35 bytes of directory to spare in `sun_path` on macOS, and `$TMPDIR` can be longer.
    pub(super) fn short_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("d")
            .tempdir_in("/tmp")
            .unwrap()
    }

    /// An initialized node whose socket directory is `<sandbox>/run`, so no test touches the
    /// real runtime directory.
    async fn new_node() -> (tempfile::TempDir, NodeDir) {
        let tmp = short_tempdir();
        let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
        dir.init().await.unwrap();
        (tmp, dir)
    }

    /// Waits until `peers` has a registered connection to the node `node_id`. It subscribes
    /// before it looks, so a connection that registers in between is an event it then sees.
    async fn connected_to(peers: &Peers, node_id: &str) {
        let mut events = peers.subscribe();
        loop {
            if peers
                .connected()
                .await
                .unwrap()
                .iter()
                .any(|peer| data_encoding::HEXLOWER.encode(peer.as_bytes()) == node_id)
            {
                return;
            }
            match events.recv().await {
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    panic!("the peers service stopped")
                }
            }
        }
    }

    /// A server served from inside the test process, stopped by [`TestServer::stop`].
    struct TestServer {
        shutdown: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<Res<()>>,
        /// The server's peers service, when its `node.json` configures one.
        peers: Option<Peers>,
        /// The address the server's TCP listener bound, when its `node.json` configures one.
        tcp: Option<std::net::SocketAddr>,
    }

    impl TestServer {
        /// Starts serving and returns once the socket accepts connections.
        async fn start(dir: &NodeDir) -> Self {
            let (ready_tx, ready_rx) = oneshot::channel();
            let (shutdown, shutdown_rx) = oneshot::channel::<()>();
            let dir = dir.clone();
            let task = tokio::spawn(async move {
                crate::cmds::serve::serve(
                    &dir,
                    |booted| {
                        ready_tx
                            .send((
                                booted.node().core.peers.clone(),
                                booted.node().listeners.tcp,
                            ))
                            .map_err(|_| eyre::eyre!("test is gone"))
                    },
                    async {
                        shutdown_rx
                            .await
                            .expect("the test stops the server by sending")
                    },
                )
                .await
            });
            let (peers, tcp) = match ready_rx.await {
                Ok(ready) => ready,
                Err(_) => panic!("the server failed before it was serving: {:?}", task.await),
            };
            Self {
                shutdown,
                task,
                peers,
                tcp,
            }
        }

        async fn stop(self) {
            self.shutdown.send(()).expect("the server is serving");
            self.task.await.unwrap().unwrap();
        }
    }

    async fn call(
        client: &NodeClient,
        nsid: &str,
        verb: method_core::HttpMethod,
        input: serde_json::Value,
    ) -> Reply {
        client.call_untyped(nsid, verb, &input).await.unwrap()
    }

    /// Untyped, because the wire is what these tests compare: an unclaimed NSID and input that is
    /// not the method's are refused by the router, which no typed call can send.
    ///
    /// Calls whose answers must not depend on how the node was reached: a query that succeeds, an
    /// operation nothing claims, and a real operation given input it must refuse.
    fn calls() -> Vec<(&'static str, method_core::HttpMethod, serde_json::Value)> {
        use method_core::HttpMethod::Post;
        vec![
            (ListNodules::XRPC.nsid, ListNodules::XRPC.method, json!({})),
            ("org.example.nothing.here", Post, json!({})),
            (
                big_cabinet_core::doc::CreateDoc::XRPC.nsid,
                Post,
                json!({"nonsense": true}),
            ),
        ]
    }

    /// A fresh node answers `listNodules` with only its own core cartridge's nodule, which the
    /// node installs at boot (ADR 053).
    async fn assert_fresh(client: &NodeClient) {
        let nodules = client.call(ListNodules {}).await.unwrap().nodules;
        assert_eq!(
            nodules
                .iter()
                .map(|nodule| nodule.cartridge_id.name.as_str())
                .collect::<Vec<_>>(),
            ["core"]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn init_then_status_in_process() {
        let (_tmp, dir) = new_node().await;
        let client = connect(&dir).await.unwrap();
        assert_eq!(client.mode(), Mode::InProcess);
        assert_eq!(client.socket_state(), SocketState::Absent);
        assert_fresh(&client).await;
        client.stop().await.unwrap();
        // Stopping released the node: it can be booted again by the next command.
        connect(&dir).await.unwrap().stop().await.unwrap();
    }

    /// Opening an existing node for one command migrates its identity but must not discard
    /// operator settings or bind the socket address reserved for `node start`. On Linux
    /// it also records which keyring took the seed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_migrates_the_seed_without_changing_server_settings() {
        let tmp = short_tempdir();
        let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
        std::fs::create_dir(dir.root()).unwrap();
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let seed = [97; 32];
        let settings = json!({
            "version": 1,
            "identity_seed": data_encoding::HEXLOWER.encode(&seed),
            "peers": {"bootstrap": [], "loopbackOnly": true},
            "relay": true,
            "listen": {"tcp": reserved.local_addr().unwrap()},
            "blobs": {"upload_hold_grace_secs": 90},
            "net": {"allow_host_loopback": true},
            "dev": {"allow_slot_takeover": true}
        });
        let path = dir.root().join("node.json");
        std::fs::write(&path, serde_json::to_vec(&settings).unwrap()).unwrap();

        let client = connect(&dir).await.unwrap();
        let info = crate::cmds::status::node_info(&client).await.unwrap();
        assert_eq!(info.node_id, big_node_core::node_id(&seed));
        assert!(info.peers.is_none());
        client.stop().await.unwrap();

        let mut expected = settings;
        expected.as_object_mut().unwrap().remove("identity_seed");
        expected["version"] = json!(2);
        expected["node_id"] = json!(info.node_id);
        if cfg!(target_os = "linux") {
            expected["credential_backend"] = json!("secret-service");
        }
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(persisted, expected);
        let secrets = secret_utils_rs::SecretStore::boot().await.unwrap();
        dir.delete_secrets(&secrets).await.unwrap();
        secrets.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_node_id_is_the_hive_individual() {
        let (_tmp, dir) = new_node().await;
        let lock = dir.try_lock(LockRole::Command).unwrap().unwrap();
        let booted = Booted::boot(
            &dir,
            lock,
            LockRole::Command,
            crate::client::empty_schemas().unwrap(),
        )
        .await
        .unwrap();
        let peer = booted.node().core.contact_card().await.id().to_bytes();
        assert_eq!(
            dir.settings().unwrap().node_id(),
            data_encoding::HEXLOWER.encode(&peer)
        );
        booted.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_same_calls_answer_the_same_in_process_and_over_the_server() {
        let (_tmp, dir) = new_node().await;
        let in_process = connect(&dir).await.unwrap();
        assert_eq!(in_process.mode(), Mode::InProcess);
        let mut local = Vec::new();
        for (nsid, verb, input) in calls() {
            local.push(call(&in_process, nsid, verb, input).await);
        }
        in_process.stop().await.unwrap();

        let server = TestServer::start(&dir).await;
        let over_socket = connect(&dir).await.unwrap();
        assert_eq!(over_socket.mode(), Mode::Serving);
        assert_eq!(over_socket.socket_state(), SocketState::Live);
        let mut remote = Vec::new();
        for (nsid, verb, input) in calls() {
            remote.push(call(&over_socket, nsid, verb, input).await);
        }
        over_socket.stop().await.unwrap();
        server.stop().await;

        // These are two boots, not two transports to the same live node. The reconciliation
        // heads describe the particular boot's observations, not the RPC response semantics.
        for reply in [&mut local[0], &mut remote[0]] {
            for nodule in reply.body["nodules"].as_array_mut().expect("nodule list") {
                let record = nodule.as_object_mut().expect("nodule record");
                for field in ["appliedHeads", "observedHeads"] {
                    assert!(record.remove(field).is_some_and(|heads| heads.is_array()));
                }
            }
        }
        assert_eq!(local, remote);
        assert_eq!(local[0].status, 200);
        assert_eq!(local[1].status, 404, "{:?}", local[1]);
        assert!(!local[2].is_success(), "{:?}", local[2]);
        assert_eq!(dir.probe_socket().await.unwrap(), SocketState::Absent);
    }

    /// A file put and read back, whole and by `Range`, is the same bytes whichever way the node
    /// is reached: streamed from and to files (ADR 042), never as JSON, so the in-process router
    /// and the server's socket carry the raw bodies alike.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_round_trips_as_raw_bytes_in_process_and_over_the_server() {
        use method_core::HttpMethod::Get;
        use method_core::HttpMethod::Post;

        use crate::client::Raw;
        const PUT: &str = "org.example.daybook.blobs.put";
        const READ: &str = "org.example.daybook.blobs.read";
        let (tmp, dir) = new_node().await;
        let upload = tmp.path().join("upload.bin");
        // Over the 64 KiB chunks a read yields, so it is several chunks long.
        let content: Vec<u8> = (0..300_000u32).map(|at| (at % 251) as u8).collect();
        std::fs::write(&upload, &content).unwrap();
        let round_trip = async |client: &NodeClient, name: &str| {
            let mint = async |scope: BlobsScope| {
                let minted = client
                    .call(MintBlobsCapability {
                        capability: None,
                        scope,
                        rights: big_cabinet_core::authority::Rights::USE,
                        subject: None,
                    })
                    .await
                    .unwrap();
                serde_json::to_value(minted.capability_id).unwrap()
            };
            let put = mint(BlobsScope {
                put: true,
                ..Default::default()
            })
            .await;
            let stored = client
                .call_untyped_bytes(
                    PUT,
                    Post,
                    &json!({ "capability": put }),
                    Raw {
                        upload: Some(&upload),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(stored.status, 200, "{stored:?}");
            assert_eq!(stored.body["lengthOctets"], content.len());
            let blob_id: big_blobs_core::BlobId =
                serde_json::from_value(stored.body["blobId"].clone()).unwrap();
            let read = mint(BlobsScope {
                read: [blob_id].into(),
                ..Default::default()
            })
            .await;
            let params = json!({ "capability": read, "blobId": blob_id });
            let whole = tmp.path().join(format!("{name}-whole.bin"));
            let reply = client
                .call_untyped_bytes(
                    READ,
                    Get,
                    &params,
                    Raw {
                        download: Some(&whole),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(reply.status, 200, "{reply:?}");
            assert_eq!(reply.body["octets"], content.len());
            assert!(std::fs::read(&whole).unwrap() == content);
            let part = tmp.path().join(format!("{name}-part.bin"));
            let reply = client
                .call_untyped_bytes(
                    READ,
                    Get,
                    &params,
                    Raw {
                        range: Some("bytes=70000-70099"),
                        download: Some(&part),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(reply.status, 206, "{reply:?}");
            assert_eq!(
                reply.body["contentRange"],
                format!("bytes 70000-70099/{}", content.len())
            );
            assert_eq!(std::fs::read(&part).unwrap(), &content[70_000..70_100]);
            stored.body
        };
        let in_process = connect(&dir).await.unwrap();
        let local = round_trip(&in_process, "in-process").await;
        in_process.stop().await.unwrap();

        let server = TestServer::start(&dir).await;
        let over_socket = connect(&dir).await.unwrap();
        assert_eq!(over_socket.mode(), Mode::Serving);
        let remote = round_trip(&over_socket, "socket").await;
        over_socket.stop().await.unwrap();
        server.stop().await;
        // The node's answer is the content's own id, however the bytes arrived.
        assert_eq!(local, remote);
    }

    /// `day intxt` drives a library written against the typed service client, so [`NodeXrpc`]
    /// carries its requests either way the node is reached. An intxt made by a command that held
    /// the node is found, without its id, over the socket of a server that booted the node again.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_intxt_made_in_process_is_found_over_the_socket() {
        use big_cabinet_core::doc::CommandId;
        use intxt_core::generic::Title;
        use intxt_nodule::Native;

        use crate::client::NodeXrpc;

        let title = |title: &str| Title {
            title: title.to_owned(),
            description: None,
            extra: default(),
        };
        let command = |name: &str| CommandId::try_from(name.to_owned()).unwrap();
        let (_tmp, dir) = new_node().await;

        let client = Arc::new(connect(&dir).await.unwrap());
        assert_eq!(client.mode(), Mode::InProcess);
        let native = Native::new(NodeXrpc(Arc::clone(&client)));
        native.install().await.unwrap();
        let (first, index) = native
            .create(title("first"), command("first"))
            .await
            .unwrap();
        drop(native);
        Arc::into_inner(client).unwrap().stop().await.unwrap();

        let server = TestServer::start(&dir).await;
        let client = Arc::new(connect(&dir).await.unwrap());
        assert_eq!(client.mode(), Mode::Serving);
        let native = Native::new(NodeXrpc(Arc::clone(&client)));
        let found = native.list().await.unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].0.drawer, first);
        let (found_index, read) = found[0].1.as_ref().unwrap();
        assert_eq!((found_index, read.title.title.as_str()), (&index, "first"));
        // The records stayed installed across the boots, so a create over the socket goes through.
        let (second, _) = native
            .create(title("second"), command("second"))
            .await
            .unwrap();
        let titles: Vec<_> = native
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|(root, index)| (root.drawer, index.unwrap().1.title.title))
            .collect();
        assert_eq!(titles.len(), 2);
        assert!(titles.contains(&(first, "first".to_owned())));
        assert!(titles.contains(&(second, "second".to_owned())));
        drop(native);
        Arc::into_inner(client).unwrap().stop().await.unwrap();
        server.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_socket_is_detected_then_replaced_by_the_next_server() {
        let (_tmp, dir) = new_node().await;
        dir.ensure_run_dir().unwrap();
        // A socket file nothing listens on: bind, then close without unlinking.
        drop(std::os::unix::net::UnixListener::bind(dir.socket_path().unwrap()).unwrap());
        assert_eq!(dir.probe_socket().await.unwrap(), SocketState::Stale);

        // A command falls back to its own node and says why.
        let client = connect(&dir).await.unwrap();
        assert_eq!(client.mode(), Mode::InProcess);
        assert_eq!(client.socket_state(), SocketState::Stale);
        client.stop().await.unwrap();

        // A server takes the path over.
        let server = TestServer::start(&dir).await;
        assert_eq!(dir.probe_socket().await.unwrap(), SocketState::Live);
        server.stop().await;
        assert_eq!(dir.probe_socket().await.unwrap(), SocketState::Absent);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn something_that_is_not_a_socket_at_the_socket_path_is_an_error() {
        let (_tmp, dir) = new_node().await;
        dir.ensure_run_dir().unwrap();
        std::fs::write(dir.socket_path().unwrap(), b"not a socket").unwrap();
        let error = dir.probe_socket().await.unwrap_err();
        assert!(
            format!("{error:#}").contains("is not a socket"),
            "{error:#}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn one_process_at_a_time_boots_a_node() {
        let (_tmp, dir) = new_node().await;
        let server = TestServer::start(&dir).await;
        let held = dir.try_lock(LockRole::Command).unwrap().unwrap_err();
        assert_eq!(held.pid, Some(std::process::id()));
        // A second server is refused before it touches the node's storage.
        let error = crate::cmds::serve::serve(&dir, |_| Ok(()), async {})
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("already has the node"),
            "{error:#}"
        );
        server.stop().await;

        // A node booting elsewhere that never gets its socket up is waited for until the
        // deadline, not opened a second time.
        let booting = dir.try_lock(LockRole::Command).unwrap().unwrap();
        let Err(error) = NodeClient::connect(&dir, std::time::Duration::from_millis(200)).await
        else {
            panic!("a locked node must not be booted again");
        };
        assert!(
            format!("{error:#}").contains("stayed held by another process"),
            "{error:#}"
        );
        // The error names what the holder was waited on to do.
        assert!(
            format!("{error:#}").contains("did not serve its socket"),
            "{error:#}"
        );
        // Releasing the lock lets the thread that was waiting on it finish.
        drop(booting);
    }

    /// The deadline bounds waiting on another process. A command that finds the node free boots it
    /// however long that takes: its own slow boot on a loaded machine is not "held by another
    /// process".
    #[tokio::test(flavor = "multi_thread")]
    async fn the_deadline_does_not_bound_a_commands_own_boot() {
        let (_tmp, dir) = new_node().await;
        let client = NodeClient::connect(&dir, std::time::Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(client.mode(), Mode::InProcess);
        client.stop().await.unwrap();
    }

    /// A holder that has finished its command closes its listener while this client's connection
    /// is still waiting to be accepted. The client learns of it as a reset of its first request,
    /// not as a refused connect, and must wait for the lock like any other client of a leaving
    /// holder instead of failing its command.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_holder_that_resets_the_first_request_is_waited_out() {
        use std::io::Read;

        let (_tmp, dir) = new_node().await;
        let socket = dir.socket_path().unwrap();
        // The directory a holder makes for its socket: the node refuses to serve from one that
        // other users can reach.
        std::os::unix::fs::DirBuilderExt::mode(&mut std::fs::DirBuilder::new(), 0o700)
            .create(socket.parent().unwrap())
            .unwrap();
        let mut leaving = dir.try_lock(LockRole::Command).unwrap().unwrap();
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        leaving.serving().unwrap();
        let holder = std::thread::spawn(move || {
            loop {
                let (mut stream, _) = listener.accept().unwrap();
                // The socket probe connects and sends nothing. The request is the connection
                // that sends, and closing it with the rest of the request unread resets it.
                if stream.read(&mut [0]).unwrap() == 1 {
                    break;
                }
            }
            drop(listener);
            std::fs::remove_file(&socket).unwrap();
            drop(leaving);
        });
        let client = connect(&dir).await.unwrap();
        assert_eq!(client.mode(), Mode::InProcess);
        holder.join().unwrap();
        client.stop().await.unwrap();
    }

    /// Two commands at once: one boots the node and serves its socket, the other becomes its
    /// client instead of fighting for the lock, and both are answered.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_concurrent_commands_boot_the_node_once() {
        let (_tmp, dir) = new_node().await;
        let (first, second) = tokio::join!(connect(&dir), connect(&dir));
        let (first, second) = (first.unwrap(), second.unwrap());
        // The holder found no socket; the client found the holder's.
        let mut states = [first.socket_state(), second.socket_state()];
        states.sort_by_key(|state| matches!(state, SocketState::Live));
        assert_eq!(states, [SocketState::Absent, SocketState::Live]);
        for client in [&first, &second] {
            assert_fresh(client).await;
        }
        let (holder, client) = if first.socket_state() == SocketState::Live {
            (second, first)
        } else {
            (first, second)
        };

        // The holder's command is over, but its client is still connected: the node stays up
        // and keeps answering until the client goes.
        let holder_stopped = tokio::spawn(holder.stop());
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!holder_stopped.is_finished());
        assert_fresh(&client).await;
        client.stop().await.unwrap();
        holder_stopped.await.unwrap().unwrap();
        assert_eq!(dir.probe_socket().await.unwrap(), SocketState::Absent);
        // And the node is free for the next command.
        connect(&dir).await.unwrap().stop().await.unwrap();
    }

    /// `node start` against a node a command has open waits for the command, instead of refusing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_waits_for_a_command_that_has_the_node_open() {
        let (_tmp, dir) = new_node().await;
        let holder = connect(&dir).await.unwrap();
        let (ready, serving) = oneshot::channel();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn({
            let dir = dir.clone();
            async move {
                crate::cmds::serve::serve(
                    &dir,
                    |_| {
                        ready.send(()).expect("the test waits for readiness");
                        Ok(())
                    },
                    async {
                        stopped.await.expect("the test stops the server by sending");
                    },
                )
                .await
            }
        });
        holder.stop().await.unwrap();
        serving
            .await
            .expect("the server booted once the command finished");
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    /// A command that arrives while the holder is still booting waits for the socket, and is
    /// answered once it is up.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_arriving_during_boot_waits_for_the_socket() {
        let (_tmp, dir) = new_node().await;
        let booting = dir.try_lock(LockRole::Command).unwrap().unwrap();
        let arriving = tokio::spawn({
            let dir = dir.clone();
            async move { connect(&dir).await }
        });
        // The arrival blocks on the boot lock while the holder boots.
        let holder = Booted::boot(
            &dir,
            booting,
            LockRole::Command,
            crate::client::empty_schemas().unwrap(),
        )
        .await
        .unwrap();
        let client = arriving.await.unwrap().unwrap();
        assert_eq!(client.socket_state(), SocketState::Live);
        assert_fresh(&client).await;
        client.stop().await.unwrap();
        holder.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn init_refuses_an_existing_node_and_leaves_it_alone() {
        let (_tmp, dir) = new_node().await;
        let before = dir.settings().unwrap().node_id();
        assert!(dir.init().await.is_err());
        assert_eq!(dir.settings().unwrap().node_id(), before);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_socket_path_too_long_for_sun_path_is_refused() {
        let (tmp, _) = new_node().await;
        let long = NodeDir::with_socket_dir(
            tmp.path().join("node"),
            std::path::PathBuf::from("/tmp").join("x".repeat(120)),
        );
        let error = long.socket_path().unwrap_err();
        assert!(format!("{error:#}").contains("longer than a Unix socket path"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_socket_is_named_by_the_node_id_in_the_runtime_directory() {
        let (tmp, dir) = new_node().await;
        assert_eq!(
            dir.socket_path().unwrap(),
            tmp.path()
                .join("run")
                .join(format!("{}.sock", dir.settings().unwrap().node_id()))
        );
        // The node directory is not where the socket goes, so a long node path is fine.
        let far =
            NodeDir::with_socket_dir(tmp.path().join("x".repeat(200)), tmp.path().join("run"));
        far.init().await.unwrap();
        far.socket_path().unwrap();
    }

    /// A directory that is not the user's own is refused as a socket directory, whoever made
    /// it: here, one other users can enter.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_socket_directory_other_users_can_enter_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let (tmp, dir) = new_node().await;
        let run = tmp.path().join("run");
        std::fs::create_dir(&run).unwrap();
        std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o755)).unwrap();
        let error = dir.ensure_run_dir().unwrap_err();
        assert!(
            format!("{error:#}").contains("accessible to other users"),
            "{error:#}"
        );
    }

    /// Two nodes on one machine (one keyring, one runtime directory) get entries and sockets of
    /// their own: each server is live at its own path, and deleting one node's keyring entries
    /// removes exactly one entry and leaves the other node's.
    #[tokio::test(flavor = "multi_thread")]
    async fn two_nodes_on_one_machine_have_distinct_sockets_and_keyring_entries() {
        let tmp = short_tempdir();
        let first = NodeDir::with_socket_dir(tmp.path().join("first"), tmp.path().join("run"));
        let second = NodeDir::with_socket_dir(tmp.path().join("second"), tmp.path().join("run"));
        first.init().await.unwrap();
        second.init().await.unwrap();
        assert_ne!(first.socket_path().unwrap(), second.socket_path().unwrap());
        assert_eq!(
            first.socket_path().unwrap().parent(),
            second.socket_path().unwrap().parent()
        );

        let (first_server, second_server) = (
            TestServer::start(&first).await,
            TestServer::start(&second).await,
        );
        assert_eq!(first.probe_socket().await.unwrap(), SocketState::Live);
        assert_eq!(second.probe_socket().await.unwrap(), SocketState::Live);
        first_server.stop().await;
        second_server.stop().await;

        // The mock keyring is process-wide, as the platform keyring is machine-wide.
        let secrets = secret_utils_rs::SecretStore::boot().await.unwrap();
        for dir in [&first, &second] {
            let seed = dir.settings().unwrap().seed(&secrets).await.unwrap();
            let removed = dir.delete_secrets(&secrets).await.unwrap();
            assert!(
                removed >= 2,
                "the identity seed and the authority's wrapping key go at least: {removed}"
            );
            assert_eq!(
                big_node_core::delete_secrets(&secrets, &seed, None)
                    .await
                    .unwrap(),
                0
            );
        }
        secrets.stop().await.unwrap();
    }

    /// A server whose `node.json` has `listen.tcp` serves XRPC there. TCP carries no peer
    /// credential, so a request without a bearer is refused as unauthenticated rather than
    /// admitted as the operator, as the Unix socket admits its own uid.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_listens_on_its_configured_tcp_address_and_refuses_anonymous_calls() {
        let (_tmp, dir) = new_node().await;
        dir.update_settings(|settings| {
            settings.listen.tcp = Some("127.0.0.1:0".parse().unwrap());
            Ok(())
        })
        .await
        .unwrap();
        let server = TestServer::start(&dir).await;
        let address = server
            .tcp
            .expect("the server binds its configured TCP address");
        assert_ne!(address.port(), 0, "the bound address names the picked port");
        let response = reqwest::get(format!(
            "http://{address}/xrpc/{}",
            big_node_core::GET_NODE_INFO
        ))
        .await
        .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
        server.stop().await;
        let secrets = secret_utils_rs::SecretStore::boot().await.unwrap();
        dir.delete_secrets(&secrets).await.unwrap();
        secrets.stop().await.unwrap();
    }

    /// A server whose `node.json` lists a bootstrap peer dials it at start, with no command
    /// issued. Everything is learned through the node's own operations over the sockets: the
    /// dialed node's address from its `getNodeInfo`, and both ends then report each other as
    /// connected. Waiting is on the peers service's events.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_dials_its_bootstrap_peer_and_both_report_the_connection() {
        let loopback = async |dir: &NodeDir| {
            dir.update_settings(|settings| {
                settings.peers = Some(day_node::PeerSettings {
                    loopback_only: true,
                    ..default()
                });
                Ok(())
            })
            .await
            .unwrap();
        };
        let (_dialed_tmp, dialed_dir) = new_node().await;
        loopback(&dialed_dir).await;
        let dialed = TestServer::start(&dialed_dir).await;
        let dialed_client = connect(&dialed_dir).await.unwrap();
        assert_eq!(dialed_client.mode(), Mode::Serving);
        let dialed_info = crate::cmds::status::node_info(&dialed_client)
            .await
            .unwrap();
        assert_eq!(
            dialed_info.node_id,
            dialed_dir.settings().unwrap().node_id()
        );
        assert!(dialed_info.peers.as_ref().unwrap().connected.is_empty());

        let (_dialer_tmp, dialer_dir) = new_node().await;
        loopback(&dialer_dir).await;
        let address = dialed_info.peers.unwrap().address;
        assert!(
            dialer_dir
                .update_settings(|settings| settings
                    .peers
                    .as_mut()
                    .unwrap()
                    .add_bootstrap(&address))
                .await
                .unwrap()
        );
        // The same endpoint again replaces its entry instead of adding a second.
        assert!(
            !dialer_dir
                .update_settings(|settings| settings
                    .peers
                    .as_mut()
                    .unwrap()
                    .add_bootstrap(&address))
                .await
                .unwrap()
        );
        assert_eq!(
            dialer_dir.settings().unwrap().peers.unwrap().bootstrap,
            [address]
        );
        let dialer = TestServer::start(&dialer_dir).await;
        let dialer_id = dialer_dir.settings().unwrap().node_id();
        connected_to(dialer.peers.as_ref().unwrap(), &dialed_info.node_id).await;
        connected_to(dialed.peers.as_ref().unwrap(), &dialer_id).await;

        let dialer_client = connect(&dialer_dir).await.unwrap();
        let from_dialer = crate::cmds::status::node_info(&dialer_client)
            .await
            .unwrap();
        assert_eq!(from_dialer.peers.unwrap().connected, [dialed_info.node_id]);
        let from_dialed = crate::cmds::status::node_info(&dialed_client)
            .await
            .unwrap();
        assert_eq!(from_dialed.peers.unwrap().connected, [dialer_id]);

        dialer_client.stop().await.unwrap();
        dialed_client.stop().await.unwrap();
        dialer.stop().await;
        dialed.stop().await;
        let secrets = secret_utils_rs::SecretStore::boot().await.unwrap();
        for dir in [&dialer_dir, &dialed_dir] {
            dir.delete_secrets(&secrets).await.unwrap();
        }
        secrets.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_invalid_bootstrap_ticket_is_refused_and_writes_nothing() {
        let (_tmp, dir) = new_node().await;
        let error = dir
            .update_settings(|settings| {
                settings
                    .peers
                    .get_or_insert_with(default)
                    .add_bootstrap("not a ticket")
            })
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("is not a node ticket"));
        assert!(
            dir.settings().unwrap().peers.is_none(),
            "nothing was written"
        );
    }

    /// The transport relay list records the upstream Iroh relay once, refuses an invalid URL
    /// without writing a `peers` section, and its peers config carries the relay into the boot.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transport_relay_is_validated_deduplicated_and_reaches_the_peers_config() {
        let (_tmp, dir) = new_node().await;
        let error = dir
            .update_settings(|settings| {
                settings
                    .peers
                    .get_or_insert_with(default)
                    .add_relay("not a relay URL")
            })
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("is not a relay URL"));
        assert!(
            dir.settings().unwrap().peers.is_none(),
            "nothing was written"
        );

        assert!(
            dir.update_settings(|settings| {
                settings
                    .peers
                    .get_or_insert_with(default)
                    .add_relay("https://relay.example.org")
            })
            .await
            .unwrap()
        );
        assert!(
            !dir.update_settings(|settings| {
                settings
                    .peers
                    .as_mut()
                    .unwrap()
                    .add_relay("https://relay.example.org")
            })
            .await
            .unwrap(),
            "adding the same relay again must not change the list"
        );
        let peers = dir.settings().unwrap().peers.unwrap();
        assert_eq!(peers.relays, ["https://relay.example.org"]);
        let config = peers.peers_config().unwrap();
        assert_eq!(
            config
                .relays
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["https://relay.example.org/"]
        );
    }
}

mod blackbox {
    use std::path::Path;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::OnceLock;

    use serde_json::json;
    use trycmd::TestCases;

    /// The built `day` binary. Cargo does not build a package's binary for its own unit tests
    /// (only for integration tests, which this repo avoids), so it must be built first with
    /// `cargo build -p day_cli`. A binary older than the CLI's own sources is refused: running
    /// the cases against it would test yesterday's code.
    fn day_bin() -> &'static Path {
        static BIN: OnceLock<PathBuf> = OnceLock::new();
        BIN.get_or_init(|| {
            let target_dir = std::env::var_os("CARGO_TARGET_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"));
            let bin = target_dir.join("debug/day");
            let built = std::fs::metadata(&bin)
                .unwrap_or_else(|_| {
                    panic!(
                        "the blackbox tests need the built binary at {}; run `cargo build -p day_cli` first",
                        bin.display()
                    )
                })
                .modified()
                .unwrap();
            let mut sources = vec![PathBuf::from(env!("CARGO_MANIFEST_DIR"))];
            while let Some(path) = sources.pop() {
                for entry in std::fs::read_dir(&path).unwrap() {
                    let entry = entry.unwrap();
                    if entry.file_type().unwrap().is_dir() {
                        sources.push(entry.path());
                    } else if entry.path().extension().is_some_and(|ext| ext == "rs") {
                        let modified = entry.metadata().unwrap().modified().unwrap();
                        assert!(
                            modified <= built,
                            "{} is newer than {}; run `cargo build -p day_cli` first",
                            entry.path().display(),
                            bin.display()
                        );
                    }
                }
            }
            bin
        })
    }

    /// One case's private world: its node (`<sandbox>/node`) and its runtime directory
    /// (`<sandbox>/run`, where the server puts its socket, as `XDG_RUNTIME_DIR` would). The node
    /// is booted by the real binary, so it leaves entries in the platform keyring; they are
    /// deleted when the sandbox is dropped, whether the case passed or panicked.
    struct Sandbox {
        tmp: tempfile::TempDir,
    }

    impl Sandbox {
        fn new() -> Self {
            Self {
                tmp: super::library::short_tempdir(),
            }
        }

        fn node(&self) -> PathBuf {
            self.tmp.path().join("node")
        }

        fn runtime_dir(&self) -> PathBuf {
            self.tmp.path().join("run")
        }

        /// The node's socket, from its id: `<runtime dir>/day/<node id>.sock`.
        fn socket(&self) -> PathBuf {
            let id = day_node::NodeDir::new(self.node())
                .settings()
                .unwrap()
                .node_id();
            self.runtime_dir().join("day").join(format!("{id}.sock"))
        }

        fn suite(&self) -> TestCases {
            let suite = TestCases::new();
            // The CLI resolves the node from DAY_NODE (cwd is ignored): every case gets a node
            // of its own, so cases are isolated from each other and from the default data
            // directory. Its socket goes to this sandbox's runtime directory, not the real one.
            suite.env("DAY_NODE", self.node().to_string_lossy().into_owned());
            suite.env(
                "XDG_RUNTIME_DIR",
                self.runtime_dir().to_string_lossy().into_owned(),
            );
            // The binary's absolute path for `sh -c` steps, which cannot resolve it through
            // trycmd.
            suite.env("DAY", day_bin().to_string_lossy().into_owned());
            // `day` on PATH as the operator has it: capture's `post-rewrite` hook execs `day` by
            // name, so a real `git commit --amend` in a case records through the hook.
            let bin_dir = day_bin()
                .parent()
                .expect("the day binary is in a directory");
            let path = std::env::var_os("PATH").unwrap_or_default();
            suite.env(
                "PATH",
                format!("{}:{}", bin_dir.display(), path.to_string_lossy()),
            );
            // Success is reported on stdout; tracing goes to stderr and is silenced suite-wide so
            // snapshots assert real output, while errors still surface.
            suite.env("RUST_LOG", "error");
            suite.env("NO_COLOR", "1");
            suite.register_bin("day", trycmd::schema::Bin::Path(day_bin().to_owned()));
            suite.register_bin("sh", trycmd::schema::Bin::Path("/bin/sh".into()));
            suite
        }

        /// A `day` invocation against this sandbox's node and runtime directory.
        fn day(&self, args: &[&str]) -> std::process::Output {
            Command::new(day_bin())
                .env("RUST_LOG", "error")
                .env("NO_COLOR", "1")
                .env("XDG_RUNTIME_DIR", self.runtime_dir())
                .arg("--node")
                .arg(self.node())
                .args(args)
                .output()
                .unwrap()
        }
    }

    impl Drop for Sandbox {
        fn drop(&mut self) {
            // A node whose settings do not parse (a case that corrupts them on purpose) never
            // booted, so it owns no keyring entries.
            if day_node::NodeDir::new(self.node()).settings().is_err() {
                return;
            }
            // The test process's `SecretStore::boot` is the in-memory mock (the dev-dependency
            // turns `test-support` on); the binary used the platform keyring.
            // `enable_all`: the secret store's sqlite pool spawns its idle-eviction task on the
            // current runtime, and that task needs the timer driver a bare builder leaves off.
            let cleaned = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let dir = day_node::NodeDir::new(self.node());
                    #[cfg(target_os = "linux")]
                    let secrets = dir.settings()?.backend()?.open_platform().await?;
                    #[cfg(not(target_os = "linux"))]
                    let secrets = secret_utils_rs::SecretStore::boot_platform().await?;
                    dir.delete_secrets(&secrets).await?;
                    secrets.stop().await
                });
            match cleaned {
                Ok(()) => {}
                // A second panic while unwinding would abort and bury the case's own failure.
                Err(error) if std::thread::panicking() => {
                    eprintln!("deleting the sandbox node's keyring entries failed: {error:#}");
                }
                Err(error) => {
                    panic!("deleting the sandbox node's keyring entries failed: {error:#}")
                }
            }
        }
    }

    /// Runs every case in `dir`, each in a sandbox of its own, one after another.
    fn run_cases(dir: &str) {
        let mut cases: Vec<_> =
            std::fs::read_dir(format!("{}/tests/{dir}", env!("CARGO_MANIFEST_DIR")))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "md"))
                .collect();
        cases.sort();
        assert!(!cases.is_empty(), "no cases in tests/{dir}");
        for case in cases {
            // Only the Linux command tree includes `node pin-credentials`.
            #[cfg(not(target_os = "linux"))]
            let case = if case.ends_with("node/help.md") {
                case.with_file_name("non-linux/help.md")
            } else {
                case
            };
            let sandbox = Sandbox::new();
            sandbox.suite().case(&case).run();
        }
    }

    /// `node init`, `--help`, argument errors and completions: nothing that boots a node.
    #[test]
    fn node_cases() {
        run_cases("node");
    }

    /// `node status` and `exec` with no server: the command boots the node itself.
    #[test]
    fn in_process_cases() {
        run_cases("in_process");
    }

    /// `node start | status | stop` and the commands reaching the node over its socket.
    #[test]
    fn serve_cases() {
        run_cases("serve");
    }

    /// `intxt install | new | ls | show` over a server's socket. A directory and a test of their own,
    /// so that the cases in a directory, which run one after another, stay inside one test's time
    /// budget when the whole suite runs beside them.
    #[test]
    fn intxt_cases() {
        run_cases("intxt");
    }

    /// Two server boots, real Git hooks and a checkpoint recovery. Keep that sequence in one
    /// sandbox, but don't charge it to the same deadline as the independent Intxt cases.
    #[test]
    fn intxt_follow_cases() {
        run_cases("intxt_follow");
    }

    /// Parallel commands against one node (as a capture hook firing several times at once does)
    /// do not fight over the node lock: one boots it and serves the rest over its socket.
    #[test]
    fn parallel_commands_all_succeed() {
        let sandbox = Sandbox::new();
        assert!(sandbox.day(&["node", "init"]).status.success());
        let runs: Vec<_> = (0..4)
            .map(|_| {
                let mut command = Command::new(day_bin());
                command
                    .env("RUST_LOG", "error")
                    .env("NO_COLOR", "1")
                    .env("XDG_RUNTIME_DIR", sandbox.runtime_dir())
                    .arg("--node")
                    .arg(sandbox.node())
                    .args([
                        "exec",
                        "--get",
                        "org.example.daybook.cartridges.listCartridgeGrantRequests",
                    ])
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for run in runs {
            let output = run.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let answer: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(answer, json!({"requests": []}));
        }
        assert!(
            !sandbox.socket().exists(),
            "the last holder removed its socket"
        );
    }

    /// Output whose reader has gone away (`day exec ... | head`) ends the command with status 0
    /// and nothing on stderr: the broken pipe is not a failure and not a panic. The pipe's read
    /// end is closed before the command starts, so its first write fails with `EPIPE` however
    /// little it writes.
    #[test]
    fn a_closed_stdout_ends_the_command_quietly() {
        let sandbox = Sandbox::new();
        assert!(sandbox.day(&["node", "init"]).status.success());
        for args in [
            &["completions", "bash"][..],
            &["exec", "--get", "org.example.daybook.nodules.listNodules"],
        ] {
            let (reader, writer) = std::io::pipe().unwrap();
            drop(reader);
            let output = Command::new(day_bin())
                .env("RUST_LOG", "error")
                .env("NO_COLOR", "1")
                .env("XDG_RUNTIME_DIR", sandbox.runtime_dir())
                .arg("--node")
                .arg(sandbox.node())
                .args(args)
                .stdout(writer)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(0), "{args:?}: {stderr}");
            assert_eq!(stderr, "", "{args:?}");
        }
    }

    /// Tracing is the server's log: a command other than `node start` narrates nothing at the
    /// default level, and an explicit `RUST_LOG` brings the narration back.
    #[test]
    fn commands_log_only_warnings_unless_rust_log_says_otherwise() {
        let sandbox = Sandbox::new();
        assert!(sandbox.day(&["node", "init"]).status.success());
        let status = |rust_log: Option<&str>| {
            let mut command = Command::new(day_bin());
            command
                .env("NO_COLOR", "1")
                .env("XDG_RUNTIME_DIR", sandbox.runtime_dir())
                .arg("--node")
                .arg(sandbox.node())
                .args(["node", "status", "--json"]);
            match rust_log {
                Some(filter) => command.env("RUST_LOG", filter),
                None => command.env_remove("RUST_LOG"),
            };
            command.output().unwrap()
        };
        let quiet = status(None);
        assert_eq!(
            String::from_utf8_lossy(&quiet.stderr),
            "",
            "the default level shows nothing for a command that works"
        );
        let loud = status(Some("debug"));
        assert!(
            !loud.stderr.is_empty(),
            "RUST_LOG=debug is honoured over the command's default"
        );
    }

    /// Colour is for terminals: tracing written to a pipe carries no ANSI escapes even when
    /// `NO_COLOR` is not set (the formatter colours unconditionally unless it is told not to).
    #[test]
    fn tracing_to_a_pipe_carries_no_colour() {
        let sandbox = Sandbox::new();
        assert!(sandbox.day(&["node", "init"]).status.success());
        let output = Command::new(day_bin())
            .env("RUST_LOG", "debug")
            .env_remove("NO_COLOR")
            .env_remove("CLICOLOR_FORCE")
            .env("XDG_RUNTIME_DIR", sandbox.runtime_dir())
            .arg("--node")
            .arg(sandbox.node())
            .args(["node", "status", "--json"])
            .output()
            .unwrap();
        assert!(!output.stderr.is_empty(), "debug tracing reaches stderr");
        assert!(
            !output.stderr.contains(&0x1b),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// `--version` reports the build: the package version, then the commit it was built from
    /// (shadow-rs), while `-V` stays the one-line version.
    #[test]
    fn the_long_version_names_the_commit_and_the_build() {
        let sandbox = Sandbox::new();
        let long = sandbox.day(&["--version"]);
        let long = String::from_utf8_lossy(&long.stdout);
        assert!(long.starts_with("day "), "{long}");
        for field in ["branch:", "commit_hash:", "build_time:", "build_env:"] {
            assert!(long.contains(field), "no {field} in {long}");
        }
        let short = sandbox.day(&["-V"]);
        assert_eq!(String::from_utf8_lossy(&short.stdout).lines().count(), 1);
    }

    /// A server killed without cleaning up leaves a socket and no lock: every command still
    /// works, and `node stop` and `node start` clean up after it.
    #[test]
    fn a_killed_server_leaves_a_stale_socket_that_commands_survive() {
        let sandbox = Sandbox::new();
        let node = sandbox.node();
        let day = |args: &[&str]| sandbox.day(args);
        let text = |output: &std::process::Output| {
            String::from_utf8_lossy(&output.stdout).into_owned()
                + &String::from_utf8_lossy(&output.stderr)
        };
        assert!(day(&["node", "init"]).status.success());
        let started = day(&["node", "start", "--bg"]);
        assert!(started.status.success(), "{}", text(&started));
        // The lock records the holder's pid on its first line.
        let pid: u32 = std::fs::read_to_string(node.join("node.lock"))
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        // SAFETY: kill(2) takes plain integers.
        assert_eq!(
            unsafe { libc::kill(pid.try_into().unwrap(), libc::SIGKILL) },
            0
        );
        // The lock goes with the process; wait for that rather than for a timer.
        std::fs::File::open(node.join("node.lock"))
            .unwrap()
            .lock_shared()
            .unwrap();
        let socket = sandbox.socket();
        assert!(socket.exists());

        let node_status = day(&["node", "status"]);
        assert_eq!(node_status.status.code(), Some(3), "{}", text(&node_status));
        assert!(
            text(&node_status).contains("in-process"),
            "{}",
            text(&node_status)
        );
        assert!(
            text(&node_status).contains("(stale)"),
            "{}",
            text(&node_status)
        );

        // The command that found the stale socket held the node and replaced it with its own,
        // which it removed on exit.
        assert!(!socket.exists());
        drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());

        let stopped = day(&["node", "stop"]);
        assert!(stopped.status.success(), "{}", text(&stopped));
        assert!(
            text(&stopped).contains("removed its stale socket"),
            "{}",
            text(&stopped)
        );
        assert!(!socket.exists());

        // And a server can start over a stale socket too.
        assert!(day(&["node", "start", "--bg"]).status.success());
        let lock_again = std::fs::read_to_string(node.join("node.lock")).unwrap();
        assert_ne!(
            lock_again.lines().next().unwrap().parse::<u32>().unwrap(),
            pid
        );
        let stopped = day(&["node", "stop"]);
        assert!(stopped.status.success(), "{}", text(&stopped));
    }
}
