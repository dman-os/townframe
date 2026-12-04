//! The nodule half of the listeners suite: the echo nodule reached over the socket and TCP, and a
//! guest's egress to a local-only method. The guest
//! cartridge is built as in `nodule_wasm`.

use super::listeners::*;
use super::dispatch::narrowed;
use super::dispatch::operations;
use super::nodule_wasm::Spec;
use super::nodule_wasm::admit;
use super::nodule_wasm::caller;
use super::nodule_wasm::cartridge;
use super::nodule_wasm::guest_bytes;
use super::nodule_wasm::put;
use super::nodule_wasm::relay;
use super::nodule_wasm::set_enabled;
use super::nodule_wasm::set_operations;
use super::*;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Origin;
use big_cabinet_core::doc::DocsProtocol;
use method_core::Method;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_client_native_rs::XrpcClient;
use service_utils_rs::HttpMetadata;
use std::os::unix::fs::PermissionsExt;

/// A node with the echo nodule enabled, listening as `listeners` says.
async fn boot_listening(
    secrets: &Arc<SecretStore>,
    listeners: Listeners,
) -> (BigNode, StopToken, Spec) {
    boot_listening_requesting(secrets, listeners, &[]).await
}

/// [`boot_listening`] with the nodule requesting (optionally) each of `calls`, which its grant can
/// then cover.
async fn boot_listening_requesting(
    secrets: &Arc<SecretStore>,
    listeners: Listeners,
    calls: &[String],
) -> (BigNode, StopToken, Spec) {
    let bytes = guest_bytes();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let mut config = config(
        Arc::clone(secrets),
        sql,
    );
    config.listeners = listeners;
    let (node, stop) = BigNode::boot(config).await.unwrap();
    let spec = caller();
    put(&node, &bytes).await;
    admit(&node, cartridge(&spec, &bytes, calls)).await;
    set_enabled(&node, &spec, true).await;
    (node, stop, spec)
}

#[tokio::test]
async fn the_operator_reaches_built_in_and_nodule_operations_over_the_socket_without_a_token() {
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    // The node creates the missing parent of the socket, owner-only.
    let socket = directory.path().join("run/node.sock");
    let (node, stop, spec) = boot_listening(&secrets, unix(&socket)).await;
    assert_eq!(
        node.listeners.unix_socket.as_deref(),
        Some(socket.as_path())
    );
    assert_eq!(
        std::fs::metadata(socket.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    let client = XrpcClient::unix(&socket, MAX_RESPONSE).unwrap();

    let docs = Client::new(Transport::<DocsProtocol>::remote(client.clone()));
    let receipt = create_note(&node, &docs, HttpMetadata::default())
        .await
        .unwrap();
    let stored = read(&node, &receipt.doc_id).await;
    assert!(matches!(
        &stored.datums[&key()],
        DatumRead::Accepted { value, .. } if value["value"] == "over http"
    ));

    let (status, echoed) = post(&client, &spec.echo(), None, json!({ "n": 7 })).await;
    assert_eq!(status, 200, "{echoed}");
    assert_eq!(echoed["input"], json!({ "n": 7 }), "{echoed}");

    // An operation nothing claims is unknown to the one router, not a transport failure.
    let (status, body) = post(&client, "org.example.nothing.here", None, json!({})).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (404, Some("UnknownMethod"))
    );
    shutdown(node, stop).await;
    assert!(!socket.exists());
}

#[tokio::test]
async fn a_token_narrows_a_socket_connection_to_its_scope() {
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("run/node.sock");
    let (node, stop, spec) = boot_listening(&secrets, unix(&socket)).await;
    let client = XrpcClient::unix(&socket, MAX_RESPONSE).unwrap();
    let token = narrowed(&node, operations(&[&spec.echo()])).await;

    let (status, echoed) = post(&client, &spec.echo(), Some(token), json!({ "n": 1 })).await;
    assert_eq!(status, 200, "{echoed}");
    // The same uid, so the operator without a token could create the document. The token
    // narrows it: docs operations are outside its scope and denied before the service runs.
    let docs = Client::new(Transport::<DocsProtocol>::remote(client.clone()));
    let denied = create_note(&node, &docs, token.metadata()).await;
    let Err(denied) = denied else {
        panic!("a token without docs scope must not create a document");
    };
    assert!(format!("{denied:?}").contains("403"), "{denied:?}");
    let (status, body) = post(&client, CreateDoc::XRPC.nsid, Some(token), json!({})).await;
    assert_eq!((status, body["error"].as_str()), (403, Some("Forbidden")));
    let (status, _) = post(&client, CreateDoc::XRPC.nsid, None, json!({})).await;
    assert_ne!(status, 403, "without a token the operator is not narrowed");
    shutdown(node, stop).await;
}

#[cfg(unix)]
#[tokio::test]
async fn tcp_admits_only_the_capability_each_request_presents() {
    let secrets = secrets().await;
    let (node, stop, spec) = boot_listening(&secrets, tcp()).await;
    assert_ne!(node.listeners.tcp.unwrap().port(), 0);
    let client = tcp_client(&node);
    let operator = Authorization::identity(node.core.authority.root);

    let (status, body) = post(&client, &spec.echo(), None, json!({})).await;
    assert_eq!(
        (status, body["error"].as_str()),
        (401, Some("AuthenticationRequired"))
    );
    let malformed = client
        .http_client()
        .post(
            client
                .base_url()
                .join(&format!("xrpc/{}", spec.echo()))
                .unwrap(),
        )
        .header("authorization", "Bearer not-a-token")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(malformed.status().as_u16(), 401);

    let (status, echoed) = post(&client, &spec.echo(), Some(operator), json!({ "n": 2 })).await;
    assert_eq!(status, 200, "{echoed}");
    let narrow = narrowed(&node, operations(&[&spec.echo()])).await;
    assert_eq!(
        post(&client, &spec.echo(), Some(narrow), json!({})).await.0,
        200
    );
    let (status, body) = post(&client, CreateDoc::XRPC.nsid, Some(narrow), json!({})).await;
    assert_eq!((status, body["error"].as_str()), (403, Some("Forbidden")));
    // A capability the node never minted is no capability at all.
    let forged = Authorization::identity(CapId::new_random());
    assert_eq!(
        post(&client, &spec.echo(), Some(forged), json!({})).await.0,
        403
    );
    shutdown(node, stop).await;
}

#[tokio::test]
async fn draining_closes_the_listener_first_and_keeps_the_clients_it_had_accepted() {
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("run/node.sock");
    let (node, stop, spec) = boot_listening(&secrets, unix(&socket)).await;
    let clients = node
        .unix_clients
        .as_ref()
        .expect("the socket listener runs");

    // A client with a request answered holds an accepted, counted connection.
    let client = XrpcClient::unix(&socket, MAX_RESPONSE).unwrap();
    let (status, _) = post(&client, &spec.echo(), None, json!({ "n": 1 })).await;
    assert_eq!(status, 200);

    clients.close_listener().await.unwrap();
    // Closed means refused for a newcomer, while the accepted client is still served.
    let refused = tokio::net::UnixStream::connect(&socket).await.unwrap_err();
    assert!(
        matches!(
            refused.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
        ),
        "{refused:?}"
    );
    let (status, _) = post(&client, &spec.echo(), None, json!({ "n": 2 })).await;
    assert_eq!(status, 200);

    // Idle once the last client has gone.
    drop(client);
    clients.wait_until_idle().await.unwrap();

    shutdown(node, stop).await;
}


/// A local-only method (ADR 042 §3) is refused to a nodule's egress, even when the nodule is
/// serving a call that was itself local. (The socket and TCP half is `listeners.rs`.)
#[tokio::test]
async fn a_local_only_method_is_refused_to_a_guest() {
    const NSID: &str = "org.example.local.only";
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("run/node.sock");
    let (node, stop, spec) =
        boot_listening_requesting(&secrets, unix(&socket), &[NSID.to_owned()]).await;
    register_local_only(&node);
    set_operations(
        &node,
        &spec,
        DispatchScope {
            operations: [NSID.to_owned()].into(),
            ..Default::default()
        },
    )
    .await;
    let relayed = relay(
        &node,
        &spec,
        NSID,
        None,
        InvocationContext {
            origin: Origin::Embedded,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(relayed["status"], 403, "{relayed}");
    assert_eq!(relayed["body"]["error"], "LocalOnly", "{relayed}");
    shutdown(node, stop).await;
}
