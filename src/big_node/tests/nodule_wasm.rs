//! A real Wasm handler (`test_nodule_guest`) hosted by the node's `big_nodule_wasm` executor,
//! driven through dispatch the way an operator would: the handler bytes go into the blob store,
//! the nodule is admitted and enabled, and `org.example.test.*` operations are invoked.
//!
//! Needs the guest component, built with
//! `cargo build --manifest-path src/wasm_utils_rs/Cargo.toml -p test_nodule_guest --target wasm32-wasip3 --release`.

use std::collections::BTreeMap;
use std::time::Duration;

use big_cabinet_core::DatumPin;
use big_cartridges_core::Cartridge;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::ComponentExport;
use big_cartridges_core::Nodule;
use big_cartridges_core::Permbind;
use big_cartridges_core::PermbindDatum;
use big_cartridges_core::PermbindMethod;
use big_cartridges_core::Routine;
use big_cartridges_core::RoutineImpl;
use big_cartridges_core::RoutineUse;
use big_cartridges_core::config::Component;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::config::NetTarget;
use big_cartridges_core::example_cartridge;
use big_cartridges_core::protocol::ClearCartridgeConfig;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::SetCartridgeGrant;
use big_cartridges_core::registry::version_pin;
use big_cartridges_core::test_support::FixtureCartridge;
use big_dispatch_core::Body;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::HttpForm;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Invoke;
use big_dispatch_core::NotReadyReason;
use big_dispatch_core::Readiness;
use big_nodule_core::protocol::GetNodule;
use big_nodule_core::protocol::NoduleRecord;
use method_core::ByteBody;
use method_core::Method;
use service_utils_rs::ClientError;
use service_utils_rs::TraceContext;

use super::*;

/// One nodule running the test guest: the guest serves `echo` and `relay` under whatever
/// authority the nodule owns, so the same component stands in for several nodules.
pub(super) struct Spec {
    cartridge: CartridgeId,
    pub(super) authority: &'static str,
}

impl Spec {
    pub(super) fn echo(&self) -> String {
        format!("{}.echo", self.authority)
    }

    pub(super) fn config(&self) -> String {
        format!("{}.config", self.authority)
    }

    fn relay(&self) -> String {
        format!("{}.relay", self.authority)
    }

    pub(super) fn put(&self) -> String {
        format!("{}.put", self.authority)
    }

    pub(super) fn read(&self) -> String {
        format!("{}.read", self.authority)
    }

    /// Served by the guest: sends the request `{ url, method?, headers? }` it is given to the URL.
    fn fetch(&self) -> String {
        format!("{}.fetch", self.authority)
    }

    /// Served by the guest: opens an actor under the nodule's own actor and narrows its docs
    /// handle onto it, through dispatch.
    fn adopt(&self) -> String {
        format!("{}.adopt", self.authority)
    }

    /// Served by the guest: consumes a byte body and reports the chunks it saw.
    fn ingest(&self) -> String {
        format!("{}.ingest", self.authority)
    }

    /// Served by the guest: answers a multi-chunk byte body.
    fn emit(&self) -> String {
        format!("{}.emit", self.authority)
    }

    /// Served by the guest: reads a file of its working mount, or tries to open it for writing.
    fn readfile(&self) -> String {
        format!("{}.readfile", self.authority)
    }

    /// Served by the guest: panics, which traps the guest.
    fn panic(&self) -> String {
        format!("{}.panic", self.authority)
    }

    /// Implemented by the nodule but not served by the guest, which answers 404 for it.
    fn absent(&self) -> String {
        format!("{}.absent", self.authority)
    }
}

pub(super) fn caller() -> Spec {
    Spec {
        cartridge: example_cartridge!("wasm-test").parse().unwrap(),
        authority: "org.example.test",
    }
}

fn callee() -> Spec {
    Spec {
        cartridge: example_cartridge!("wasm-callee").parse().unwrap(),
        authority: "org.example.callee",
    }
}

pub(super) fn guest_bytes() -> Vec<u8> {
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../src/wasm_utils_rs/target")
        });
    let path = target_dir.join("wasm32-wasip3/release/test_nodule_guest.wasm");
    assert!(
        path.is_file(),
        "{} not found; build with `cargo build --locked --manifest-path src/wasm_utils_rs/Cargo.toml --release --target wasm32-wasip3 -p test_nodule_guest`",
        path.display()
    );
    std::fs::read(path).unwrap()
}

fn procedure(nsid: &str) -> Value {
    json!({
        "lexicon": 1,
        "id": nsid,
        "defs": { "main": {
            "type": "procedure",
            "input": {
                "encoding": "application/json",
                "schema": { "type": "object", "properties": {} }
            },
            "output": {
                "encoding": "application/json",
                "schema": { "type": "object", "properties": {} }
            }
        }}
    })
}
/// A procedure with a byte (`*/*`) input and the given output encoding. As in atproto, a byte
/// encoding has no `schema`; the guest's blob capability and blob id ride in `parameters`.
fn bytes_procedure(nsid: &str, output: &str, parameters: &[&str]) -> Value {
    let output = if output == "application/json" {
        json!({
            "encoding": output,
            "schema": { "type": "object", "properties": {} }
        })
    } else {
        json!({ "encoding": output })
    };
    let mut main = json!({
        "type": "procedure",
        "input": { "encoding": "*/*" },
        "output": output,
    });
    if !parameters.is_empty() {
        main["parameters"] = json!({
            "type": "params",
            "required": parameters,
            "properties": parameters
                .iter()
                .map(|name| ((*name).to_owned(), json!({"type": "string"})))
                .collect::<serde_json::Map<_, _>>(),
        });
    }
    json!({ "lexicon": 1, "id": nsid, "defs": { "main": main } })
}
fn setting(nsid: &str) -> Value {
    json!({
        "lexicon": 1,
        "id": nsid,
        "defs": {
            "main": {
                "type": "object",
                "properties": {}
            }
        }
    })
}

/// The cartridge whose nodule declares `spec.authority`'s three operations, implements them through
/// the component `bytes`, and requests each of `calls` (operations of another nodule it
/// relays to). The requests are optional: the nodule runs before its grant, and the tests
/// exercise what the grant then permits.
pub(super) fn cartridge(spec: &Spec, bytes: &[u8], calls: &[String]) -> FixtureCartridge {
    cartridge_requiring(
        spec,
        bytes,
        calls
            .iter()
            .map(|nsid| FixtureRequest {
                nsid: nsid.clone(),
                necessity: big_cartridges_core::Necessity::Optional,
            })
            .collect(),
    )
}

struct FixtureRequest {
    nsid: String,
    necessity: big_cartridges_core::Necessity,
}

/// [`cartridge`] with the nodule's method bindings given as they are, so a test can make a request
/// required.
fn cartridge_requiring(
    spec: &Spec,
    bytes: &[u8],
    requires: Vec<FixtureRequest>,
) -> FixtureCartridge {
    let operations = [
        spec.echo(),
        spec.relay(),
        spec.absent(),
        spec.config(),
        spec.adopt(),
        spec.put(),
        spec.read(),
        spec.ingest(),
        spec.emit(),
        spec.fetch(),
        spec.readfile(),
        spec.panic(),
    ];
    let settings = format!("{}.settings", spec.authority);
    // Each routine holds its own capability, built from what it uses: the settings kind it
    // reads and writes, and the methods it relays to.
    let uses: BTreeMap<String, RoutineUse> = std::iter::once((
        settings.clone(),
        RoutineUse {
            read: true,
            write: true,
            ..Default::default()
        },
    ))
    .chain(
        requires
            .iter()
            .map(|request| (request.nsid.clone(), RoutineUse::default())),
    )
    .collect();
    let mut nodule = Nodule::default();
    let mut lexicons = Vec::new();
    for nsid in &operations {
        let output = if nsid == &spec.put() {
            bytes_procedure(nsid, "application/json", &[])
        } else if nsid == &spec.read() {
            bytes_procedure(nsid, "*/*", &["capability", "blobId"])
        } else if nsid == &spec.ingest() {
            bytes_procedure(nsid, "application/json", &[])
        } else if nsid == &spec.emit() {
            bytes_procedure(nsid, "*/*", &[])
        } else {
            procedure(nsid)
        };
        lexicons.push(serde_json::from_value(output).unwrap());
        nodule.routines.insert(
            nsid.clone(),
            Routine {
                r#impl: RoutineImpl::ComponentExport(ComponentExport {
                    component: "handler".into(),
                    export: "handle".into(),
                    extra: Default::default(),
                }),
                implements: nsid.parse().unwrap(),
                uses: uses.clone(),
                extra: Default::default(),
            },
        );
    }
    lexicons.push(serde_json::from_value(setting(&settings)).unwrap());
    let mut cartridge = FixtureCartridge::new(Cartridge::new(
        spec.cartridge.clone(),
        "1.0.0".parse().unwrap(),
    ));
    cartridge.authority = Some(spec.authority.to_owned());
    cartridge.nodule = Some(nodule);
    cartridge.settings.insert(settings.parse().unwrap());
    for file in lexicons {
        cartridge.with_lexicon(file);
    }
    cartridge.with_wasm("handler", bytes);
    cartridge.permbinds = requires
        .into_iter()
        .map(|request| {
            (
                request.nsid.clone(),
                Permbind::Method(PermbindMethod {
                    nsid: request.nsid.parse().unwrap(),
                    description: request.nsid,
                    necessity: request.necessity,
                    min_revision: None,
                    extra: Default::default(),
                }),
            )
        })
        .collect();
    cartridge.permbinds.insert(
        settings.clone(),
        Permbind::Datum(PermbindDatum {
            nsid: settings.parse().unwrap(),
            description: settings,
            read: Some(big_cartridges_core::Necessity::Required),
            write: Some(big_cartridges_core::Necessity::Required),
            create: None,
            delete: None,
            extra: Default::default(),
        }),
    );
    cartridge
}

pub(super) async fn put(node: &BigNode, bytes: &[u8]) -> big_blobs_core::BlobInfo {
    node.core
        .blobs
        .put(
            RequestContext::root(),
            blob_caps::put_cap(node).await,
            ByteBody::from_bytes(bytes.to_vec()),
        )
        .await
        .unwrap()
}

/// Publishes `cartridge` through the registry (signed as the example namespace; its component
/// bytes are put in the blob store) and installs the pin of the version just published.
pub(super) async fn admit(node: &BigNode, cartridge: FixtureCartridge) -> NoduleRecord {
    let pin = node.core.publish_fixture(&cartridge).await;
    install(node, pin, &cartridge.id).await
}

/// Installs the version of `id` the registry serves, which was published here or imported.
pub(super) async fn install_version(
    node: &BigNode,
    id: &CartridgeId,
    version: &big_cartridges_core::Version,
) -> NoduleRecord {
    let operator = super::cartridges::operator(node);
    let doc_id = node
        .core
        .cartridges
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            GetCartridge { id: id.clone() },
        )
        .await
        .unwrap()
        .doc_id;
    let heads = blob_caps::all_datums(node, &doc_id).await.heads;
    install(node, version_pin(doc_id, version, heads), id).await
}

async fn install(node: &BigNode, pin: DatumPin, id: &CartridgeId) -> NoduleRecord {
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            super::cartridges::operator(node).metadata(),
            InstallCartridge { cartridge: pin },
        )
        .await
        .unwrap();
    record_of(node, id).await
}

/// Installs `fixture` whose component bytes are not in the blob store yet. The registry service
/// refuses to stage a version whose components it cannot find, so this writes the registry
/// document itself, as the operator and in the order staging does (the payload datums, the typed
/// components pinning the blob datums, then the envelope pinning both), and installs the pin of
/// the version: the nodule then waits for its bytes (`ArtifactsUnavailable`) instead of being
/// refused.
pub(super) async fn admit_before_its_bytes(
    node: &BigNode,
    fixture: FixtureCartridge,
) -> NoduleRecord {
    let operator = Authorization::identity(node.core.authority.root);
    let present = system_drawer(node).await;
    // Authored in the local drawer and imported, which is the registry's own way of taking a
    // document it did not stage: once the import returns, the registry serves the version.
    let (doc, _) = super::cartridges::write_registry_doc(
        node,
        format!("drawer {present}"),
        "version before its bytes",
        &fixture.id.to_string(),
        std::slice::from_ref(&fixture),
        |_, envelope| big_cartridges_core::test_support::sign_as_example(envelope),
    )
    .await;
    super::cartridges::import_document(node, operator, &doc)
        .await
        .unwrap();
    let heads = blob_caps::all_datums(node, &doc).await.heads;
    install(node, version_pin(doc, &fixture.version, heads), &fixture.id).await
}

pub(super) async fn set_enabled(node: &BigNode, spec: &Spec, enabled: bool) -> NoduleRecord {
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            SetCartridgeEnabled {
                cartridge_id: spec.cartridge.clone(),
                component: Component::Nodule,
                enabled,
            },
        )
        .await
        .unwrap();
    record(node, spec).await
}

/// Makes `methods` the whole of the nodule's method grants: the cartridge's config is cleared
/// (these nodules have no settings), then each operation and authority is granted as a datum of
/// its own.
pub(super) async fn set_operations(
    node: &BigNode,
    spec: &Spec,
    methods: DispatchScope,
) -> NoduleRecord {
    let operator = Authorization::identity(node.core.authority.root);
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            ClearCartridgeConfig {
                cartridge_id: spec.cartridge.clone(),
            },
        )
        .await
        .unwrap();
    let grants = methods
        .operations
        .into_iter()
        .map(GrantKey::Method)
        .chain(methods.authorities.into_iter().map(GrantKey::Authority));
    for grant in grants {
        node.core
            .nodules
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                SetCartridgeGrant {
                    cartridge_id: spec.cartridge.clone(),
                    grant,
                    value: Some(GrantBody::present()),
                },
            )
            .await
            .unwrap();
    }
    record(node, spec).await
}

async fn record(node: &BigNode, spec: &Spec) -> NoduleRecord {
    record_of(node, &spec.cartridge).await
}

async fn record_of(node: &BigNode, cartridge_id: &CartridgeId) -> NoduleRecord {
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            GetNodule {
                cartridge_id: cartridge_id.clone(),
            },
        )
        .await
        .unwrap()
}

pub(super) async fn invoke(
    node: &BigNode,
    operation: &str,
    input: Value,
    context: InvocationContext,
) -> Result<Value, DispatchError> {
    invoke_within(node, operation, input, context, RequestContext::root()).await
}

pub(super) async fn invoke_bytes(
    node: &BigNode,
    operation: &str,
    parameters: Value,
    query: String,
    body: ByteBody,
    mut context: InvocationContext,
) -> Result<big_dispatch_core::InvokeOutput, DispatchError> {
    context.http = Some(HttpForm::Post { query });
    node.core
        .dispatch
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            Invoke {
                operation: operation.to_owned(),
                parameters,
                body: Body::Bytes(body),
                context,
            },
        )
        .await
        .map_err(|error| match error {
            ClientError::Method(error) => error,
            ClientError::Transport { message, .. } => panic!("transport failed: {message}"),
        })
}

/// [`invoke`] under the caller's own request context: its budget, request id and trace.
pub(super) async fn invoke_within(
    node: &BigNode,
    operation: &str,
    input: Value,
    context: InvocationContext,
    request: RequestContext,
) -> Result<Value, DispatchError> {
    node.core
        .dispatch
        .client
        .call_with(
            request,
            Authorization::identity(node.core.authority.root).metadata(),
            Invoke::json(operation, input, context),
        )
        .await
        .map(|output| output.body.into_json())
        .map_err(|error| match error {
            ClientError::Method(error) => error,
            ClientError::Transport { message, .. } => panic!("transport failed: {message}"),
        })
}

pub(super) async fn boot_node(secrets: &Arc<SecretStore>) -> (BigNode, StopToken) {
    boot_node_allowing(secrets, false).await
}

/// [`boot_node`] on a node whose `net.allow_host_loopback` is `allow_host_loopback`.
async fn boot_node_allowing(
    secrets: &Arc<SecretStore>,
    allow_host_loopback: bool,
) -> (BigNode, StopToken) {
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let mut config = config(Arc::clone(secrets), sql);
    config.allow_host_loopback = allow_host_loopback;
    BigNode::boot(config).await.unwrap()
}

const OUTER_TRACEPARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

/// A traceparent in the outer call's trace (same trace id) under a span of its own.
fn assert_continues_trace(traceparent: &str) {
    let (outer, seen) = (
        OUTER_TRACEPARENT.split('-').collect::<Vec<_>>(),
        traceparent.split('-').collect::<Vec<_>>(),
    );
    assert_eq!(seen[1], outer[1], "the trace id continues");
    assert_ne!(seen[2], outer[2], "each hop is a new span");
}

#[tokio::test]
async fn a_guest_can_write_only_its_declared_settings() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    put(&node, &bytes).await;
    admit(&node, cartridge(&spec, &bytes, &[])).await;
    set_enabled(&node, &spec, true).await;

    let initial = invoke(
        &node,
        &spec.config(),
        json!({"action": "read"}),
        Default::default(),
    )
    .await
    .expect("the config document is readable before writing");
    assert!(initial.get("org.example.test.settings/main").is_none());

    let setting = json!({"enabled": true});
    invoke(
        &node,
        &spec.config(),
        json!({
            "action": "write",
            "tag": "org.example.test.settings",
            "slot": "main",
            "value": setting,
        }),
        Default::default(),
    )
    .await
    .expect("the declared setting is writable");
    let read = invoke(
        &node,
        &spec.config(),
        json!({"action": "read"}),
        Default::default(),
    )
    .await
    .expect("the config document is readable");
    assert!(read.get("org.example.test.settings/main").is_some());

    fn assert_config_denied(result: Result<Value, DispatchError>) {
        match result {
            Err(DispatchError::Provider { status: 400, body }) => {
                assert_eq!(body["error"], "Config");
                let message = body["message"].as_str().unwrap_or_default();
                assert!(
                    message.contains("Denied")
                        && message
                            .contains("the presented capability does not permit this operation"),
                    "unexpected config denial: {body}"
                );
            }
            other => panic!("expected the docs Denied error through the guest, got {other:?}"),
        }
    }

    assert_config_denied(
        invoke(
            &node,
            &spec.config(),
            json!({
                "action": "write",
                "tag": <big_cartridges_core::config::MethodGrant as big_cabinet_core::datum::DatumMember>::ID,
                "slot": "org.example.other.ping",
                "value": {"empty": true},
            }),
            Default::default(),
        )
        .await,
    );
    assert_config_denied(
        invoke(
            &node,
            &spec.config(),
            json!({
                "action": "write",
                "tag": "org.example.test.other",
                "slot": "main",
                "value": {"enabled": false},
            }),
            Default::default(),
        )
        .await,
    );

    shutdown(node, stop).await;
}

#[tokio::test]
async fn a_wasm_handler_serves_dispatched_operations_until_disabled() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    let (echo, absent) = (spec.echo(), spec.absent());
    put(&node, &bytes).await;
    admit(&node, cartridge(&spec, &bytes, &[])).await;
    let enabled = set_enabled(&node, &spec, true).await;
    assert_eq!(enabled.readiness, Readiness::Ready);
    assert!(node.core.executor.hosts(&spec.cartridge));

    let old_config = invoke(
        &node,
        &spec.config(),
        json!({"action": "capability"}),
        Default::default(),
    )
    .await
    .expect("the initial settings capability is delivered");
    let old_doc_id = old_config["docId"].as_str().unwrap().to_owned();
    let old_drawer = old_config["drawer"].as_str().unwrap().to_owned();
    let old_capability = old_config["capability"].as_str().unwrap().to_owned();
    // The echo returns the input, and the headers the host built for the guest: the operator's
    // capability as a bare `Bearer` token (no signer), the idempotency key, the request id and
    // no budget. The declared settings also grant docs operations, so a nodule capability is present.
    let operator_cap = serde_json::to_value(node.core.authority.root).unwrap();
    let context = InvocationContext {
        idempotency_key: Some("key-1".into()),
        ..Default::default()
    };
    let mut outer = RequestContext::root();
    outer.trace = TraceContext::from_headers(Some(OUTER_TRACEPARENT), None);
    let echoed = invoke_within(&node, &echo, json!({ "n": 1 }), context, outer.clone())
        .await
        .unwrap();
    assert_eq!(echoed["input"], json!({ "n": 1 }));
    assert_eq!(
        echoed["authorization"],
        format!("Bearer {}", operator_cap.as_str().unwrap())
    );
    assert_eq!(echoed["idempotencyKey"], "key-1");
    assert_eq!(echoed["timeoutMs"], Value::Null);
    // The guest's request id is the delivery hop's, not the caller's; the trace continues
    // under a new span.
    assert_ne!(echoed["requestId"], outer.request_id.to_string());
    assert_eq!(echoed["requestId"].as_str().unwrap().len(), 36, "a uuid");
    assert_continues_trace(echoed["traceparent"].as_str().unwrap());
    assert!(echoed["noduleCapability"].is_string());

    // A budget travels as the relative `x-timeout-ms`, re-derived from what is left.
    let budgeted = RequestContext::root().with_time_budget(std::time::Duration::from_secs(60));
    let echoed = invoke_within(&node, &echo, json!({}), Default::default(), budgeted)
        .await
        .unwrap();
    let timeout_ms: u64 = echoed["timeoutMs"].as_str().unwrap().parse().unwrap();
    assert!(
        (1..=60_000).contains(&timeout_ms),
        "the guest sees what is left of 60s, got {timeout_ms}ms"
    );
    assert_eq!(echoed["idempotencyKey"], Value::Null);

    // A budget already spent fails before the handler is entered.
    let elapsed = RequestContext::root().with_time_budget(std::time::Duration::ZERO);
    assert_eq!(
        invoke_within(&node, &echo, json!({}), Default::default(), elapsed).await,
        Err(DispatchError::Context(
            method_core::ContextError::DeadlineExceeded
        ))
    );

    // The guest's own refusal of an operation it does not serve is the provider's error.
    assert_eq!(
        invoke(&node, &absent, json!({}), Default::default()).await,
        Err(DispatchError::Provider {
            status: 404,
            body: json!({ "error": "UnknownOperation" }),
        })
    );

    // Disabling unbinds the operations and stops the workload; enabling starts it again.
    set_enabled(&node, &spec, false).await;
    assert_eq!(
        invoke(&node, &echo, json!({}), Default::default()).await,
        Err(DispatchError::UnknownOperation)
    );
    assert!(!node.core.executor.hosts(&spec.cartridge));
    let revoked = invoke(
        &node,
        "org.example.daybook.docs.writeDatums",
        json!({
            "capability": old_capability,
            "docId": old_doc_id,
            "drawer": old_drawer,
            "mode": {"mode": "atCurrent"},
            "set": {"org.example.test.settings/main": {"enabled": false}},
            "remove": [],
        }),
        Default::default(),
    )
    .await;
    match revoked {
        Err(DispatchError::Provider { status: 400, body }) => {
            assert_eq!(body["error"], "Denied");
            assert!(
                body["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("presented capability")),
                "unexpected revoked-capability response: {body}"
            );
        }
        other => panic!("expected the retracted settings capability to be denied, got {other:?}"),
    }
    set_enabled(&node, &spec, true).await;
    assert!(node.core.executor.hosts(&spec.cartridge));
    let new_config = invoke(
        &node,
        &spec.config(),
        json!({"action": "capability"}),
        Default::default(),
    )
    .await
    .expect("re-enabling mints settings capability");
    assert_ne!(new_config["capability"].as_str().unwrap(), old_capability);
    invoke(
        &node,
        &spec.config(),
        json!({
            "action": "write",
            "tag": "org.example.test.settings",
            "slot": "main",
            "value": {"enabled": true},
        }),
        Default::default(),
    )
    .await
    .expect("the re-enabled settings capability is usable");
    assert_eq!(
        invoke(&node, &echo, json!({ "n": 2 }), Default::default())
            .await
            .unwrap()["input"],
        json!({ "n": 2 })
    );
    shutdown(node, stop).await;
}

#[tokio::test]
async fn a_trapping_guest_answers_with_a_fault_naming_its_frames_component_and_stderr() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    // The node's own `error` event for the fault is captured on this thread (a current-thread
    // runtime serves the call here), where the tails are allowed to appear.
    let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let _logging = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer({
                let log = std::sync::Arc::clone(&log);
                move || LogWriter(std::sync::Arc::clone(&log))
            })
            .with_ansi(false)
            .finish(),
    );
    put(&node, &bytes).await;
    admit(&node, cartridge(&spec, &bytes, &[])).await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );

    let Err(DispatchError::Provider { status: 502, body }) =
        invoke(&node, &spec.panic(), json!({}), Default::default()).await
    else {
        panic!("a trapping guest answers a bad gateway");
    };
    assert_eq!(body["error"], "GuestFault");
    let fault: big_nodule_wasm::GuestFault = serde_json::from_value(body["fault"].clone()).unwrap();
    assert_eq!(fault.kind, big_nodule_wasm::FaultKind::Trap, "{fault:?}");
    assert_eq!(
        fault.component_hash.to_string(),
        big_blobs_core::BlobId::new(big_cartridges_core::Digest::of(&bytes).0).to_string()
    );
    assert!(
        fault.frames.iter().any(|frame| frame.func_name.is_some()),
        "the guest keeps its name section, so a frame is named: {:?}",
        fault.frames
    );
    // The guest prints its panic message to stderr just before it traps. The tail is another
    // caller's data as far as this caller is concerned, so it is not in the body, only in the
    // node's own log.
    assert!(
        body["fault"].get("stderr_tail").is_none() && body["fault"].get("stdout_tail").is_none(),
        "the body carries no stdio tail: {body}"
    );
    assert!(!body.to_string().contains("panicked on purpose"));
    let log = String::from_utf8(log.lock().unwrap().clone()).unwrap();
    assert!(log.contains("stderr_tail"), "the fault is logged: {log}");
    assert!(
        log.contains("the nodule fixture panicked on purpose"),
        "the panic message is in the logged stderr tail: {log}"
    );
    shutdown(node, stop).await;
}

/// Collects what a test subscriber writes.
struct LogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_wasm_guest_streams_blob_put_and_read_bodies() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    let calls = vec![
        "org.example.daybook.blobs.put".to_owned(),
        "org.example.daybook.blobs.read".to_owned(),
    ];
    put(&node, &bytes).await;
    let record = admit(&node, cartridge(&spec, &bytes, &calls)).await;
    // The blobs handles are minted for the nodule's own actor: a handle is bound to its subject,
    // and the guest's calls reach the blobs service as that actor.
    let actor = record
        .actor
        .expect("an installed nodule has an actor")
        .actor_id;
    set_operations(
        &node,
        &spec,
        DispatchScope {
            operations: calls.iter().cloned().collect(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );

    // The put presents the blobs handle the routine was minted for its `blobs.put` permbind
    // (ADR 049 §6.2); nothing is minted for it here.
    let payload: Vec<u8> = (0..150_000).map(|index| (index % 251) as u8).collect();
    let put_output = invoke_bytes(
        &node,
        &spec.put(),
        json!({}),
        String::new(),
        ByteBody::from_bytes(payload.clone()),
        Default::default(),
    )
    .await
    .unwrap();
    let info: big_blobs_core::BlobInfo =
        serde_json::from_value(put_output.body.into_json()).unwrap();

    let read_capability = blob_caps::read_cap_for(&node, &info.blob_id, Some(actor)).await;
    let read_capability_text = serde_json::to_value(read_capability)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned();
    let read_output = invoke_bytes(
        &node,
        &spec.read(),
        json!({
            "capability": read_capability,
            "blobId": info.blob_id,
        }),
        format!("capability={read_capability_text}&blobId={}", info.blob_id),
        ByteBody::from_bytes(Vec::new()),
        Default::default(),
    )
    .await
    .unwrap();
    let body = match read_output.body {
        Body::Bytes(body) => body.collect(u64::MAX).await.unwrap(),
        Body::Json(_) => panic!("blob read returned JSON"),
        #[cfg(unix)]
        Body::Descriptors(_) => panic!("blob read returned descriptors"),
    };
    assert_eq!(body, payload);
    shutdown(node, stop).await;
}

/// A guest that serves byte-bodied methods, called through dispatch from the host: the request
/// body reaches it chunk by chunk, and its answer leaves the same way with its MIME.
#[tokio::test]
async fn a_wasm_guest_serves_byte_bodied_methods_as_streams() {
    use futures::StreamExt;

    // What the guest's `emit` produces (`test_nodule_handlers::EMIT_CHUNKS` and
    // `EMIT_CHUNK_OCTETS`, which this crate does not depend on).
    const EMIT_CHUNKS: usize = 4;
    const EMIT_CHUNK_OCTETS: usize = 64 * 1024;

    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    put(&node, &bytes).await;
    admit(&node, cartridge(&spec, &bytes, &[])).await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );

    // The host sends the payload as many small chunks; the guest sees it in 64 KiB chunks, so
    // more than one chunk arriving is the stream and not one collected buffer.
    const GUEST_CHUNK_OCTETS: usize = 64 * 1024;
    let payload: Vec<u8> = (0..GUEST_CHUNK_OCTETS * 3 + 1234)
        .map(|index| (index % 251) as u8)
        .collect();
    let sent = payload
        .chunks(10_000)
        .map(|chunk| Ok(bytes::Bytes::copy_from_slice(chunk)))
        .collect::<Vec<std::io::Result<bytes::Bytes>>>();
    let output = invoke_bytes(
        &node,
        &spec.ingest(),
        json!({}),
        String::new(),
        ByteBody::new(futures::stream::iter(sent))
            .with_mime("application/x-ingest")
            .with_length(payload.len() as u64),
        Default::default(),
    )
    .await
    .unwrap();
    let report = output.body.into_json();
    assert_eq!(report["octets"], payload.len() as u64);
    assert_eq!(report["mime"], "application/x-ingest");
    assert_eq!(
        report["sum"],
        payload.iter().map(|octet| u64::from(*octet)).sum::<u64>()
    );
    assert_eq!(
        report["chunks"],
        payload.len().div_ceil(GUEST_CHUNK_OCTETS) as u64,
        "the guest should have read the body as a stream of 64 KiB chunks"
    );
    assert!(report["chunks"].as_u64().unwrap() > 1);

    let output = invoke_bytes(
        &node,
        &spec.emit(),
        json!({}),
        String::new(),
        ByteBody::from_bytes(Vec::new()),
        Default::default(),
    )
    .await
    .unwrap();
    let Body::Bytes(mut body) = output.body else {
        panic!("the guest's byte answer arrived as JSON");
    };
    assert_eq!(body.mime.as_deref(), Some("application/x-emit"));
    assert_eq!(body.length, Some((EMIT_CHUNKS * EMIT_CHUNK_OCTETS) as u64));
    let (mut chunks, mut octets, mut sum) = (0, 0usize, 0u64);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.unwrap();
        chunks += 1;
        octets += chunk.len();
        sum += chunk.iter().map(|octet| u64::from(*octet)).sum::<u64>();
    }
    assert_eq!(octets, EMIT_CHUNKS * EMIT_CHUNK_OCTETS);
    assert_eq!(
        sum,
        (0..EMIT_CHUNKS as u64).sum::<u64>() * EMIT_CHUNK_OCTETS as u64
    );
    assert!(
        chunks > 1,
        "the guest's answer was collected into one chunk"
    );
    shutdown(node, stop).await;
}

/// The capability id the nodule's `relay` routine is told in `x-nodule-capability` (each routine
/// holds its own), as the relay reports having presented it on a call to an operation nothing
/// serves.
async fn own_capability(node: &BigNode, spec: &Spec) -> Option<String> {
    relay(
        node,
        spec,
        "org.example.nowhere.ping",
        None,
        Default::default(),
    )
    .await["authority"]
        .as_str()
        .map(str::to_owned)
}

/// What the caller's `relay` reports having received from calling `operation` through
/// `dispatch.local`: the upstream status and body. `authority` overrides the capability the
/// guest presents, which is otherwise the one it was told.
pub(super) async fn relay(
    node: &BigNode,
    from: &Spec,
    operation: &str,
    authority: Option<&str>,
    context: InvocationContext,
) -> Value {
    let mut input = json!({ "operation": operation, "input": { "n": 1 } });
    if let Some(authority) = authority {
        input["authority"] = json!(authority);
    }
    invoke(node, &from.relay(), input, context).await.unwrap()
}

#[tokio::test]
async fn a_nodule_calls_another_through_dispatch_only_with_its_own_live_grant() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let (a, b) = (caller(), callee());
    put(&node, &bytes).await;
    // A relays to B's operations, and B to A's echo: each requests what it calls, which is all
    // its grants can ever confer.
    let requested = [(&a, vec![b.echo(), b.absent()]), (&b, vec![a.echo()])];
    for (spec, calls) in &requested {
        admit(&node, cartridge(spec, &bytes, calls)).await;
        assert_eq!(
            set_enabled(&node, spec, true).await.readiness,
            Readiness::Ready
        );
    }
    let target = b.echo();
    let context = InvocationContext {
        idempotency_key: Some("nested-key".into()),
        ..Default::default()
    };

    // Granted a different operation, A holds a capability that does not permit the callee's:
    // dispatch denies the nested call and the handler sees a 403.
    let first = set_operations(
        &node,
        &a,
        DispatchScope {
            operations: [b.absent()].into(),
            ..Default::default()
        },
    )
    .await;
    assert!(first.methods.as_ref().unwrap().granted);
    let unrelated = own_capability(&node, &a)
        .await
        .expect("a granted nodule is told its capability");
    let denied = relay(&node, &a, &target, None, context.clone()).await;
    assert_eq!(denied["status"], 403, "{denied}");

    // Granted the callee's authority, the same relay succeeds. The grant changed in place, so
    // the already-running handler is told the new capability, and B sees it as the caller's
    // `authorization` along with the context headers.
    set_operations(
        &node,
        &a,
        DispatchScope {
            authorities: [b.authority.to_owned()].into(),
            ..Default::default()
        },
    )
    .await;
    let granted = own_capability(&node, &a).await.unwrap();
    assert_ne!(granted, unrelated, "a changed grant is a new capability");
    let relayed = relay(&node, &a, &target, None, context.clone()).await;
    assert_eq!(relayed["status"], 200, "{relayed}");
    assert_eq!(relayed["body"]["input"], json!({ "n": 1 }));
    assert_eq!(
        relayed["body"]["authorization"],
        json!(format!("Bearer {granted}"))
    );
    assert_eq!(relayed["body"]["idempotencyKey"], "nested-key");
    // B has its own settings grant, but it was not handed A's dispatch capability.
    assert!(relayed["body"]["noduleCapability"].is_string());
    assert_ne!(relayed["body"]["noduleCapability"], json!(granted));

    // The nested call is a hop of its own: a new request id (the id is the admission key and
    // the outer call is still in flight), the outer trace under a new span, and a budget
    // within the outer one. The guest forwards the trace and budget it was delivered and the
    // egress parses them rather than starting a fresh context.
    let mut outer = RequestContext::root().with_time_budget(std::time::Duration::from_secs(60));
    outer.trace = TraceContext::from_headers(Some(OUTER_TRACEPARENT), None);
    let nested = invoke_within(
        &node,
        &a.relay(),
        json!({ "operation": target, "input": {} }),
        context.clone(),
        outer.clone(),
    )
    .await
    .unwrap();
    assert_eq!(nested["status"], 200, "{nested}");
    assert_ne!(nested["body"]["requestId"], outer.request_id.to_string());
    assert_continues_trace(nested["body"]["traceparent"].as_str().unwrap());
    let nested_ms: u64 = nested["body"]["timeoutMs"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (1..=60_000).contains(&nested_ms),
        "the nested call carries a budget within the outer 60s, got {nested_ms}ms"
    );

    // A guest forging another nodule's capability id is denied: B's capability is bound to B.
    // It permits A's echo (which B requested), so only its holder binding can refuse A's use of
    // it.
    set_operations(
        &node,
        &b,
        DispatchScope {
            authorities: [a.authority.to_owned()].into(),
            ..Default::default()
        },
    )
    .await;
    let theirs = own_capability(&node, &b).await.unwrap();
    let forged = relay(&node, &a, &a.echo(), Some(&theirs), context.clone()).await;
    assert_eq!(forged["status"], 403, "{forged}");
    // The same capability from its own nodule is honored, which is what the forgery lacked.
    let own = relay(&node, &b, &a.echo(), None, context.clone()).await;
    assert_eq!(own["status"], 200, "{own}");

    // Revoking the dispatch grant takes effect while the separate settings capability remains;
    // the capability A remembered for dispatch is dead.
    let revoked = set_operations(&node, &a, DispatchScope::default()).await;
    assert!(revoked.methods.is_none());
    assert!(own_capability(&node, &a).await.is_some());
    let stale = relay(&node, &a, &target, Some(&granted), context.clone()).await;
    assert_eq!(stale["status"], 403, "{stale}");

    // Granting again mints a fresh capability that works.
    set_operations(
        &node,
        &a,
        DispatchScope {
            operations: [target.clone()].into(),
            ..Default::default()
        },
    )
    .await;
    let regranted = own_capability(&node, &a).await.unwrap();
    assert_ne!(regranted, granted);
    let again = relay(&node, &a, &target, None, context).await;
    assert_eq!(again["status"], 200, "{again}");

    // Disabling revokes too.
    set_enabled(&node, &a, false).await;
    assert_eq!(
        record(&node, &a).await.methods.map(|status| status.granted),
        Some(false)
    );
    shutdown(node, stop).await;
}

/// Every nodule is told its own actor identity capability (`x-nodule-actor-capability`) and can
/// present it through dispatch as the `parent` of `openActor` and the `capability` of
/// `attenuateCapability`, signing as the same actor. What it may then do is bounded by the rights
/// the actor was opened with: an ordinary nodule's is `use` alone, which opens no child (the
/// `micros` actor of the core cartridge has `mintChild`, which `big_nodule`'s core-like e2e
/// opens children with).
#[tokio::test]
async fn a_wasm_guest_is_told_its_actor_capability_and_presents_it_through_dispatch() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let a = caller();
    put(&node, &bytes).await;
    let calls = [
        big_cabinet_core::authority::OpenActor::XRPC.nsid,
        big_cabinet_core::authority::AttenuateCapability::XRPC.nsid,
    ]
    .map(str::to_owned);
    admit(&node, cartridge(&a, &bytes, &calls)).await;
    assert_eq!(
        set_enabled(&node, &a, true).await.readiness,
        Readiness::Ready
    );
    set_operations(
        &node,
        &a,
        DispatchScope {
            operations: calls.into_iter().collect(),
            ..Default::default()
        },
    )
    .await;

    // The header carries the identity capability of the nodule's own actor.
    let echoed = invoke(&node, &a.echo(), json!({}), Default::default())
        .await
        .unwrap();
    let actor_capability: big_cabinet_core::authority::CapId =
        serde_json::from_value(echoed["actorCapability"].clone())
            .expect("the guest is told its actor capability");
    let held = node
        .core
        .authority
        .client
        .call(
            RequestContext::root(),
            big_cabinet_core::authority::InspectCapability {
                capability: actor_capability,
            },
        )
        .await
        .unwrap();
    let actor = record(&node, &a)
        .await
        .actor
        .expect("a nodule has an actor");
    assert_eq!(held.subject, Some(actor.actor_id));
    assert_ne!(
        echoed["actorCapability"], echoed["noduleCapability"],
        "the actor capability is not the dispatch handle"
    );

    // The guest presents it as `parent` and the call passes holder binding (ADR 037: the
    // egress signs as the nodule's own actor), so the refusal is the rights check on the
    // capability, not a refusal of its presenter. No child is opened, so nothing is narrowed.
    let adopted = invoke(
        &node,
        &a.adopt(),
        json!({ "path": "nodules/child" }),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        adopted["open"]["status"].as_u64().unwrap() >= 400
            && adopted["open"]["body"].to_string().contains("Unauthorized"),
        "{adopted}"
    );
    assert_eq!(adopted["attenuate"], Value::Null, "{adopted}");
    shutdown(node, stop).await;
}

/// A one-thread HTTP/1.1 server on a loopback port: answers every request `hello from outside`
/// and keeps the head (request line and headers, lower-cased) of each it served.
struct Outside {
    port: u16,
    heads: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Outside {
    fn start() -> Self {
        use std::io::Read;
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let heads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = Arc::clone(&heads);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                    let read = stream.read(&mut buf).unwrap();
                    if read == 0 {
                        break;
                    }
                    head.extend_from_slice(&buf[..read]);
                }
                kept.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&head).to_lowercase());
                let body = "hello from outside";
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        Self { port, heads }
    }

    fn heads(&self) -> Vec<String> {
        self.heads.lock().unwrap().clone()
    }
}

/// A guest reaches the network only as a `#net` permbind and the cartridge's `grant/net` say
/// (ADR 049 §2): declared but ungranted is its `MissingAuthority`, granting lets the request out
/// without a restart and its body comes back, and nothing off the exact host, port or verb goes
/// out. The routine's capability never reaches the server.
#[tokio::test]
async fn a_wasm_guest_reaches_only_the_network_hosts_it_declares_and_is_granted() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node_allowing(&secrets, true).await;
    let spec = caller();
    let outside = Outside::start();
    let elsewhere = Outside::start();
    put(&node, &bytes).await;
    let mut fixture = cartridge(&spec, &bytes, &[]);
    // The test server is on the machine's loopback, which a guest reaches only as the sentinel,
    // and only the node's own HTTP client reaches it: a native-profile permbind.
    fixture.permbinds.insert(
        "net".into(),
        Permbind::Net(big_cartridges_core::PermbindNet {
            host: NetTarget::HOST_LOOPBACK.into(),
            port: Some(outside.port),
            methods: Some(["GET".to_owned()].into()),
            browser: false,
            description: "the test server".into(),
            extra: Default::default(),
        }),
    );
    for routine in fixture.nodule.as_mut().unwrap().routines.values_mut() {
        routine.uses.insert("net".into(), RoutineUse::default());
    }
    admit(&node, fixture).await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );
    let operation = spec.fetch();
    let fetch = |url: String, method: &str| {
        invoke(
            &node,
            &operation,
            json!({ "url": url, "method": method, "headers": { "x-from-guest": "yes" } }),
            InvocationContext::default(),
        )
    };
    let url = format!(
        "http://{}:{}/thing?q=1",
        NetTarget::HOST_LOOPBACK,
        outside.port
    );

    // Declared but ungranted.
    let refused = fetch(url.clone(), "GET").await.unwrap();
    assert_eq!(refused["status"], 403, "{refused}");
    assert_eq!(refused["body"]["error"], "MissingAuthority", "{refused}");
    assert_eq!(
        refused["body"]["operationError"]["Context"]["MissingAuthority"]["permbind"],
        "net"
    );
    assert!(outside.heads().is_empty());

    // Granted, the same request goes out and its body comes back, with no restart.
    let grant = GrantKey::Net(
        format!("{}:{}", NetTarget::HOST_LOOPBACK, outside.port)
            .parse()
            .unwrap(),
    );
    node.core
        .nodules
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.core.authority.root).metadata(),
            SetCartridgeGrant {
                cartridge_id: spec.cartridge.clone(),
                grant,
                value: Some(GrantBody::present()),
            },
        )
        .await
        .unwrap();
    let allowed = fetch(url.clone(), "GET").await.unwrap();
    assert_eq!(allowed["status"], 200, "{allowed}");
    assert_eq!(allowed["body"], "hello from outside");
    let heads = outside.heads();
    assert_eq!(heads.len(), 1);
    assert!(
        heads[0].starts_with("get /thing?q=1 http/1.1"),
        "{}",
        heads[0]
    );
    assert!(
        heads[0].contains("x-from-guest: yes"),
        "the guest's own headers are sent: {}",
        heads[0]
    );
    assert!(
        !heads[0].contains("x-nodule-capability"),
        "the node's capability is never forwarded: {}",
        heads[0]
    );

    // Everything else is refused as undeclared and never reaches a server.
    for (url, method, why) in [
        (url.clone(), "POST", "a verb the permbind does not list"),
        (
            format!("http://{}:{}/", NetTarget::HOST_LOOPBACK, elsewhere.port),
            "GET",
            "another port",
        ),
        (
            format!("http://localhost:{}/", outside.port),
            "GET",
            "another host",
        ),
    ] {
        let refused = fetch(url, method).await.unwrap();
        assert_eq!(refused["status"], 403, "{why}: {refused}");
        assert_eq!(refused["body"]["error"], "Denied", "{why}: {refused}");
    }
    assert_eq!(outside.heads().len(), 1);
    assert!(elsewhere.heads().is_empty());

    // A guest's own `127.0.0.1` is not the machine: no permbind can name it (admission refuses
    // one), so it is undeclared and `Denied`, the same as any other host.
    let refused = fetch(format!("http://127.0.0.1:{}/", outside.port), "GET")
        .await
        .unwrap();
    assert_eq!(refused["status"], 403, "{refused}");
    assert_eq!(refused["body"]["error"], "Denied", "{refused}");
    assert_eq!(outside.heads().len(), 1, "127.0.0.1 reached the machine");
    shutdown(node, stop).await;
}

/// The machine's loopback is reached through the sentinel only when the node's switch is on,
/// whatever the cartridge was granted. (Addresses in the refused ranges cannot be declared at
/// all, and the egress's own unit tests cover what a name resolves to.)
#[tokio::test]
async fn a_wasm_guest_cannot_reach_the_machine_or_the_lan_without_the_node_switch() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    let outside = Outside::start();
    put(&node, &bytes).await;
    let mut fixture = cartridge(&spec, &bytes, &[]);
    let targets = [NetTarget::HOST_LOOPBACK];
    for (index, host) in targets.iter().enumerate() {
        let binding = format!("net{index}");
        fixture.permbinds.insert(
            binding.clone(),
            Permbind::Net(big_cartridges_core::PermbindNet {
                host: (*host).into(),
                port: Some(outside.port),
                methods: None,
                browser: false,
                description: "a refused destination".into(),
                extra: Default::default(),
            }),
        );
        for routine in fixture.nodule.as_mut().unwrap().routines.values_mut() {
            routine.uses.insert(binding.clone(), RoutineUse::default());
        }
    }
    admit(&node, fixture).await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );
    for host in targets {
        node.core
            .nodules
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(node.core.authority.root).metadata(),
                SetCartridgeGrant {
                    cartridge_id: spec.cartridge.clone(),
                    grant: GrantKey::Net(format!("{host}:{}", outside.port).parse().unwrap()),
                    value: Some(GrantBody::present()),
                },
            )
            .await
            .unwrap();
        let refused = invoke(
            &node,
            &spec.fetch(),
            json!({ "url": format!("http://{host}:{}/", outside.port) }),
            InvocationContext::default(),
        )
        .await
        .unwrap();
        assert_eq!(refused["status"], 403, "{host}: {refused}");
        assert_eq!(refused["body"]["error"], "Denied", "{host}: {refused}");
    }
    assert!(
        outside.heads().is_empty(),
        "a refused destination was dialed"
    );
    shutdown(node, stop).await;
}

#[tokio::test]
async fn a_handler_whose_bytes_arrive_late_becomes_ready_when_they_do() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let (node, stop) = boot_node(&secrets).await;
    let spec = caller();
    let echo = spec.echo();
    admit_before_its_bytes(&node, cartridge(&spec, &bytes, &[])).await;
    let waiting = set_enabled(&node, &spec, true).await;
    assert_eq!(waiting.readiness, Readiness::ArtifactsUnavailable);
    assert!(!node.core.executor.hosts(&spec.cartridge));
    assert_eq!(
        invoke(&node, &echo, json!({}), Default::default()).await,
        Err(DispatchError::NotReady {
            reason: NotReadyReason::Provider(Readiness::ArtifactsUnavailable),
        })
    );

    // The blob service's availability feed wakes the executor, which asks the state actor to
    // ensure again: no reconcile trigger from the test. (The test itself can only wait for
    // the state to change by looking; there is no signal for "reconciled" to subscribe to.)
    put(&node, &bytes).await;
    while record(&node, &spec).await.readiness != Readiness::Ready {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        invoke(&node, &echo, json!({ "n": 3 }), Default::default())
            .await
            .unwrap()["input"],
        json!({ "n": 3 })
    );
    shutdown(node, stop).await;
}

/// A cartridge published on one node is installed and invoked on another (ADR 033 section 9). Alice
/// publishes the nodule's cartridge in her registry (her default drawer) and invites Bob's node to
/// it at `access`; the cartridge document and, through Bob's mirror of the drawer's blob inventory,
/// the handler bytes sync to Bob. Bob's operator imports the document into Bob's registry, which
/// supplies it into his default drawer, then admits the nodule from what Bob's registry serves and
/// invokes it through his dispatch once the synced bytes make it ready.
///
/// Bob's two realms have different devices. His registry cannot import on the strength of the
/// caller's read handle. Once his member device explicitly shares the document with his registry
/// device, the latter can supply it at the same level, including Read.
async fn install_a_cartridge_published_on_another_node(
    access: big_cabinet_core::drawer::views::MemberLevel,
) {
    use big_cabinet::keyline_drawers::host::HostError;
    use big_cabinet_core::drawer::node::RoleKind;
    use big_cabinet_core::drawer::views::MemberLevel;
    use big_cartridges_core::protocol::CartridgesError;
    use big_cartridges_core::protocol::GetCartridge;
    use big_cartridges_core::protocol::GetCartridgeVersion;
    use keyhive_crypto::identifier::Identifier;

    use super::cartridges::import_document;
    use super::cartridges::operator;
    use super::harness::Cluster;
    use super::harness::Topology;

    let bytes = guest_bytes();
    let spec = caller();
    let mut cluster = Cluster::boot(&["alice", "bob"]).await;
    cluster.connect(Topology::Pair).await;
    let (alice, bob) = (0, 1);

    let publisher = cluster.node(alice);
    let handler = put(publisher, &bytes).await;
    publisher
        .core
        .publish_fixture(&cartridge(&spec, &bytes, &[]))
        .await;
    let envelope = publisher
        .core
        .cartridges
        .client
        .call_with(
            RequestContext::root(),
            operator(publisher).metadata(),
            GetCartridgeVersion {
                id: spec.cartridge.clone(),
                version: "1.0.0".parse().unwrap(),
            },
        )
        .await
        .unwrap()
        .envelope;
    let document = publisher
        .core
        .cartridges
        .client
        .call_with(
            RequestContext::root(),
            operator(publisher).metadata(),
            GetCartridge {
                id: spec.cartridge.clone(),
            },
        )
        .await
        .unwrap()
        .doc_id;
    let registry = cluster.system_drawer(alice).await;
    cluster.admit(alice, bob, &registry, access).await;
    cluster.mirror_blobs(bob, &registry).await;
    // A current read can succeed on an empty or partial tree before arriving ciphertext
    // parks it on missing keys. Import inspects the identity in a fresh read, so wait for
    // Bob to materialize Alice's published heads, including the version and its dependencies.
    cluster.converged(&document).await;

    let node = cluster.node(bob);
    let drawers = &node.core.drawers.drawers;
    let member = drawers.realm(registry.id()).await.unwrap().device;
    let target = drawers
        .get(node.core.drawers.node_system_drawer().await.unwrap())
        .await
        .unwrap();
    let device = target.acting().device.into();
    let shared = Identifier::from_bytes(target.role_node(RoleKind::Shared).unwrap().0).unwrap();
    drop(target);
    let doc = big_cabinet::hive::document_id(&document).unwrap();
    let subject = Identifier::from(doc);
    let hive = &node.core.hive;
    let supplies = async || {
        hive.delegations_about(&[subject]).await[&subject]
            .iter()
            .filter(|edge| edge.audience == shared)
            .map(|edge| (edge.issuer, edge.power))
            .collect::<Vec<_>>()
    };
    let power = hive.agent_access_on(member.into(), subject).await.unwrap();
    assert!(power.is_reader() && !power.is_admin());
    assert_eq!(power.is_editor(), access == MemberLevel::Edit);

    // Neither a readable source on this node nor the operator's handle authorizes a grant.
    assert_eq!(hive.agent_access_on(device, subject).await, None);
    assert_eq!(
        import_document(node, operator(node), &document).await,
        Err(CartridgesError::Storage(
            HostError::NotListed(document.clone()).to_string()
        ))
    );
    assert_eq!(hive.agent_access_on(device, subject).await, None);
    assert!(supplies().await.is_empty());

    // Share this document alone, at exactly the level Alice gave Bob.
    hive.grant_doc_access(member, doc, device, power)
        .await
        .unwrap();
    let installed = import_document(node, operator(node), &document)
        .await
        .unwrap();
    assert_eq!(supplies().await, [(device, power)]);
    assert_eq!(installed.id, spec.cartridge);
    assert_eq!(installed.doc_id, document);
    let served = node
        .core
        .cartridges
        .client
        .call_with(
            RequestContext::root(),
            operator(node).metadata(),
            GetCartridgeVersion {
                id: spec.cartridge.clone(),
                version: envelope.version.clone(),
            },
        )
        .await
        .unwrap()
        .envelope;
    assert_eq!(served, envelope);

    install_version(node, &spec.cartridge, &served.version).await;
    set_enabled(node, &spec, true).await;
    // There is no signal for "reconciled" to subscribe to (see the late-bytes test above): the
    // record is looked at until the synced handler bytes have made the nodule ready.
    let mut waited = 0u32;
    loop {
        let record = record(node, &spec).await;
        if record.readiness == Readiness::Ready {
            break;
        }
        if waited.is_multiple_of(250) {
            // INSTR: where the synced handler bytes stop on their way to Bob (every 5 s while waiting):
            // his record of the nodule and whether his blob store holds the handler blob yet.
            let read = blob_caps::read_cap_for(node, &handler.blob_id, None).await;
            let stat = node
                .core
                .blobs
                .client
                .call_with(
                    RequestContext::root(),
                    operator(node).metadata(),
                    big_blobs_core::StatBlob {
                        capability: read,
                        blob_id: handler.blob_id,
                    },
                )
                .await;
            tracing::info!(
                "INSTR bob waits for the handler waited_ms={} readiness={:?} artifacts={:?} error={:?} blob_stat={:?}",
                u64::from(waited) * 20,
                record.readiness,
                record.artifacts,
                record.error,
                stat.map(|stat| stat.info.is_some())
            );
        }
        waited += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(node.core.executor.hosts(&spec.cartridge));
    assert_eq!(
        invoke(
            node,
            &spec.echo(),
            json!({ "from": "bob" }),
            Default::default()
        )
        .await
        .unwrap()["input"],
        json!({ "from": "bob" })
    );
    cluster.stop_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cartridge_published_on_one_node_is_installed_read_only_by_a_read_member() {
    install_a_cartridge_published_on_another_node(
        big_cabinet_core::drawer::views::MemberLevel::Read,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cartridge_published_on_one_node_is_installed_by_an_edit_member_of_its_drawer() {
    install_a_cartridge_published_on_another_node(
        big_cabinet_core::drawer::views::MemberLevel::Edit,
    )
    .await;
}

/// A nodule whose required requests are built-in docs and drawers methods is `Ready` again after
/// a restart, and serves. The Boot reconcile of the nodule service resolves requests against the
/// router's claims, so the node's own providers must be registered before it runs.
#[tokio::test]
async fn a_nodule_requiring_built_in_methods_is_ready_after_a_restart() {
    let bytes = guest_bytes();
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let boot = async || {
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let bindings = Bindings::in_directory(&runtime, directory.path())
            .await
            .unwrap();
        let mut cfg = config(Arc::clone(&secrets), bindings.sql);
        cfg.blob_storage = bindings.blobs;
        BigNode::boot(cfg).await.unwrap()
    };
    let spec = caller();
    let required = [
        <CreateDoc as Method>::XRPC.nsid,
        <big_cabinet_core::drawer::service::CreateDrawer as Method>::XRPC.nsid,
    ];

    let (node, stop) = boot().await;
    put(&node, &bytes).await;
    admit(
        &node,
        cartridge_requiring(
            &spec,
            &bytes,
            required
                .iter()
                .map(|nsid| FixtureRequest {
                    nsid: (*nsid).to_owned(),
                    necessity: big_cartridges_core::Necessity::Required,
                })
                .collect(),
        ),
    )
    .await;
    set_operations(
        &node,
        &spec,
        DispatchScope {
            operations: required.iter().map(|nsid| (*nsid).to_owned()).collect(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );
    shutdown(node, stop).await;

    let (node, stop) = boot().await;
    assert_eq!(record(&node, &spec).await.readiness, Readiness::Ready);
    assert_eq!(
        invoke(&node, &spec.echo(), json!({ "n": 1 }), Default::default())
            .await
            .unwrap()["input"],
        json!({ "n": 1 })
    );
    shutdown(node, stop).await;
}

/// A blob as a file in the workload's working mount: the guest asks for it through `dispatch.local`
/// with a blobs handle that reaches it and reads it at the path it is answered, a handle that does
/// not reach a blob gets no file, a retracted handle takes its files away without disturbing a file
/// that is open, and the mount is removed with the workload.
#[tokio::test]
async fn a_wasm_guest_materializes_blobs_into_its_working_mount() {
    use std::os::unix::fs::MetadataExt as _;

    use big_cabinet_core::authority::RetractCapability;

    let bytes = guest_bytes();
    let secrets = secrets().await;
    let directory = tempfile::tempdir().unwrap();
    let store = directory.path().join("blobs");
    let mounts = store.join("mounts");
    // A mount an earlier run left behind is reaped when the node boots.
    std::fs::create_dir_all(mounts.join("mount-left-behind/nested")).unwrap();
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let mut cfg = config(Arc::clone(&secrets), runtime.ephemeral(&[]).unwrap());
    cfg.blob_storage = big_blobs_native::filesystem(store.clone()).await.unwrap();
    let (node, stop) = BigNode::boot(cfg).await.unwrap();
    // The mount left behind is gone, and what is there is the core nodule's own workload's: it
    // runs for the node's life (ADR 052), so its mount is the baseline the test's is counted from.
    assert!(!mounts.join("mount-left-behind").exists());
    let listing = || {
        std::fs::read_dir(&mounts)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>()
    };
    let core_mounts = listing();
    assert_eq!(core_mounts.len(), 1, "{core_mounts:?}");

    let spec = caller();
    put(&node, &bytes).await;
    let record = admit(&node, cartridge(&spec, &bytes, &[])).await;
    let actor = record
        .actor
        .expect("an installed nodule has an actor")
        .actor_id;
    assert_eq!(
        set_enabled(&node, &spec, true).await.readiness,
        Readiness::Ready
    );
    let mount: Vec<_> = listing()
        .into_iter()
        .filter(|path| !core_mounts.contains(path))
        .collect();
    let [mount] = mount.as_slice() else {
        panic!("one workload has one working mount, found {mount:?}");
    };

    // 40 000 octets is a file in the store, and a few is inline in the store's database.
    let sum = |bytes: &[u8]| {
        bytes
            .iter()
            .fold(0u64, |sum, octet| sum + u64::from(*octet))
    };
    let large: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
    let small = b"inline in the store's database".to_vec();
    let outside = b"no handle reaches this".to_vec();
    let mut infos = Vec::new();
    for blob in [&large, &small, &outside] {
        infos.push(
            node.core
                .blobs
                .put(
                    RequestContext::root(),
                    blob_caps::put_cap(&node).await,
                    ByteBody::from_bytes(blob.clone()),
                )
                .await
                .unwrap(),
        );
    }
    let [large_info, small_info, outside_info] = infos.as_slice() else {
        unreachable!("three blobs were put")
    };
    let large_handle = blob_caps::read_cap_for(&node, &large_info.blob_id, Some(actor)).await;
    let small_handle = blob_caps::read_cap_for(&node, &small_info.blob_id, Some(actor)).await;

    let file_name = |blob_id: &big_blobs_core::BlobId| {
        blob_id
            .to_bytes32()
            .iter()
            .map(|octet| format!("{octet:02x}"))
            .collect::<String>()
    };
    let materialize = async |handle: CapId, blob_id: &big_blobs_core::BlobId| {
        let answer = invoke(
            &node,
            &spec.relay(),
            json!({
                "operation": "org.example.daybook.blobs.materialize",
                "input": { "capability": handle, "blobId": blob_id },
            }),
            Default::default(),
        )
        .await
        .unwrap();
        (answer["status"].as_u64().unwrap(), answer["body"].clone())
    };
    let readfile = async |path: &str, write: bool| {
        invoke(
            &node,
            &spec.readfile(),
            json!({ "path": path, "write": write }),
            Default::default(),
        )
        .await
        .unwrap()
    };

    let (status, answered) = materialize(large_handle, &large_info.blob_id).await;
    assert_eq!(status, 200, "{answered}");
    let large_name = file_name(&large_info.blob_id);
    let large_path = format!("/work/{large_name}");
    assert_eq!(answered["path"], json!(large_path));
    assert_eq!(answered["info"]["lengthOctets"], json!(large.len()));
    assert_eq!(
        readfile(&large_path, false).await,
        json!({ "found": true, "length": large.len(), "sum": sum(&large) })
    );
    // The guest's file is the store's own inode, and the guest cannot write through it.
    let linked = mount.join(&large_name);
    let stored = store.join("data").join(format!("{large_name}.data"));
    assert_eq!(
        std::fs::metadata(&linked).unwrap().ino(),
        std::fs::metadata(&stored).unwrap().ino()
    );
    assert_eq!(
        readfile(&large_path, true).await,
        json!({ "opened": false, "kind": "PermissionDenied" })
    );

    let (status, answered) = materialize(small_handle, &small_info.blob_id).await;
    assert_eq!(status, 200, "{answered}");
    let small_name = file_name(&small_info.blob_id);
    let small_path = format!("/work/{small_name}");
    assert_eq!(
        readfile(&small_path, false).await,
        json!({ "found": true, "length": small.len(), "sum": sum(&small) })
    );
    assert_eq!(
        std::fs::metadata(mount.join(&small_name)).unwrap().nlink(),
        1
    );

    // A handle reaches only the blobs it names, and a blob that no handle reaches is no file.
    let (status, denied) = materialize(large_handle, &outside_info.blob_id).await;
    assert_eq!(status, 403, "{denied}");
    assert_eq!(denied["error"], json!("Denied"));
    let outside_path = format!("/work/{}", file_name(&outside_info.blob_id));
    assert_eq!(
        readfile(&outside_path, false).await,
        json!({ "found": false, "kind": "NotFound" })
    );
    // A handle bound to another actor is not the guest's to present.
    let strangers = blob_caps::read_cap_for(&node, &outside_info.blob_id, None).await;
    let (status, denied) = materialize(strangers, &outside_info.blob_id).await;
    assert_eq!(status, 403, "{denied}");

    // Retracting the handle removes what only it reached, at once. The file the host holds open
    // keeps reading, and a file another handle reached stays.
    let held = std::fs::File::open(&linked).unwrap();
    node.core
        .authority
        .client
        .call(
            RequestContext::root(),
            RetractCapability {
                via: node.core.blobs_namespace.capability,
                capability: large_handle,
            },
        )
        .await
        .unwrap();
    while linked.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        readfile(&large_path, false).await,
        json!({ "found": false, "kind": "NotFound" })
    );
    let mut contents = Vec::new();
    std::io::Read::read_to_end(&mut { held }, &mut contents).unwrap();
    assert_eq!(contents, large);
    assert_eq!(
        readfile(&small_path, false).await,
        json!({ "found": true, "length": small.len(), "sum": sum(&small) })
    );

    // Stopping the workload removes its mount.
    set_enabled(&node, &spec, false).await;
    assert_eq!(listing(), core_mounts);
    shutdown(node, stop).await;
}
