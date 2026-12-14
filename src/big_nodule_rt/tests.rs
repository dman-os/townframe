//! The executor against a real nodule component, `test_nodule_guest`, on the Wasmi backend:
//! `ensure` waits for the bytes, serves dispatched operations, routes the guest's own outgoing
//! calls through the egress under the nodule's actor, and `retire` stops hosting.
//!
//! Needs the guest component, built with
//! `cargo build --manifest-path src/wasm_utils_rs/Cargo.toml -p test_nodule_guest --target wasm32-wasip3 --release`.

use super::*;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::OpenedActor;
use big_cabinet_core::dmeta::MultibaseKey;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::reference::DocId;
use big_cartridges_core::Digest;
use big_cartridges_core::WasmComponent;
use big_cartridges_core::example_cartridge;
use big_nodule_exec::MissingAuthorityLookup;
use big_nodule_exec::executor::RoutineSpec;
use http::HeaderMap;
use http::Method;
use http::StatusCode;
use service_core_rs::RequestContext;

const OPERATION: &str = "org.example.test.echo";
const RELAY: &str = "org.example.test.relay";

/// The guest, built for wasm32-wasip3 by the guest workspace.
fn guest_bytes() -> Vec<u8> {
    // `TEST_NODULE_GUEST_WASM` names a copy of the component outside the managed target
    // directory, which a cache prune can empty between the guest build and the test.
    let path = std::env::var_os("TEST_NODULE_GUEST_WASM")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../wasm_utils_rs/target/wasm32-wasip3/release/test_nodule_guest.wasm")
        });
    assert!(
        path.is_file(),
        "{} not found; build with `cargo build --locked --manifest-path src/wasm_utils_rs/Cargo.toml --release --target wasm32-wasip3 -p test_nodule_guest`",
        path.display()
    );
    std::fs::read(path).unwrap()
}

/// A store that holds whatever a test put in it, and counts who asked to be woken.
#[derive(Default)]
struct MemoryStore {
    blobs: Mutex<BTreeMap<BlobId, Vec<u8>>>,
    waiting: Mutex<Vec<BlobId>>,
}

#[async_trait]
impl HandlerStore for MemoryStore {
    async fn read_all(&self, blob: &BlobId, max_octets: u64) -> HandlerBytes {
        match self.blobs.lock().unwrap().get(blob) {
            Some(bytes) if bytes.len() as u64 > max_octets => HandlerBytes::TooLarge {
                octets: bytes.len() as u64,
            },
            Some(bytes) => HandlerBytes::Present(bytes.clone()),
            None => HandlerBytes::Missing,
        }
    }

    fn wake_on_arrival(&self, blob: BlobId, _wake: Reensure) {
        self.waiting.lock().unwrap().push(blob);
    }

    fn forget(&self, _cartridge_id: &CartridgeId) {
        self.waiting.lock().unwrap().clear();
    }
}

/// What the guest's outgoing calls reached, and the caller each was signed as.
#[derive(Default)]
struct RecordingEgress {
    calls: Mutex<Vec<(CapId, String)>>,
}

#[async_trait]
impl NoduleEgress for RecordingEgress {
    async fn call(
        &self,
        caller: &WorkloadCaller,
        _method: &Method,
        path: &str,
        _headers: &HeaderMap,
        _body: XrpcBody,
    ) -> (StatusCode, XrpcBody) {
        self.calls
            .lock()
            .unwrap()
            .push((caller.signer, path.to_owned()));
        (
            StatusCode::OK,
            XrpcBody::json(br#"{"from":"egress"}"#.to_vec()),
        )
    }
}

struct Fixture {
    cartridge: CartridgeId,
    actor: OpenedActor,
    capabilities: RoutineCapabilities,
    store: Arc<MemoryStore>,
    egress: Arc<RecordingEgress>,
    executor: Arc<RuntimeExecutor>,
    bytes: Vec<u8>,
}

impl Fixture {
    /// An executor over `runtime`, hosting nothing.
    fn new(runtime: Arc<dyn Runtime>, bytes: Vec<u8>) -> Self {
        let store = Arc::new(MemoryStore::default());
        let egress = Arc::new(RecordingEgress::default());
        let executor = boot(
            Arc::clone(&store) as Arc<dyn HandlerStore>,
            Arc::clone(&egress) as Arc<dyn NoduleEgress>,
            runtime,
            false,
            None,
        );
        let capability = CapId::new_random();
        Self {
            cartridge: example_cartridge!("wcmp-test").parse().unwrap(),
            actor: OpenedActor {
                actor: big_cabinet_core::authority::Actor {
                    actor_id: Uuid7::new(),
                    url: "dtxt:actor:test".to_owned(),
                    public_key: MultibaseKey::try_from(&[7u8; 32][..]).unwrap(),
                    certificate: Vec::new().into(),
                    parent_actor_id: None,
                },
                capability: CapId::new_random(),
            },
            capabilities: RoutineCapabilities {
                dispatch: Some(capability),
                ..Default::default()
            },
            store,
            egress,
            executor,
            bytes,
        }
    }

    fn spec(&self) -> HandlerSpec {
        let digest = Digest::of(&self.bytes);
        HandlerSpec {
            kv: BTreeMap::new(),
            cartridge_id: self.cartridge.clone(),
            revision: Revision([0; 32]),
            components: BTreeMap::from([(
                "handler".to_owned(),
                ManifestComponent::Wasm(WasmComponent {
                    bytes: big_cabinet_core::DatumPin::new(
                        big_cabinet_core::reference::Location::parse(
                            "dtxt:datum:self/org.example.daybook/test",
                        )
                        .unwrap(),
                    ),
                    digest,
                    size: self.bytes.len() as u64,
                    media_type: "application/wasm".to_owned(),
                    extra: Default::default(),
                }),
            )]),
            routines: [OPERATION, RELAY]
                .into_iter()
                .map(|operation| {
                    (
                        operation.to_owned(),
                        RoutineSpec {
                            routine_key: "routine".to_owned(),
                            component: "handler".to_owned(),
                            export: "handle".to_owned(),
                        },
                    )
                })
                .collect(),
            config_doc: DocId::new(b"config"),
            config_drawer: big_cabinet_core::drawer::node::DrawerId::new(
                big_cabinet_core::drawer::GroupKey([0; 32]),
            ),
            actor: self.actor.clone(),
            routine_capabilities: BTreeMap::from([(
                "routine".to_owned(),
                self.capabilities.clone(),
            )]),
            reensure: Reensure::detached(self.cartridge.clone()),
            missing_authority: MissingAuthorityLookup::detached(self.cartridge.clone()),
        }
    }

    async fn call(
        &self,
        provider: &Arc<dyn Provider>,
        operation: &str,
        input: Value,
    ) -> Result<Body, ProviderError> {
        let caller = Caller {
            authorization: Authorization::identity(CapId::new_random()),
            actor: Uuid7::new(),
            scope: None,
        };
        provider
            .call(
                &caller,
                operation,
                &RequestContext::root(),
                &InvocationContext {
                    http: Some(HttpForm::Post {
                        query: String::new(),
                    }),
                    ..Default::default()
                },
                input,
                None,
            )
            .await
    }
}

#[cfg(feature = "quickjs-kv-test")]
mod local_kv {
    use super::*;

    async fn exercise(runtime: Arc<dyn Runtime>) {
        let bytes = std::fs::read(
            std::env::var_os("TEST_KV_GUEST_WASM")
                .expect("build the QuickJS guest per big_ndk_ts/README.md"),
        )
        .unwrap();
        let fixture = Fixture::new(runtime, bytes);
        let mut spec = fixture.spec();
        fixture.store.blobs.lock().unwrap().insert(
            BlobId::new(Digest::of(&fixture.bytes).0),
            fixture.bytes.clone(),
        );
        assert!(matches!(
            fixture.executor.ensure(&spec).await,
            Hosted::NotReady(Readiness::ExecutorUnavailable)
        ));
        let scope = big_nodule::test_kv_scope(&fixture.cartridge);
        spec.kv.insert("handler".into(), scope.clone());
        for revision in 0..2 {
            spec.revision = Revision([revision; 32]);
            let Hosted::Ready(provider) = fixture.executor.ensure(&spec).await else {
                panic!("KV component did not load")
            };
            if revision == 0 {
                let Body::Json(missing) =
                    fixture.call(&provider, OPERATION, json!({})).await.unwrap()
                else {
                    panic!()
                };
                assert_eq!(missing, json!({"value":null}));
                let Body::Json(ok) = fixture.call(&provider, RELAY, json!({})).await.unwrap()
                else {
                    panic!()
                };
                assert_eq!(ok, json!({"value":true}));
                assert_eq!(
                    scope
                        .open("preferences")
                        .unwrap()
                        .get("flag")
                        .await
                        .unwrap(),
                    Some(vec![0, 255])
                );
            }
            let Body::Json(value) = fixture.call(&provider, OPERATION, json!({})).await.unwrap()
            else {
                panic!()
            };
            assert_eq!(value, json!({"value":[0,255]}));
            drop(provider);
            fixture.executor.retire(&fixture.cartridge).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn wash() {
        exercise(wasm_rt_wasmtime::boot(None).await.unwrap()).await;
    }

    #[tokio::test]
    async fn wasmi() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let engine =
                    wcmp::Engine::with_backend(wcmp_wasm_core_wasmi::Wasmi::new()).unwrap();
                let (runtime, driver) = wasm_rt_wcmp::runtime(engine);
                let task = tokio::task::spawn_local(driver.run());
                exercise(Arc::<wasm_rt_wcmp::WcmpRuntime>::clone(&runtime)).await;
                runtime.shutdown();
                task.await.unwrap();
            })
            .await;
    }
}

/// The same scenario on every backend: the executor never looks at which engine it has.
async fn scenario(runtime: Arc<dyn Runtime>) {
    {
        {
            let fixture = Fixture::new(runtime, guest_bytes());
            let spec = fixture.spec();

            // Without the component bytes the executor is not ready, and waits to be woken for
            // exactly the component's blob.
            assert!(matches!(
                fixture.executor.ensure(&spec).await,
                Hosted::NotReady(Readiness::ArtifactsUnavailable)
            ));
            assert!(!fixture.executor.hosts(&fixture.cartridge));
            assert_eq!(
                *fixture.store.waiting.lock().unwrap(),
                [BlobId::new(Digest::of(&fixture.bytes).0)]
            );
            fixture.store.blobs.lock().unwrap().insert(
                BlobId::new(Digest::of(&fixture.bytes).0),
                fixture.bytes.clone(),
            );

            let Hosted::Ready(provider) = fixture.executor.ensure(&spec).await else {
                panic!("the executor is ready once the bytes are in the store")
            };
            assert!(fixture.executor.hosts(&fixture.cartridge));
            // A repeat `ensure` for the revision it hosts is a lookup.
            assert!(matches!(
                fixture.executor.ensure(&spec).await,
                Hosted::Ready(_)
            ));

            // The guest decoded the delivery headers the shared wire built and echoed them.
            let Body::Json(echo) = fixture
                .call(&provider, OPERATION, json!({ "hello": "wcmp" }))
                .await
                .unwrap()
            else {
                panic!("echo answers JSON")
            };
            assert_eq!(echo["input"], json!({ "hello": "wcmp" }));
            assert_eq!(
                echo["noduleCapability"],
                json!(Authorization::id_text(
                    fixture.capabilities.dispatch.unwrap()
                ))
            );

            // A second call is served by an instance of its own.
            fixture
                .call(&provider, OPERATION, json!({ "hello": "again" }))
                .await
                .unwrap();

            // The guest's own call to dispatch.local reaches the egress, signed as the nodule's
            // actor and not as anything the guest said.
            let Body::Json(relayed) = fixture
                .call(
                    &provider,
                    RELAY,
                    json!({ "operation": "org.example.callee.echo", "input": {} }),
                )
                .await
                .unwrap()
            else {
                panic!("relay answers JSON")
            };
            eprintln!("relayed: {relayed}");
            let calls = fixture.egress.calls.lock().unwrap().clone();
            assert_eq!(calls.len(), 1, "{relayed}");
            assert_eq!(calls[0].0, fixture.actor.capability);

            fixture.executor.retire(&fixture.cartridge).await;
            assert!(!fixture.executor.hosts(&fixture.cartridge));
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn on_wcmp_a_nodule_is_hosted_serves_a_dispatched_operation_and_retires() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let engine = wcmp::Engine::with_backend(wcmp_wasm_core_wasmi::Wasmi::new()).unwrap();
            let (runtime, driver) = wasm_rt_wcmp::runtime(engine);
            tokio::task::spawn_local(driver.run());
            scenario(runtime).await;
        })
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn on_wasmtime_a_nodule_is_hosted_serves_a_dispatched_operation_and_retires() {
    scenario(wasm_rt_wasmtime::boot(None).await.unwrap()).await;
}
