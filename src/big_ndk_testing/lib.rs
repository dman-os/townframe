//! The native test harness for nodule authors: test a [`big_ndk::Nodule`]'s handlers against a
//! real booted node, natively, without building wasm.
//!
//! [`node`] starts a builder; each registered nodule is a cartridge manifest and the Rust value that
//! serves it. [`TestNodeBuilder::boot`] boots a real in-memory `BigNode`, hosting the nodules
//! with an executor that serves them in-process in place of the wasm component, and installs their
//! cartridges. Everything else is the production path: enabling, grants, dispatch authorization and
//! the nodule's own outgoing calls (see [`executor`]). It is for tests only (cartridge authoring
//! principle 6): no node outside a test is built with it.
//!
//! ```ignore
//! let cartridge = my_cartridge_fixture(); // routines served by a `handler` component
//! let node = big_ndk_testing::node()
//!     .with_nodule(cartridge.clone(), MyNodule::default())
//!     .boot()
//!     .await;
//! node.enable(&cartridge.id).await;
//! let reply = node.call(CreateReview { /* .. */ }).await.unwrap();
//! node.stop().await;
//! ```
//!
//! The cartridge is a [`FixtureCartridge`]: its routines name a component the node must be able to
//! host, but the harness never reads the component's bytes, so placeholder bytes are fine. They are
//! put in the node's blob store because the registry service stages a version's components from
//! there; the harness then publishes the fixture through the registry (signing it as the example
//! namespace when it is unsigned, `example_cartridge!` ids) and installs the pin of that version,
//! which the nodule service resolves through the registry as in production.

#![recursion_limit = "256"]

mod executor;

#[cfg(test)]
mod smoke;

use big_cabinet::SchemaRepo;
use big_cabinet_core::authority::Authorization;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::config::Component;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::SetCartridgeGrant;
use big_cartridges_core::test_support::FixtureCartridge;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Invoke;
use big_node::BigNode;
use big_node::Config;
use big_node::StopToken;
use big_nodule::executor::NoduleExecutor;
use big_nodule_core::protocol::GetNodule;
use big_nodule_core::protocol::NoduleRecord;
use big_nodule_core::protocol::NodulesProtocol;
pub use executor::CartridgeHandles;
use executor::CoreHost;
use executor::Hosting;
use executor::NativeExecutor;
use executor::Registered;
use method_core::Unary;
use secret_utils_rs::SecretStore;
use serde_json::Value;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::Xrpc;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use service_core_rs::xrpc::DOMAIN_ERROR_FIELD;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use sqlite_rs::Database;
use sqlite_rs::SqliteRuntime;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use tower::ServiceExt;

/// Starts a [`TestNodeBuilder`].
pub fn node() -> TestNodeBuilder {
    TestNodeBuilder {
        nodules: Vec::new(),
    }
}

pub struct TestNodeBuilder {
    nodules: Vec<(FixtureCartridge, Box<dyn Registered>)>,
}

impl TestNodeBuilder {
    /// Registers a nodule: `cartridge` is its manifest, which must declare a nodule contribution with
    /// a handler, and `nodule` is what serves it. Every request is served by a clone of
    /// `nodule`, as the wasm component serves each from a fresh value, so state does not
    /// carry from one call to the next.
    pub fn with_nodule<N>(mut self, cartridge: FixtureCartridge, nodule: N) -> Self
    where
        N: big_ndk::Nodule + Clone + Send + 'static,
    {
        self.nodules
            .push((cartridge, Box::new(Hosting(Mutex::new(nodule)))));
        self
    }

    /// Boots the node and installs every registered cartridge. The nodules are not enabled: grants
    /// are set and [`TestNode::enable`] called by the test, in whatever order it is exercising.
    pub async fn boot(self) -> TestNode {
        let Self { nodules } = self;
        let mut cartridges = Vec::new();
        let mut registered = BTreeMap::new();
        for (cartridge, nodule) in nodules {
            registered.insert(cartridge.id.clone(), nodule);
            cartridges.push(cartridge);
        }
        let secrets = secrets().await;
        let runtime = Arc::new(SqliteRuntime::new(Default::default()));
        let sql = runtime.ephemeral(&[]).expect("an ephemeral database");
        let config = config(
            secrets,
            sql,
            big_repo::Storage::memory(&runtime).expect("in-memory repo storage"),
        );
        let hosting = Arc::new(OnceLock::new());
        let (node, stop) = BigNode::boot_with(config, {
            let hosting = Arc::clone(&hosting);
            move |deps| async move {
                // The core cartridge's nodule is the production wasm one, hosted by the production
                // executor; only the authors' nodules are native.
                let (wasm, wasm_stop) =
                    big_nodule_wasm::boot(deps.blobs, deps.dispatch.clone(), false).await?;
                let executor = NativeExecutor::new(
                    CoreHost {
                        cartridge_id: deps.core_cartridge,
                        wasm,
                    },
                    registered,
                    deps.dispatch,
                );
                hosting
                    .set(Arc::clone(&executor))
                    .unwrap_or_else(|_| unreachable!("the node boots once"));
                let (stop, spawner) = service_utils_rs::StopToken::new();
                // The executor stops what a test left enabled when the node is stopped, after the
                // nodule service that calls it and before the services it calls.
                let stopping = Arc::clone(&executor);
                spawner
                    .spawn({
                        let spawner = spawner.clone();
                        async move {
                            spawner.cancelled().await;
                            stopping.stop_all().await;
                        }
                    })
                    .expect("a fresh stop token accepts tasks");
                Ok((executor as Arc<dyn NoduleExecutor>, stop.then(wasm_stop)))
            }
        })
        .await
        .expect("booting the test node");
        let node = TestNode {
            node,
            stop,
            executor: hosting
                .get()
                .cloned()
                .expect("the node booted its executor"),
            _runtime: runtime,
        };
        for cartridge in cartridges {
            let pin = node.node.publish_fixture(&cartridge).await;
            node.nodules(InstallCartridge { cartridge: pin }).await;
        }
        node
    }
}

/// Why [`TestNode::call`] failed.
#[derive(Debug, PartialEq)]
pub enum CallError<E> {
    /// The method's own typed error, from the handler.
    Method(E),
    /// Dispatch refused or could not complete the call (denied, not ready, a provider failure
    /// that is not the method's error, ..).
    Dispatch(DispatchError),
}

/// The node's XRPC router served without a socket, from [`TestNode::caller`].
#[derive(Clone)]
pub struct NodeCaller(axum::Router);

impl NodeCaller {
    /// Calls `M` as the operator, which the router admits when no credential is presented.
    pub async fn call<M: Unary>(&self, input: M) -> Result<M::Output, ClientError<M::Error>> {
        service_client_core_rs::Client::new(Xrpc(self.clone()))
            .call(RequestContext::root(), input)
            .await
    }

    /// Calls `M` presenting `authorization` as its credential: a cartridge's
    /// [`CartridgeHandles::actor`] signing for one of its routines' `dispatch` capability.
    pub async fn call_as<M: Unary>(
        &self,
        authorization: Authorization,
        input: M,
    ) -> Result<M::Output, ClientError<M::Error>> {
        service_client_core_rs::Client::new(Xrpc(self.clone()))
            .call_with(RequestContext::root(), authorization.metadata(), input)
            .await
    }
}

impl HttpTransport for NodeCaller {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let XrpcBody::Json(body) = request.body else {
            panic!("the node's methods carry JSON bodies only");
        };
        let mut builder = http::Request::builder()
            .method(request.method)
            .uri(format!("/{}", request.path));
        *builder.headers_mut().unwrap() = request.headers;
        let response = self
            .0
            .clone()
            .oneshot(builder.body(axum::body::Body::from(body)).unwrap())
            .await
            .unwrap_or_else(|never| match never {});
        let (parts, body) = response.into_parts();
        Ok(XrpcResponse {
            status: parts.status,
            headers: parts.headers,
            body: XrpcBody::json(axum::body::to_bytes(body, usize::MAX).await.unwrap()),
        })
    }
}

/// A real in-memory node hosting the registered nodules natively. Stop it with
/// [`TestNode::stop`].
pub struct TestNode {
    node: BigNode,
    stop: StopToken,
    executor: Arc<NativeExecutor>,
    _runtime: Arc<SqliteRuntime>,
}

impl TestNode {
    /// The booted node, for what the wrappers here do not cover.
    pub fn big_node(&self) -> &BigNode {
        &self.node
    }

    /// A caller over the node's own XRPC router, in process: it acts as the operator (the root
    /// capability) the way `day`'s embedded connection does, and [`NodeCaller::call_as`] acts as
    /// any other holder. It is also the [`HttpTransport`] a typed client of the node takes.
    pub fn caller(&self) -> NodeCaller {
        NodeCaller(
            big_dispatch::xrpc_router(
                self.node.dispatch.client.clone(),
                big_dispatch::Anonymous::Acts(Authorization::identity(self.node.authority.root)),
                big_dispatch::Edge::Embedded,
            )
            .into_router(),
        )
    }

    /// What the node minted for the nodule of `cartridge_id` (its actor and each routine's
    /// capabilities), as of its last reconcile: a test calls as the cartridge with them instead
    /// of as the operator. `None` until the nodule is enabled. A grant change re-mints them, so ask again after
    /// changing one.
    pub fn handles(&self, cartridge_id: &CartridgeId) -> Option<CartridgeHandles> {
        self.executor.handles(cartridge_id)
    }

    /// Calls method `M` through dispatch as the operator, with no budget. The handler's own
    /// error comes back typed as [`CallError::Method`], as it does for a typed client of the
    /// operation; anything dispatch itself refused is [`CallError::Dispatch`].
    pub async fn call<M: Unary>(&self, input: M) -> Result<M::Output, CallError<M::Error>> {
        let output = self
            .invoke(
                M::XRPC.nsid,
                serde_json::to_value(input).expect("a method input serializes"),
                InvocationContext::default(),
                RequestContext::root(),
            )
            .await
            .map_err(|error| match error {
                // The provider's own error is the XRPC domain envelope the handler wrote.
                DispatchError::Provider { status, body } => body
                    .get(DOMAIN_ERROR_FIELD)
                    .and_then(|typed| serde_json::from_value(typed.clone()).ok())
                    .map_or(
                        CallError::Dispatch(DispatchError::Provider { status, body }),
                        CallError::Method,
                    ),
                other => CallError::Dispatch(other),
            })?;
        Ok(serde_json::from_value(output).unwrap_or_else(|error| {
            panic!("{} answered an unexpected shape: {error}", M::XRPC.nsid)
        }))
    }

    /// Invokes `operation` through dispatch as the operator, under `request` (its budget, request
    /// id and trace) and `context`.
    pub async fn invoke(
        &self,
        operation: &str,
        input: Value,
        context: InvocationContext,
        request: RequestContext,
    ) -> Result<Value, DispatchError> {
        self.node
            .dispatch
            .client
            .call_with(
                request,
                Authorization::identity(self.node.authority.root).metadata(),
                Invoke::json(operation, input, context),
            )
            .await
            .map(|output| output.body.into_json())
            .map_err(|error| match error {
                ClientError::Method(error) => error,
                ClientError::Transport { message, .. } => panic!("transport failed: {message}"),
            })
    }

    /// Enables the nodule of `cartridge_id`, which starts hosting it.
    pub async fn enable(&self, cartridge_id: &CartridgeId) -> NoduleRecord {
        self.set_enabled(cartridge_id, true).await
    }

    pub async fn set_enabled(&self, cartridge_id: &CartridgeId, enabled: bool) -> NoduleRecord {
        self.nodules(SetCartridgeEnabled {
            cartridge_id: cartridge_id.clone(),
            component: Component::Nodule,
            enabled,
        })
        .await;
        self.record(cartridge_id).await
    }

    /// Grants the cartridge `cartridge_id` the methods in `methods`, each as a grant datum of its
    /// own in the cartridge's config document, so its nodule holds them as a dispatch capability
    /// minted from them. A grant states no privilege, so `methods.privileged` is not carried. Grants already made stay. The grant is bounded by what the nodule's cartridge
    /// requested and by the nodule service's own dispatch authority, and the record says whether
    /// it was applied.
    pub async fn grant(&self, cartridge_id: &CartridgeId, methods: DispatchScope) -> NoduleRecord {
        let grants = methods
            .operations
            .into_iter()
            .map(GrantKey::Method)
            .chain(methods.authorities.into_iter().map(GrantKey::Authority));
        for grant in grants {
            self.nodules(SetCartridgeGrant {
                cartridge_id: cartridge_id.clone(),
                grant,
                value: Some(GrantBody::present()),
            })
            .await;
        }
        self.record(cartridge_id).await
    }

    /// Clears the grant datums for `methods` from the config document of `cartridge_id`, which
    /// revokes them: the nodule is re-minted a capability without them.
    pub async fn revoke(&self, cartridge_id: &CartridgeId, methods: DispatchScope) -> NoduleRecord {
        let grants = methods
            .operations
            .into_iter()
            .map(GrantKey::Method)
            .chain(methods.authorities.into_iter().map(GrantKey::Authority));
        for grant in grants {
            self.nodules(SetCartridgeGrant {
                cartridge_id: cartridge_id.clone(),
                grant,
                value: None,
            })
            .await;
        }
        self.record(cartridge_id).await
    }

    async fn record(&self, cartridge_id: &CartridgeId) -> NoduleRecord {
        self.nodules(GetNodule {
            cartridge_id: cartridge_id.clone(),
        })
        .await
    }

    /// Stops the node: the nodules, then the services behind them.
    pub async fn stop(self) {
        let Self { node, stop, .. } = self;
        drop(node);
        stop.stop().await.expect("stopping the test node");
    }

    async fn nodules<M>(&self, method: M) -> M::Output
    where
        M: Unary,
        M::Error: std::fmt::Debug,
        service_client_native_rs::Transport<NodulesProtocol>:
            service_client_core_rs::UnaryTransport<M>,
    {
        self.node
            .nodules
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(self.node.authority.root).metadata(),
                method,
            )
            .await
            .expect("a nodule service call as the operator")
    }
}

// The secrets and node config below copy the private helpers of `big_node`'s e2e module
// (`src/big_node/e2e/mod.rs`): the duplication is accepted and logged in the nodule runtime
// ledger.

async fn secrets() -> Arc<SecretStore> {
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    Arc::new(SecretStore::boot_with_store(keyring).await.unwrap())
}

fn config(secrets: Arc<SecretStore>, sql: Database, storage: big_repo::Storage) -> Config {
    Config {
        repo: big_repo::Config {
            node_identity_seed: [47; 32],
            storage,
            scope_key: "big-ndk-testing".into(),
            hidden_parts: Default::default(),
            automerge_frontier_group_scope: Default::default(),
            causal_checkpoint_group_scope: Default::default(),
            group_part_group_scope: Default::default(),
        },
        sql,
        schemas: Arc::new(SchemaRepo::open([]).expect("an empty schema repo")),
        secrets,
        index_concurrency: NonZeroUsize::new(2).unwrap(),
        blob_storage: big_blobs::Storage::memory().unwrap(),
        listeners: Default::default(),
        peers: None,
        allow_slot_takeover: false,
        allow_host_loopback: false,
        upload_hold_grace: None,
    }
}
