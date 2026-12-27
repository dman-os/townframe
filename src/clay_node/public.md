# Public API of `clay_node`

Written by `cargo x guardrails api --package clay_node --bless`.

External crates in signatures: `futures`, `serde_json`, `tokio`.

## clay_node

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct CartridgeAccess {
    pub cartridge_id: CartridgeId,
    pub permbinds: BTreeMap<String, Permbind>,
    pub grants: Vec<CartridgeGrantRecord>,
}

#[derive(Debug, Clone)]
pub struct CartridgeMicro {
    pub micro: String,
    pub manifest_json: Vec<u8>,
    pub component: Vec<u8>,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct InstallConfig {
    pub tag: String,
    pub key: String,
    pub value: serde_json::Map<String, serde_json::Value>,
    pub blob_drawers: Option<Vec<DrawerId>>,
}

#[derive(Clone)]
pub struct MicroEgress { /* private fields */ }
impl MicroEgress {
    pub async fn install(
        dispatch: Client<DispatchProtocol>,
        minter: Authorization,
        actor: &OpenedActor,
        scope: DispatchScope,
    ) -> Result<Self, ClientError<DispatchError>>;
    pub fn capability(&self) -> Option<CapId>;
}
impl DispatchEgress for MicroEgress;

#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct MicroInstall {
    pub micro: String,
    pub methods: BTreeSet<String>,
    pub drawers: Vec<(DrawerId, DrawerAccess)>,
    pub config: Option<InstallConfig>,
}

#[cfg(not(target_arch = "wasm32"))]
pub struct NodeComposition { /* private fields */ }
#[cfg(not(target_arch = "wasm32"))]
impl NodeComposition {
    pub async fn boot(config: NodeConfig) -> Res<Self>;
    pub fn node(&self) -> &big_node::BigNode;
    pub async fn sync_cartridge_micros(&mut self) -> Res<Vec<Res<CartridgeMicro>>>;
    pub fn egress(&self, micro: &str) -> Option<Arc<dyn DispatchEgress>>;
    pub fn doc_capability(&self, micro: &str) -> Option<CapId>;
    pub fn handles_changed(
        &self,
        micro: &str,
    ) -> Option<tokio::sync::watch::Receiver<u64>>;
    pub fn config_datum(
        &self,
        micro: &str,
    ) -> Option<&(String, String, serde_json::Value)>;
    pub async fn install_micro(&mut self, install: MicroInstall) -> Res<()>;
    pub fn operator(&self) -> Operator;
    pub fn operator_transport(&self) -> OperatorTransport;
    pub fn address(&self) -> String;
    pub async fn stop(self) -> Res<()>;
}

#[cfg(not(target_arch = "wasm32"))]
pub struct NodeConfig {
    pub root: PathBuf,
    pub bootstrap: Vec<String>,
    pub schemas: Arc<big_cabinet::SchemaRepo>,
    pub installs: Vec<MicroInstall>,
    pub serve: bool,
}

#[derive(Clone)]
pub struct Operator { /* private fields */ }
impl Operator {
    pub async fn call<M: Unary>(
        &self,
        request: M,
    ) -> Result<M::Output, ClientError<M::Error>>;
    pub fn poll_datums(
        &self,
        request: PollDatums,
    ) -> BoxFuture<'static, Result<DatumPage, ClientError<DocsError>>>;
    pub fn list_drawers(
        &self,
    ) -> BoxFuture<'static, Result<DrawerViews, ClientError<DrawersError>>>;
    pub fn list_members(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerMembers, ClientError<DrawersError>>>;
    pub fn list_invites(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerInvites, ClientError<DrawersError>>>;
    pub async fn installed_version(&self, name: &str) -> Res<Option<Version>>;
    pub async fn install_package(
        &self,
        manifest_json: &[u8],
        component: Vec<u8>,
        permbinds: BTreeMap<String, Permbind>,
        uses: BTreeMap<String, RoutineUse>,
    ) -> Res<CartridgeId>;
    pub async fn install_service(
        &self,
        recipe_json: &[u8],
        component: Vec<u8>,
    ) -> Res<CartridgeId>;
    pub async fn install_records(
        &self,
        name: &str,
        authority: Option<String>,
        version: Version,
        lexicons: BTreeMap<Nsid, serde_json::Value>,
        sidecars: BTreeMap<Nsid, serde_json::Value>,
    ) -> Res<CartridgeId>;
    pub async fn access(&self) -> Res<Vec<CartridgeAccess>>;
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct OperatorTransport { /* private fields */ }
#[cfg(not(target_arch = "wasm32"))]
impl HttpTransport for OperatorTransport;
#[cfg(not(target_arch = "wasm32"))]
impl RemoteXrpc for OperatorTransport;

pub struct RemoteComposition { /* private fields */ }
impl RemoteComposition {
    pub fn open(
        operator: impl RemoteXrpc + 'static,
        guests: impl RemoteXrpc + 'static,
    ) -> Self;
    pub fn operator(&self) -> Operator;
    pub async fn sync_cartridge_micros(&mut self) -> Res<Vec<Res<CartridgeMicro>>>;
    pub fn egress(&self, micro: &str) -> Option<Arc<dyn DispatchEgress>>;
    pub fn doc_capability(&self, micro: &str) -> Option<CapId>;
    pub fn handles_changed(
        &self,
        micro: &str,
    ) -> Option<tokio::sync::watch::Receiver<u64>>;
    pub async fn stop(self);
}

#[cfg(not(target_arch = "wasm32"))]
pub fn read_tickets(path: &Path) -> Res<Vec<String>>;
```

## clay_node::test_support

`#[cfg(all(not(target_arch = "wasm32"), any(test, feature = "test-support")))]`

```rust
pub const NOTE: &str = "org.example.note";

pub async fn create_drawer(node: &big_node::BigNode, name: &str) -> DrawerId;
pub async fn create_note(
    node: &big_node::BigNode,
    drawer: &DrawerId,
    text: &str,
) -> DocId;
pub async fn read_datums(
    egress: &Arc<dyn DispatchEgress>,
    doc_id: &DocId,
) -> (u16, Value);
pub fn no_schemas() -> Arc<big_cabinet::SchemaRepo>;
pub fn note_schemas() -> Arc<big_cabinet::SchemaRepo>;
```
