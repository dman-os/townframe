# Public API of `big_nodule`

Written by `cargo x guardrails api --package big_nodule --bless`.

External crates in signatures: none.

## big_nodule

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreCartridge {
    pub id: CartridgeId,
    pub version: big_cartridges_core::Version,
    pub actor: OpenedActor,
    pub delegators: CoreDelegators,
    pub grants: std::collections::BTreeMap<
        big_cartridges_core::config::GrantKey,
        big_cartridges_core::config::GrantBody,
    >,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreDelegators {
    pub dispatch: CapId,
    pub docs: CapId,
    pub blobs: CapId,
}

pub struct NoduleService { /* private fields */ }
impl Handler<ObserveCartridgeInstalls> for NoduleService;
impl PrivilegedGrants for NoduleService;

pub struct Nodules {
    pub host: Arc<Host<NodulesHandler>>,
    pub client: Client<NodulesProtocol>,
}

pub struct NodulesConfig {
    pub authority: Client<AuthorityProtocol>,
    pub docs: Client<DocsProtocol>,
    pub drawers: Client<DrawersProtocol>,
    pub placement: Placement,
    pub actor: OpenedActor,
    pub actor_path: String,
    pub namespace: Namespace,
    pub dispatch: Arc<big_dispatch_router::Router>,
    pub dispatch_client: Client<DispatchProtocol>,
    pub dispatch_authority: CapId,
    pub cartridges: Client<CartridgesProtocol>,
    pub cartridges_authorization: Authorization,
    pub blobs: Client<big_blobs_core::BlobsProtocol>,
    pub blobs_capability: CapId,
    pub executor: Option<Arc<dyn big_nodule_exec::executor::NoduleExecutor>>,
    pub net_platform: big_nodule_exec::egress::NetPlatform,
    pub schemas: Arc<SchemaRepo>,
    pub allow_slot_takeover: bool,
    pub core_cartridge: CoreCartridge,
    pub sql: Database,
    pub granted: GrantedMethods,
}

pub type NodulesHandler = Arc<NoduleService>;

pub async fn boot(config: NodulesConfig) -> Result<(Nodules, StopToken), NodulesError>;
pub fn schema_group() -> SchemaRegistrationGroup<'static>;
```
