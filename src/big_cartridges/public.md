# Public API of `big_cartridges`

Written by `cargo x guardrails api --package big_cartridges --bless`.

External crates in signatures: none.

## Datums

```rust
// com.atproto.lexicon.schema, unstable
struct schema {}

// org.example.daybook.cartridge.component, unstable
struct component {}

// org.example.daybook.lexicon.sidecar, unstable
struct Sidecar {
    schema: String,
}
```

## big_cartridges

```rust
pub struct CartridgeService { /* private fields */ }

pub struct Cartridges {
    pub host: Arc<Host<CartridgesHandler>>,
    pub client: Client<CartridgesProtocol>,
    pub publisher: String,
    pub registry_drawer: DocId,
    pub granted: GrantedMethods,
}

pub struct CartridgesConfig {
    pub authority: Client<AuthorityProtocol>,
    pub docs: Client<DocsProtocol>,
    pub placement: Placement,
    pub actor: OpenedActor,
    pub namespace: Namespace,
    pub blobs: Arc<BlobService>,
    pub node_key: NodeKey,
    pub sql: Database,
}

pub type CartridgesHandler = Arc<CartridgeService>;

pub struct NodeKey {
    pub public_key: [u8; 32],
    pub sign: NodeSigner,
}

pub type NodeSigner = Arc<dyn Fn(&[u8]) -> [u8; 64] + Send + Sync>;

pub async fn boot(config: CartridgesConfig) -> Res<(Cartridges, StopToken)>;
pub fn schema_groups() -> [SchemaRegistrationGroup<'static>; 2];
```

## big_cartridges::import

```rust
pub use big_cartridges_core::CLAY_MICRO_MANIFEST_SCHEMA;

pub const MICRO_COMPONENT_ARTIFACT: &str = "component";

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    Manifest(String),
    Component(String),
    Blob(String),
    Registry(CartridgesError),
    Transport(String),
}

pub async fn micro_pair(
    cartridges: &Client<CartridgesProtocol>,
    blobs: &BlobService,
    authorization: Authorization,
    component: Vec<u8>,
    manifest_json: &[u8],
) -> Result<PublishedCartridgeVersion, ImportError>;
```
