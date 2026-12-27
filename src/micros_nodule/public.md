# Public API of `micros_nodule`

Written by `cargo x guardrails api --package micros_nodule --bless`.

External crates in signatures: `serde_json`.

## micros_nodule

```rust
pub const MICRO_NAME: &str = "main";
pub const MINTED_TAG: &str = "org.example.daybook.micros.minted";

#[derive(Debug, Serialize, Deserialize)]
pub struct AwaitHandles {
    pub since: BTreeMap<String, String>,
    pub hold_ms: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CartridgeHandles {
    pub micros: Vec<MicroHandles>,
    pub revision: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Handles {
    pub cartridge_id: String,
    pub micro: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MicroHandles {
    pub micro: String,
    pub actor: CapId,
    pub handles: MintedHandles,
    pub config: Value,
}

#[derive(Default, Clone)]
pub struct Micros;
impl Handler<AwaitHandles> for Micros;
impl Handler<Handles> for Micros;
impl big_ndk::Nodule for Micros;

#[derive(Debug, Serialize, Deserialize)]
pub enum MicrosError {
    Context(ContextError),
    Denied,
    UnknownCartridge(String),
    Upstream(String),
}
impl From<ContextError> for MicrosError;
impl std::fmt::Display for MicrosError;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MintedHandles {
    pub dispatch: CapId,
    pub docs: Option<CapId>,
    pub blobs: Option<CapId>,
    pub drawers: Option<CapId>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Moved {
    pub cartridges: BTreeMap<String, CartridgeHandles>,
}

pub fn cartridge_slot(cartridge: &CartridgeId) -> String;
pub fn micro_id(cartridge: &CartridgeId) -> String;
```
