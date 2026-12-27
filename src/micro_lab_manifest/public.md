# Public API of `micro_lab_manifest`

Written by `cargo x guardrails api --package micro_lab_manifest --bless`.

External crates in signatures: none.

## micro_lab_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.lab";
pub const ID: &str = "dayframe.lab";
pub const NOTE: &str = "org.example.note";
pub const NOTE_KEY: &str = "org.example.note/main";
pub const PACKAGE_VERSION: u32 = 2;
pub const PANELS_BINDING: &str = "panels";
pub const VIEW: &str = "view";

pub struct Lab;
impl PackageDecl for Lab;

pub struct LabView;
impl ComponentDecl for LabView;

#[cfg(feature = "authoring")]
pub struct NodeAccess {
    pub permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    pub uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

#[cfg(feature = "authoring")]
pub fn node_access() -> NodeAccess;
pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
