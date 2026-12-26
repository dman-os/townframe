# Public API of `micro_slides_manifest`

Written by `cargo x guardrails api --package micro_slides_manifest --bless`.

External crates in signatures: none.

## micro_slides_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.slides";
pub const ID: &str = "dayframe.slides";
pub const PACKAGE_VERSION: u32 = 2;
pub const PANELS_BINDING: &str = "panels";
pub const VIEW: &str = "view";

#[cfg(feature = "authoring")]
pub struct NodeAccess {
    pub permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    pub uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

pub struct Slides;
impl PackageDecl for Slides;

pub struct SlidesView;
impl ComponentDecl for SlidesView;

#[cfg(feature = "authoring")]
pub fn node_access() -> NodeAccess;
pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
