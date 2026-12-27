# Public API of `micro_layout_manifest`

Written by `cargo x guardrails api --package micro_layout_manifest --bless`.

External crates in signatures: none.

## micro_layout_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.layout";
pub const CONFIG_KEY: &str = "main";
pub const CONFIG_NAME: &str = "layout";
pub const CONFIG_TAG: &str = "org.example.dayframe.layout.config";
pub const ID: &str = "dayframe.layout";
pub const PACKAGE_VERSION: u32 = 2;
pub const PANELS: &str = "org.example.dayframe.layout.panels";
pub const PANELS_BINDING: &str = "panels";
pub const PANEL_KEY_SCHEMA: &str = "org.example.dayframe.layout.panelKey";
pub const PANEL_SELECTOR_SCHEMA: &str = "org.example.dayframe.layout.panelSelector";
pub const PANEL_VALUE_SCHEMA: &str = "org.example.dayframe.layout.panel";
pub const SHELL_NAVIGATION_RACK: &str = _;
pub const SHELL_PANELS_BINDING: &str = "shell-panels";
pub const VIEW: &str = "view";

pub struct Layout;
impl PackageDecl for Layout;

pub struct LayoutArrangement;
impl ConfigDecl for LayoutArrangement;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LayoutConfig {
    pub visible: Vec<String>,
}

pub struct LayoutPanels;
impl CollectionDecl for LayoutPanels;
impl DeclaredCollection for LayoutPanels;

pub struct LayoutView;
impl ComponentDecl for LayoutView;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Panel {
    pub title: String,
    pub content: Link,
}

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
