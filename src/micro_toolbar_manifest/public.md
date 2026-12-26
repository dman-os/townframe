# Public API of `micro_toolbar_manifest`

Written by `cargo x guardrails api --package micro_toolbar_manifest --bless`.

External crates in signatures: none.

## micro_toolbar_manifest

```rust
pub const ACTION_CONTRACT: &str = "org.example.dayframe.toolbar.action";
pub const AUTHORITY: &str = "org.example.dayframe.toolbar";
pub const BUTTONS: &str = "org.example.dayframe.toolbar.buttons";
pub const BUTTONS_BINDING: &str = "buttons";
pub const BUTTON_KEY_SCHEMA: &str = "org.example.dayframe.toolbar.buttonKey";
pub const BUTTON_SELECTOR_SCHEMA: &str = "org.example.dayframe.toolbar.buttonSelector";
pub const BUTTON_VALUE_SCHEMA: &str = "org.example.dayframe.toolbar.button";
pub const ID: &str = "dayframe.toolbar";
pub const PACKAGE_VERSION: u32 = 1;
pub const PANELS_BINDING: &str = "panels";
pub const VIEW: &str = "view";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Button {
    pub label: String,
    pub icon: String,
    pub action: Link,
}

pub struct Toolbar;
impl PackageDecl for Toolbar;

pub struct ToolbarButtons;
impl CollectionDecl for ToolbarButtons;
impl DeclaredCollection for ToolbarButtons;

pub struct ToolbarView;
impl ComponentDecl for ToolbarView;

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
