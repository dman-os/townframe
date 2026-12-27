# Public API of `micro_theme_lab_manifest`

Written by `cargo x guardrails api --package micro_theme_lab_manifest --bless`.

External crates in signatures: none.

## micro_theme_lab_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.themelab";
pub const EDITOR: &str = "editor";
pub const EDITORS_BINDING: &str = "editors";
pub const ID: &str = "dayframe.theme-lab";
pub const PACKAGE_VERSION: u32 = 3;
pub const SAVE: &str = "org.example.dayframe.themelab.save";
pub const SHELL_GET_THEME: &str = _;
pub const SHELL_NAVIGATION_RACK: &str = _;
pub const SHELL_SET_THEME: &str = _;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Editor {
    pub title: String,
    pub editor: Link,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EditorInputs {
    pub title: String,
    pub css: String,
    pub writable: bool,
    pub on_save: Link,
}

pub struct Editors;
impl CollectionDecl for Editors;
impl DeclaredCollection for Editors;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SaveRequest {
    pub title: String,
    pub css: String,
    pub copy: bool,
}

pub struct ThemeEditor;
impl ComponentDecl for ThemeEditor;
impl ParameterizedView for ThemeEditor;

pub struct ThemeLab;
impl PackageDecl for ThemeLab;

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
