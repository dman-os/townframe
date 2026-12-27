# Public API of `micro_settings_manifest`

Written by `cargo x guardrails api --package micro_settings_manifest --bless`.

External crates in signatures: none.

## micro_settings_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.settings";
pub const CONFIG_KEY: &str = "main";
pub const CONFIG_NAME: &str = "settings";
pub const CONFIG_TAG: &str = "org.example.dayframe.settings.config";
pub const ID: &str = "dayframe.settings";
pub const LIST: &str = "list";
pub const PACKAGE_VERSION: u32 = 1;
pub const PANELS_BINDING: &str = "panels";
pub const SECTION: &str = "section";
pub const SECTIONS: &str = "org.example.dayframe.settings.sections";
pub const SECTIONS_BINDING: &str = "sections";
pub const SECTION_KEY_SCHEMA: &str = "org.example.dayframe.settings.sectionKey";
pub const SECTION_SELECTOR_SCHEMA: &str = "org.example.dayframe.settings.sectionSelector";
pub const SECTION_VALUE_SCHEMA: &str = "org.example.dayframe.settings.section";
pub const SHELL_NAVIGATION_RACK: &str = _;
pub const SHELL_OPENED: &str = _;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Section {
    pub title: String,
    pub detail: Link,
}

pub struct Settings;
impl PackageDecl for Settings;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SettingsConfig {
    pub hidden: BTreeSet<String>,
    pub order: Vec<String>,
}
impl SettingsConfig {
    pub fn rank(&self, micro: &str) -> usize;
}

pub struct SettingsListView;
impl ComponentDecl for SettingsListView;

pub struct SettingsPreferences;
impl ConfigDecl for SettingsPreferences;

pub struct SettingsSectionView;
impl ComponentDecl for SettingsSectionView;

pub struct SettingsSections;
impl CollectionDecl for SettingsSections;
impl DeclaredCollection for SettingsSections;

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
