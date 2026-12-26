# Public API of `micro_settings`

Written by `cargo x guardrails api --package micro_settings --bless`.

External crates in signatures: none.

## micro_settings

```rust
pub use contract::SettingsConfig;
pub use micro_settings_manifest as contract;

#[derive(Clone)]
pub struct SettingsMicro {
    pub instance: Instance,
    pub sections: Collection<String, Section>,
    pub config: Facet<SettingsConfig>,
    pub shell: ShellHandles,
}
impl SettingsMicro {
    pub fn preferences(
        &self,
        snapshot: &FacetSnapshot<SettingsConfig>,
    ) -> Option<SettingsConfig>;
    pub fn edit(
        &self,
        update: impl FnOnce(&mut SettingsConfig),
    ) -> Result<Operation, Error>;
}
impl PartialEq for SettingsMicro;

#[derive(Clone)]
pub struct ShellHandles {
    pub opened: Capability,
    pub navigation_rack: Capability,
}

pub async fn activate(context: Context) -> Result<(), Error>;
pub fn SettingsList(props: SettingsListProps) -> Element;
pub fn SettingsSection(props: SettingsSectionProps) -> Element;
```
