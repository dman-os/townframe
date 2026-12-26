# Public API of `micro_sample`

Written by `cargo x guardrails api --package micro_sample --bless`.

External crates in signatures: none.

## micro_sample

```rust
pub const AUTHORITY: &str = "org.example.dayframe.sample";
pub const CONFIG_KEY: &str = "main";
pub const CONFIG_NAME: &str = "sample";
pub const CONFIG_TAG: &str = "org.example.dayframe.sample.config";
pub const DETAIL: &str = "detail";
pub const ID: &str = "dayframe.sample";
pub const PACKAGE_VERSION: u32 = 1;
pub const PANELS_BINDING: &str = "panels";
pub const SECTIONS_BINDING: &str = "sections";

pub struct Sample;
impl PackageDecl for Sample;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SampleConfig {
    pub enabled: bool,
    pub greeting: String,
}

pub struct SampleDetailView;
impl ComponentDecl for SampleDetailView;

pub struct SampleFacet;
impl ConfigDecl for SampleFacet;

pub async fn activate(context: Context) -> Result<(), Error>;
pub fn manifest() -> MicroManifest;
pub fn seed_mock_defaults(documents: &DocumentService);
pub fn sidecar() -> Sidecar;
```
