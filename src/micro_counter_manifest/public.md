# Public API of `micro_counter_manifest`

Written by `cargo x guardrails api --package micro_counter_manifest --bless`.

External crates in signatures: none.

## micro_counter_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.counter";
pub const BADGE: &str = "badge";
pub const CONFIG_KEY: &str = "count";
pub const CONFIG_NAME: &str = "counter";
pub const CONFIG_TAG: &str = "org.example.dayframe.counter.config";
pub const COUNT: &str = "count";
pub const COUNT_CONTRACT: &str = "org.example.dayframe.counter.count";
pub const ID: &str = "dayframe.counter";
pub const INCREMENT: &str = "increment";
pub const PACKAGE_VERSION: u32 = 2;
pub const PANELS_BINDING: &str = "panels";
pub const SECTIONS_BINDING: &str = "sections";
pub const TOOLBAR_BINDING: &str = "toolbar";
pub const VIEW: &str = "view";

pub struct Counter;
impl PackageDecl for Counter;

pub struct CounterBadge;
impl ComponentDecl for CounterBadge;

pub struct CounterConfig;
impl ConfigDecl for CounterConfig;

pub struct CounterView;
impl ComponentDecl for CounterView;

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
