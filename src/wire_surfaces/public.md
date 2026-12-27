# Public API of `wire_surfaces`

Written by `cargo x guardrails api --package wire_surfaces --bless`.

External crates in signatures: none.

## wire_surfaces::snapshot

```rust
#[derive(Debug, Default)]
pub struct Problems {
    pub stale: Vec<String>,
    pub evolution: Vec<String>,
}
impl Problems {
    pub fn is_empty(&self) -> bool;
    pub fn render(&self) -> Vec<String>;
}

pub struct Snapshot { /* private fields */ }
impl Snapshot {
    pub fn generate() -> Res<Self>;
    pub fn summary(&self) -> String;
    pub fn problems(&self, dir: &Path) -> Res<Problems>;
    pub fn stabilized(&self, dir: &Path) -> Res<Vec<String>>;
    pub fn bless(&self, dir: &Path) -> Res<()>;
}
```
