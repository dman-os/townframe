# Public API of `wire_surfaces`

Written by `cargo x guardrails api --package wire_surfaces --bless`.

External crates in signatures: `serde_json`.

## wire_surfaces::evolution

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Difference {
    pub path: String,
    pub severity: Severity,
    pub what: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    Compatible,
    Breaking,
}

#[derive(Debug, Clone, Copy)]
pub struct Surface<'a> {
    pub lexicon: &'a Value,
    pub sidecar: Option<&'a Value>,
}
impl<'a> Surface<'a> {
    pub fn of(lexicon: &'a Value) -> Self;
}

pub fn classify(old: &Value, new: &Value) -> Vec<Difference>;
pub fn violations(nsid: &str, old: Surface, new: Surface) -> Vec<String>;
```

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
