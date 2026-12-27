# Public API of `lexicon_contract`

Written by `cargo x guardrails api --package lexicon_contract --bless`.

External crates in signatures: `serde_json`.

## lexicon_contract

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct Contract {
    pub lexicon: Value,
    pub sidecar: Option<Value>,
}
impl Contract {
    pub fn nsid(&self) -> &str;
    pub fn surface(&self) -> Surface<'_>;
    pub fn from_files(
        files: &BTreeMap<String, String>,
    ) -> serde_json::Result<Vec<Self>>;
    pub fn read(directory: &Path) -> io::Result<Vec<Self>>;
}

pub fn assert_current(directory: &str, declared: impl IntoIterator<Item = Contract>);
pub fn nsid_of(path: &str) -> Option<&str>;
```

## lexicon_contract::evolution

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

## lexicon_contract::items

```rust
pub fn branches(position: &Value) -> Option<(Vec<&Value>, bool)>;
pub fn describe(declared: &Declared) -> String;
pub fn items(surface: &Surface) -> BTreeMap<String, Declared>;
pub fn lexicon_path(item: &str) -> String;
pub fn main_form(sidecar: &Value) -> Value;
pub fn member_id<'a>(branch: &'a Value, defs: Option<&'a Value>) -> Option<&'a str>;
```

## lexicon_contract::stability

```rust
pub const DEPRECATED: &str = "x-deprecated";
pub const SINCE: &str = "x-since";
pub const UNSTABLE: &str = "x-unstable";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Declared {
    pub since: Option<u64>,
    pub deprecated: Option<(u64, String)>,
    pub unstable: Option<String>,
}
impl Declared {
    pub fn read(object: &Map<String, Value>) -> Result<Self, String>;
    pub fn is_stable(&self) -> bool;
    pub fn revision(&self) -> Option<u64>;
}

pub fn object_revision(
    object: &Map<String, Value>,
    skip: &[&str],
) -> Result<Option<u64>, String>;
pub fn revision(value: &Value) -> Result<Option<u64>, String>;
```
