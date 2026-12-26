# Public API of `am_utils_rs`

Written by `cargo x guardrails api --package am_utils_rs --bless`.

External crates in signatures: `automerge`, `autosurgeon`, `camino`, `serde`.

## am_utils_rs

```rust
pub fn parse_commit_heads<S: AsRef<str>>(heads: &[S]) -> Res<Arc<[ChangeHash]>>;
pub fn serialize_commit_heads(heads: &[ChangeHash]) -> Vec<String>;
```

## am_utils_rs::codecs

```rust
pub use json::ThroughJson;
```

## am_utils_rs::codecs::date

```rust
pub fn hydrate<'a, D: autosurgeon::ReadDoc>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<Timestamp, autosurgeon::HydrateError>;
pub fn reconcile<R: autosurgeon::Reconciler>(
    ts: &Timestamp,
    mut reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::codecs::json

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct ThroughJson<T>(pub T);
impl<T> From<T> for ThroughJson<T>;
impl<T> autosurgeon::Hydrate for ThroughJson<T>
where
    T: serde::de::DeserializeOwned;
impl<T> autosurgeon::Reconcile for ThroughJson<T>
where
    T: serde::Serialize;
impl<T> std::ops::Deref for ThroughJson<T>;
impl<T> std::ops::DerefMut for ThroughJson<T>;

pub fn from_value<T: serde::de::DeserializeOwned>(
    value: serde_json::Value,
) -> Result<T, HydrateError>;
pub fn hydrate<'a, D: ReadDoc, T: serde::de::DeserializeOwned>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<T, HydrateError>;
pub fn hydrate_value<'a, D: ReadDoc>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<serde_json::Value, HydrateError>;
pub fn reconcile<T: serde::Serialize, R: Reconciler>(
    value: &T,
    reconciler: R,
) -> Result<(), R::Error>;
pub fn reconcile_value<R: Reconciler>(
    value: &serde_json::Value,
    mut reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::codecs::path

```rust
pub fn hydrate<'a, D: ReadDoc>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<PathBuf, HydrateError>;
pub fn reconcile<R: Reconciler>(
    path: &std::path::Path,
    mut reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::codecs::skip

```rust
pub fn hydrate<'a, D: ReadDoc, T: Default>(
    _doc: &D,
    _obj: &ObjId,
    _prop: autosurgeon::Prop<'a>,
) -> Result<T, HydrateError>;
pub fn reconcile<T: Default, R: Reconciler>(
    _value: &T,
    _reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::codecs::through_str

```rust
pub fn hydrate<'a, D: ReadDoc, T: FromStr>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<T, HydrateError>;
pub fn reconcile<T: AsRef<str>, R: Reconciler>(
    value: &T,
    mut reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::codecs::utf8_path

```rust
pub fn hydrate<'a, D: ReadDoc>(
    doc: &D,
    obj: &ObjId,
    prop: autosurgeon::Prop<'a>,
) -> Result<Utf8PathBuf, HydrateError>;
pub fn reconcile<R: Reconciler>(
    path: &Utf8PathBuf,
    mut reconciler: R,
) -> Result<(), R::Error>;
```

## am_utils_rs::prelude

```rust
pub use automerge;
pub use autosurgeon;
pub use crate::codecs::ThroughJson;
```
