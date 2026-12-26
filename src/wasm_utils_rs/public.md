# Public API of `wasm_utils_rs`

Written by `cargo x guardrails api --package wasm_utils_rs --bless`.

External crates in signatures: `serde`.

## wasm_utils_rs::codecs::datetime

```rust
pub fn deserialize<'a, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<Datetime, D::Error>;
pub fn serialize<S: serde::Serializer>(
    datetime: &Datetime,
    serializer: S,
) -> Result<S::Ok, S::Error>;
```

## wasm_utils_rs::codecs::datetime::option

```rust
pub fn deserialize<'a, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<Option<Datetime>, D::Error>;
pub fn serialize<S: serde::Serializer>(
    option: &Option<Datetime>,
    serializer: S,
) -> Result<S::Ok, S::Error>;
```

## wasm_utils_rs::wit

```rust
impl From<Datetime> for Timestamp;
impl From<Timestamp> for Datetime;
```

## wasm_utils_rs::wit::utils

```rust
pub use crate::wit::townframe::api_utils::utils::Datetime;
pub use crate::wit::townframe::api_utils::utils::ErrorInternal;
pub use crate::wit::townframe::api_utils::utils::ErrorsValidation;
pub use crate::wit::townframe::api_utils::utils::Json;
pub use crate::wit::townframe::api_utils::utils::Uuid;
pub use crate::wit::townframe::api_utils::utils::noop;
```
