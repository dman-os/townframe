# Public API of `micro_toolbar`

Written by `cargo x guardrails api --package micro_toolbar --bless`.

External crates in signatures: none.

## micro_toolbar

```rust
pub use micro_toolbar_manifest as contract;

pub async fn activate(context: Context) -> Result<(), Error>;
```
