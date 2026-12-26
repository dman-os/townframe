# Public API of `macros`

Written by `cargo x guardrails api --package macros --bless`.

External crates in signatures: none.

## macros

```rust
#[proc_macro_attribute]
pub fn datum(args: TokenStream, item: TokenStream) -> TokenStream;
```
