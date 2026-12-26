# Public API of `service_port_host_rs`

Written by `cargo x guardrails api --package service_port_host_rs --bless`.

External crates in signatures: `axum`, `futures`.

## service_port_host_rs

```rust
pub async fn serve_port<S, R>(mut sink: S, mut stream: R, router: axum::Router)
where
    S: Sink<Down> + Unpin,
    R: Stream<Item = Up> + Unpin;
```
