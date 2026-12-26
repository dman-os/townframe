# Public API of `dioxus_storm`

Written by `cargo x guardrails api --package dioxus_storm --bless`.

External crates in signatures: `dioxus_core`.

## dioxus_storm

```rust
pub struct Storm { /* private fields */ }
impl Storm {
    pub fn of(app: fn() -> dioxus_core::Element) -> Self;
    pub fn with_props<P: Clone + 'static, M: 'static>(
        app: impl ComponentFunction<P, M>,
        props: P,
    ) -> Self;
    pub fn viewport(mut self, width: f64, height: f64) -> Self;
    pub fn steps(mut self, steps: usize) -> Self;
    pub fn run(&self, seed: u64) -> BTreeMap<String, usize>;
    pub fn run_seeds(&self, seeds: Range<u64>) -> BTreeMap<String, usize>;
}
```
