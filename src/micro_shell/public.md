# Public API of `micro_shell`

Written by `cargo x guardrails api --package micro_shell --bless`.

External crates in signatures: none.

## micro_shell

```rust
pub use clay_dioxus_kit::Renderer;
pub use micro_shell_manifest as contract;

#[derive(Clone, PartialEq)]
pub struct HostInputs {
    pub width: ReadSignal<f64>,
    pub height: ReadSignal<f64>,
    pub insets: ReadSignal<Insets>,
    pub platform_back: Signal<u64>,
    pub can_back: Signal<bool>,
    pub renderer: Renderer,
    pub start: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Insets {
    pub top: f64,
    pub right: f64,
    pub bottom: f64,
    pub left: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Plate { /* private fields */ }
impl Plate {
    pub fn standing_for(id: &str) -> Self;
}

pub async fn activate(context: Context) -> Result<(), Error>;
pub fn PlateFigure(plate: Plate, captioned: bool) -> Element;
```

## micro_shell::history

```rust
#[derive(Debug, PartialEq)]
pub enum Command {
    Push(u64, Option<String>),
    Replace(u64, Option<String>),
    Go(i32),
}

#[derive(Clone)]
pub struct History { /* private fields */ }
impl History {
    pub fn new(
        controls: bool,
        initial: String,
        apply: impl Fn(Command) + 'static,
    ) -> Self;
    pub fn arrive(&self, id: Option<u64>, hash: String);
}
```

## micro_shell::locations

```rust
#[derive(Clone)]
pub struct Locations(pub Rc<dyn Resolver>);

#[derive(Clone, PartialEq)]
pub struct Place { /* private fields */ }
impl Place {
    pub fn address(&self) -> Option<&str>;
    pub fn open(&self, address: String);
    pub fn use_theme(&self) -> Option<String>;
    pub async fn apply(&self, css: String) -> Result<(), String>;
}

pub trait Resolver {
    fn address(&self, panel: &str) -> Option<String>;
    fn resolve(
        &self,
        address: &str,
        panels: &[Row<String, Panel>],
    ) -> Result<String, String>;
}
```
