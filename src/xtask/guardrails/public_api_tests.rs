use super::*;

fn render(files: &[(&str, &str)]) -> String {
    let directory = tempfile::tempdir().unwrap();
    for (name, text) in files {
        let path = directory.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let external = ["serde_json", "tokio", "uuid"].map(String::from).into();
    PublicApi::read("krate", &directory.path().join("lib.rs"), &external)
        .unwrap()
        .render()
}

#[test]
fn a_module_reads_as_its_rust_declarations() {
    let rendered = render(&[
        (
            "lib.rs",
            r#"
                //! Crate docs.
                pub mod node;
                mod hidden { pub struct Unreachable; }
                "#,
        ),
        (
            "node.rs",
            r#"
                use serde_json::Value;
                /// A docs line that must not show.
                #[derive(Debug, Clone)]
                #[serde(rename_all = "camelCase")]
                pub struct Info { /// field docs
                    pub id: [u8; 16], pub body: Value, secret: tokio::sync::Mutex<u8> }
                #[macros::datum(authority = "org.example", name = "note")]
                pub struct Note { #[serde(default)] pub text: String }
                pub struct Opaque { secret: u8 }
                pub struct Wrapper(pub u32, String);
                #[non_exhaustive]
                pub enum Failure { #[error("no: {0}")] Denied(String), Lost { at: u64 } }
                impl Info {
                    pub const LIMIT: usize = 16;
                    pub const COMPUTED: usize = 4 * 4;
                    pub fn new<T>(from: T) -> Self where T: Into<Value> { todo!() }
                    fn private(&self) {}
                }
                impl std::fmt::Display for Failure { fn fmt(&self) {} }
                pub trait Store { type Key; const KIND: &'static str; fn get(&self, key: Self::Key) -> bool; fn close(&self) {} }
                trait Internal {}
                impl Internal for Info {}
                pub const NAME: &str = "org.example.node";
                pub async fn open(path: &str) -> Result<Info, Failure> { todo!() }
                #[cfg(test)]
                pub fn only_in_tests() {}
                "#,
        ),
    ]);
    assert_eq!(
        rendered,
        r#"# Public API of `krate`

Written by `cargo x guardrails api --package krate --bless`.

External crates in signatures: `serde_json`.

## krate::node

```rust
pub const NAME: &str = "org.example.node";

#[non_exhaustive]
pub enum Failure {
    Denied(String),
    Lost { at: u64 },
}
impl std::fmt::Display for Failure;

#[derive(Debug, Clone)]
pub struct Info {
    pub id: [u8; 16],
    pub body: Value,
    /* private fields */
}
impl Info {
    pub const LIMIT: usize = 16;
    pub const COMPUTED: usize = _;
    pub fn new<T>(from: T) -> Self
    where
        T: Into<Value>;
}

#[macros::datum(authority = "org.example", name = "note")]
pub struct Note {
    pub text: String,
}

pub struct Opaque { /* private fields */ }

pub trait Store {
    type Key;
    const KIND: &'static str;
    fn get(&self, key: Self::Key) -> bool;
    fn close(&self) { .. }
}

pub struct Wrapper(pub u32, _);

pub async fn open(path: &str) -> Result<Info, Failure>;
```
"#
    );
}

#[test]
fn an_item_is_listed_where_a_caller_can_name_it() {
    let rendered = render(&[
        (
            "lib.rs",
            r#"
                mod engine;
                mod glue { pub use crate::engine::Part; pub struct Extra; }
                pub mod open { pub struct Known; }
                pub use engine::Engine;
                pub use glue::*;
                pub use open::Known;
                pub use uuid::Uuid;
                "#,
        ),
        (
            "engine.rs",
            r#"
                mod start;
                pub struct Engine;
                pub struct Part;
                pub struct NotExported;
                impl NotExported { pub fn nothing(&self) {} }
                "#,
        ),
        (
            "engine/start.rs",
            "use super::Engine; impl Engine { pub fn start(&self, id: uuid::Uuid) {} }",
        ),
    ]);
    let declarations = declaration_lines(&rendered);
    assert_eq!(
        declarations.iter().map(String::as_str).collect::<Vec<_>>(),
        [
            "krate: impl Engine {",
            "krate: pub fn start(&self, id: uuid::Uuid);",
            "krate: pub struct Engine;",
            "krate: pub struct Extra;",
            "krate: pub struct Part;",
            "krate: pub use open::Known;",
            "krate: pub use uuid::Uuid;",
            "krate: }",
            "krate::open: pub struct Known;",
        ]
        .map(|line| line.replace("krate: pub fn", "krate:     pub fn"))
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
    );
    assert!(rendered.contains("External crates in signatures: `uuid`."));
}

#[test]
fn exported_macros_list_their_matchers_at_the_crate_root() {
    let rendered = render(&[(
        "lib.rs",
        r#"
            #[macro_export]
            macro_rules! export_thing {
                ($thing:ty => [$($method:ty),* $(,)?]) => { impl X for $thing {} };
                () => { compile_error!("needs a type") };
            }
            #[doc(hidden)]
            #[macro_export]
            macro_rules! __helper { ($x:expr) => { $x }; }
            macro_rules! private_macro { () => {}; }
            mod hidden_module {
                #[macro_export]
                macro_rules! from_private_module { [$a:ident] => {}; }
                pub fn not_public_here() {}
            }
            #[cfg(test)]
            mod tests {
                #[macro_export]
                macro_rules! test_only { () => {}; }
            }
            "#,
    )]);
    let code = rendered.split("```rust\n").nth(1).unwrap();
    assert_eq!(
        code,
        "macro_rules! export_thing {\n    \
                 ($thing:ty => [$($method:ty),* $(,)?]);\n    \
                 ();\n\
             }\n\n\
             macro_rules! from_private_module {\n    \
                 [$a:ident];\n\
             }\n```\n"
    );
}
