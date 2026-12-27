# Public API of `micro_intxt_manifest`

Written by `cargo x guardrails api --package micro_intxt_manifest --bless`.

External crates in signatures: none.

## micro_intxt_manifest

```rust
pub use micro_shell_manifest::OpenedDocument;

pub const AUTHORITY: &str = "org.example.dayframe.intxt";
pub const DATUMS_LIST_BINDING: &str = "listDatums";
pub const DATUMS_READ_BINDING: &str = "readDatums";
pub const DOCUMENT_INPUTS: &str = "org.example.dayframe.intxt.documentInputs";
pub const DOCUMENT_VIEW: &str = "document";
pub const DRAWERS_LIST_BINDING: &str = "listDrawers";
pub const FORGE_GET: &str = "org.example.forges.getPullRequest";
pub const FORGE_GET_BINDING: &str = "getPullRequest";
pub const FORGE_LIST: &str = "org.example.forges.listPullRequests";
pub const FORGE_LIST_BINDING: &str = "listPullRequests";
pub const ID: &str = "dayframe.intxt";
pub const PACKAGE_VERSION: u32 = 5;
pub const PANELS_BINDING: &str = "panels";
pub const RECORD_BLOB: &str = "org.example.daybook.blob";
pub const RECORD_BODY: &str = "org.example.intxt.body";
pub const RECORD_COMMIT: &str = "org.example.intxt.work.gitCommit";
pub const RECORD_COMMIT_ENTRY: &str = "org.example.intxt.work.gitCommitEntry";
pub const RECORD_INTXT: &str = "org.example.intxt";
pub const RECORD_SESSION: &str = "org.example.intxt.work.agentSession";
pub const RECORD_SESSION_ENTRY: &str = "org.example.intxt.work.sessionEntry";
pub const RECORD_TITLE: &str = "org.example.intxt.title";
pub const RECORD_TURN: &str = "org.example.intxt.work.promptTurn";
pub const SHELL_NAVIGATION_RACK: &str = _;
pub const VIEW: &str = "view";

pub struct Intxt;
impl PackageDecl for Intxt;

pub struct IntxtDocument;
impl ComponentDecl for IntxtDocument;
impl ParameterizedView for IntxtDocument;

pub struct IntxtView;
impl ComponentDecl for IntxtView;

#[cfg(feature = "authoring")]
pub struct NodeAccess {
    pub permbinds: std::collections::BTreeMap<String, big_cartridges_core::Permbind>,
    pub uses: std::collections::BTreeMap<String, big_cartridges_core::RoutineUse>,
}

#[cfg(feature = "authoring")]
pub fn node_access() -> NodeAccess;
pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
