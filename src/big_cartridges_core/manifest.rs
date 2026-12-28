use std::collections::BTreeMap;

use big_cabinet_core::datum::Extra;
use big_cabinet_core::datum::Nsid;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::reference::DatumPin;
use indexmap::IndexMap;
use serde::Deserialize;
use serde::Serialize;

use super::AUTHORITY;
use super::Digest;
use super::Necessity;
use super::Resolution;
use crate::config::InvalidNetTarget;
use crate::config::NetTarget;

const PERMBIND_AUTHORITY: &str = "org.example.daybook.cartridge";
const COMPONENT_AUTHORITY: &str = "org.example.daybook.cartridge";
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Permbind {
    Datum(PermbindDatum),
    Method(PermbindMethod),
    Drawers(PermbindDrawers),
    UnstableDrawerSteward(PermbindUnstableDrawerSteward),
    Net(PermbindNet),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "datum")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermbindDatum {
    pub nsid: Nsid,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<Necessity>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "method")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermbindMethod {
    pub nsid: Nsid,
    pub description: String,
    #[serde(default, skip_serializing_if = "Necessity::is_default")]
    pub necessity: Necessity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_revision: Option<u32>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// `#net { host, port?, methods?, browser? }`: a host a routine may use the network to reach (ADR
/// 049 §2). It gates the routine's outgoing `wasi:http` requests to URLs that are not the node's own
/// `dispatch.local`, and is the permbind raw `wasi:sockets` will use. A routine that takes it
/// reaches the host only once the cartridge also holds the matching `grant/net` datum.
///
/// The syntax is Deno's `--allow-net` (see [`NetTarget`]): `host` is the one host with no `port`
/// (any port), `host` with a `port` that port only, with no scheme, and an IPv6 literal bracketed
/// (`[::1]`). Matching is exact (no wildcards): the host case-insensitively, the port as stated,
/// and `methods` (HTTP verbs, upper case) when present.
#[macros::datum(authority = PERMBIND_AUTHORITY, name = "net")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermbindNet {
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// The HTTP verbs the routine may use; every verb when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub methods: Option<Vec<String>>,
    /// Whether a browser's `fetch` can perform what this permbind declares (see
    /// [`PermbindNet::BROWSER_FORBIDDEN_METHODS`] and [`Cartridge::validate`] for what it cannot).
    /// A node whose only network client is the page's `fetch` (the webnode) refuses a routine
    /// that requires a permbind stating `false`, rather than failing its calls one by one on
    /// errors the guest cannot tell apart; every node enforces the browser's rules on the ones
    /// that state `true`, so what a browser-workable permbind permits is the same on both.
    ///
    /// Stated `true` when absent, and left out of the wire form when true, so a cartridge
    /// revision written before this member keeps its bytes.
    #[serde(
        default = "PermbindNet::browser_by_default",
        skip_serializing_if = "browser_is_default"
    )]
    pub browser: bool,
    pub description: String,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Whether `browser` states the default, which the wire form leaves out.
fn browser_is_default(browser: &bool) -> bool {
    *browser
}

impl PermbindNet {
    /// The verbs a browser's `fetch` refuses to send whatever the page asks for (WHATWG fetch,
    /// "forbidden method"). A permbind that claims to be browser-workable cannot list one.
    pub const BROWSER_FORBIDDEN_METHODS: [&'static str; 3] = ["CONNECT", "TRACE", "TRACK"];

    /// The host and port this permbind names, as [`Cartridge::validate`] checked them.
    pub fn target(&self) -> Result<NetTarget, InvalidNetTarget> {
        NetTarget::new(&self.host, self.port)
    }

    /// Whether `method` is among the verbs this permbind allows.
    pub fn allows_method(&self, method: &str) -> bool {
        self.methods
            .as_ref()
            .is_none_or(|methods| methods.iter().any(|allowed| allowed == method))
    }

    /// Whether a browser's `fetch` can send `method`, whatever the permbind allows.
    pub fn browser_allows_method(method: &str) -> bool {
        !Self::BROWSER_FORBIDDEN_METHODS
            .iter()
            .any(|forbidden| forbidden.eq_ignore_ascii_case(method))
    }

    fn browser_by_default() -> bool {
        true
    }
}

/// UNSTABLE: whole-cartridge stewardship of every current and future drawer. The cartridge must
/// also hold `grant.unstableDrawerSteward/main`; using this permbind without that grant confers
/// nothing. Its role split and invite-bid semantics are deferred until the Drawer MVP settles.
#[macros::datum(authority = PERMBIND_AUTHORITY, name = "unstableDrawerSteward")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermbindUnstableDrawerSteward {
    pub description: String,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "drawers")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermbindDrawers {
    pub description: String,
    #[serde(default, skip_serializing_if = "Resolution::is_default")]
    pub resolution: Resolution,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<Necessity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<Necessity>,
    #[serde(flatten)]
    pub extra: Extra,
}

impl PermbindDrawers {
    /// The most access to an existing drawer this permbind declares: reading is `Read`, and
    /// writing or deleting (which has no access level of its own) is `Write`. `None` when it
    /// declares neither, as for a permbind that only creates drawers, which no drawer grant
    /// satisfies (a create-only routine reaches no existing drawer).
    pub fn declared_access(&self) -> Option<DrawerAccess> {
        [
            (self.read.is_some(), DrawerAccess::Read),
            (self.write.is_some(), DrawerAccess::Write),
            (self.delete.is_some(), DrawerAccess::Write),
        ]
        .into_iter()
        .filter_map(|(declared, access)| declared.then_some(access))
        .max()
    }
}

// The variant is under clippy's size threshold with wasm32's 4-byte `usize`, so the expectation only
// holds on 64-bit targets.
#[cfg_attr(
    target_pointer_width = "64",
    expect(
        clippy::large_enum_variant,
        reason = "WASM manifest members carry their typed component metadata inline"
    )
)]
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Component {
    Wasm(WasmComponent),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum(authority = COMPONENT_AUTHORITY, name = "wasm")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WasmComponent {
    pub bytes: DatumPin,
    pub digest: Digest,
    pub size: u64,
    pub media_type: String,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = AUTHORITY, name = "imageResource")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageResource {
    pub src: DatumPin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sizes: Option<String>,
    #[serde(rename = "type")]
    pub media_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(authority = AUTHORITY, name = "nodule")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Nodule {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub routines: BTreeMap<String, Routine>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub revisioned_stores: BTreeMap<String, RevisionedStore>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub local_state: BTreeMap<String, LocalState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub initialization: Vec<Initializer>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub bindings: IndexMap<String, serde_json::Value>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Routine {
    pub r#impl: RoutineImpl,
    pub implements: Nsid,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub uses: BTreeMap<String, RoutineUse>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineImpl {
    ComponentExport(ComponentExport),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum(authority = AUTHORITY, name = "componentExport")]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentExport {
    pub component: String,
    pub export: String,
    #[serde(flatten)]
    pub extra: Extra,
}

fn is_false(value: &bool) -> bool {
    !*value
}
#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutineUse {
    #[serde(default, skip_serializing_if = "is_false")]
    pub read: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub write: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub create: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub delete: bool,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RevisionedStore {
    pub selector: Nsid,
    pub entry: Nsid,
    pub mode: StoreMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Nsid>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StoreMode {
    Frontier,
    Log,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Initializer {
    pub key: String,
    pub target: Nsid,
    pub mode: RunMode,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RunMode {
    Once,
    EveryStart,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalState {
    pub kind: StateKind,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StateKind {
    Sqlite,
    #[datum(other)]
    Unknown(String),
}
