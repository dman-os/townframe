# Public API of `daytxt_core`

Written by `cargo x guardrails api --package daytxt_core --bless`.

External crates in signatures: `serde_json`, `tokio`.

## daytxt_core

```rust
pub use micro_shell::HostInputs;
pub use micro_shell::Insets;
pub use micro_shell::Renderer;

pub const CONFIG_BRANCH: &str = "main";

#[derive(Clone)]
pub struct CompositionRuntime {
    pub installation_errors: Vec<String>,
    /* private fields */
}
impl CompositionRuntime {
    pub async fn new<St: OrderedStore + Send + Sync + 'static>(
        store: Arc<St>,
        installed: Vec<InstalledMicro>,
    ) -> Result<Self, StoreError>;
    pub async fn serve(&self);
    pub fn request_shutdown(&self);
    pub fn supervisor(&self) -> &Rc<Supervisor<CapabilityPublication>>;
    pub fn inputs(&self) -> &Arc<clay_guest_session::capabilities::InputContracts>;
    pub fn host(&self) -> &Host;
    pub fn documents(&self) -> &DocumentService;
    pub fn collection(&self, id: &CollectionId) -> Option<BytesRegistrations>;
    pub fn replica(&self) -> &ReplicaId;
    pub fn shell(&self) -> &Instance;
    pub fn micros(&self) -> &[MicroId];
    pub fn set_enabled(
        &self,
        micro: &MicroId,
        enabled: bool,
    ) -> impl Future<Output = ()> + use<>;
    pub fn set_binding(
        &self,
        micro: &MicroId,
        binding: &str,
        collection: Option<&CollectionId>,
    ) -> impl Future<Output = ()> + use<>;
    pub fn clear_binding(
        &self,
        micro: &MicroId,
        binding: &str,
    ) -> impl Future<Output = ()> + use<>;
    pub fn is_enabled(&self, micro: &MicroId) -> bool;
    pub fn lifecycle_failures(&self) -> watch::Receiver<Option<String>>;
    pub fn state(&self, micro: &MicroId) -> MicroState;
    pub fn is_locked(&self, micro: &MicroId) -> bool;
}

pub type FactoryBuilder = Box<
    dyn FnOnce(
        MicroId,
        Resources,
        CollectionBindings,
    ) -> Rc<dyn Factory<CapabilityPublication>>,
>;

pub struct InstalledMicro {
    pub id: MicroId,
    pub sidecar: clay_mdk::Sidecar,
    pub eager: bool,
    pub enabled_on_admission: bool,
    pub locked: bool,
    pub factory: FactoryBuilder,
}
impl InstalledMicro {
    pub fn new(
        id: MicroId,
        sidecar: clay_mdk::Sidecar,
        factory: impl FnOnce(
            MicroId,
            Resources,
            CollectionBindings,
        ) -> Rc<dyn Factory<CapabilityPublication>> + 'static,
    ) -> Self;
}

pub fn Application(runtime: Signal<CompositionRuntime>, host: HostInputs) -> Element;
pub fn config_document(binding: &str) -> String;
pub fn enabled_on_admission(id: &MicroId) -> bool;
```

## daytxt_core::browser

```rust
pub use documents::micro::ID as DOCUMENTS_ID;
pub use documents::micro::VIEW as DOCUMENTS_VIEW;
pub use documents::micro::micro as documents_micro;
pub use themes::micro::ID as THEMES_ID;
pub use themes::micro::VIEW as THEMES_VIEW;
pub use themes::micro::micro as themes_micro;

pub const ID: &str = "dayframe.cabinet";
pub const ID: &str = "dayframe.documents";
pub const ID: &str = "dayframe.themes";
pub const VIEW: &str = "document";
pub const VIEW: &str = "library";

pub struct BoardRows { /* private fields */ }
impl BoardRows {
    pub fn generation(&self) -> u64;
    pub fn is_current(&self) -> bool;
    pub fn coverage(&self) -> Coverage;
    pub fn row(&self, key: &RowKey) -> Option<&DatumRow>;
    pub fn rows(&self) -> impl Iterator<Item = (&RowKey, &DatumRow)>;
    pub async fn follow(&mut self) -> Result<(), BrowseError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrowseError {
    Unsupported(QueryError),
    UnknownDrawer,
    Lapsed,
    Denied,
    NotHere,
    Conflict,
    InvalidTheme(&'static str),
    Unavailable(String),
    Superseded,
    Reset,
    Node(String),
}

#[derive(Clone)]
pub struct BrowserHost {
    pub spawn: Spawn,
    pub sleep: Sleep,
    pub invite_base_url: Option<String>,
    pub initial_invite: Option<String>,
    pub copy_text: Option<CopyText>,
}
impl BrowserHost {
    pub fn new(spawn: Spawn, sleep: Sleep) -> Self;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    Partial,
    Replayed,
}

#[derive(Clone)]
pub struct Session { /* private fields */ }
impl Session {
    pub async fn document(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        key: Option<&DatumKey>,
        at: At,
    ) -> Result<DocumentRead, BrowseError>;
    pub async fn create_drawer(&self) -> Result<DrawerId, BrowseError>;
    pub async fn put_document(&self, drawer: DrawerId) -> Result<DocId, BrowseError>;
    pub async fn write_datum(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        key: &DatumKey,
        value: Value,
        base: DatumVersion,
    ) -> Result<(), BrowseError>;
    pub async fn dismiss_drawer(&self, drawer: DrawerId) -> Result<(), BrowseError>;
    pub async fn remove_member(
        &self,
        drawer: DrawerId,
        who: PrincipalKey,
        standing: MemberStanding,
    ) -> Result<(), BrowseError>;
    pub async fn issue_invite(
        &self,
        drawer: DrawerId,
        grant_role: KnownInviteGrantRole,
        title: Option<String>,
        summary: Option<String>,
        base_url: Option<String>,
    ) -> Result<IssuedInvite, BrowseError>;
    pub async fn open_invite(
        &self,
        invite_link: String,
    ) -> Result<OpenedInvite, BrowseError>;
    pub async fn own_profile(&self) -> Result<Option<OwnProfile>, BrowseError>;
    pub async fn fetch_profile(
        &self,
        drawer: DrawerId,
        proxy: PrincipalKey,
    ) -> Result<(), BrowseError>;
    pub async fn submit_invite_bid(
        &self,
        invite_link: String,
        bidder: Bidder,
    ) -> Result<SubmittedInviteBid, BrowseError>;
    pub async fn manage_invite(
        &self,
        drawer: DrawerId,
        action: InviteAction,
    ) -> Result<(), BrowseError>;
    pub fn new(operator: Operator, spawn: Spawn, sleep: Sleep) -> Self;
    pub fn with_policy(
        operator: Operator,
        spawn: Spawn,
        sleep: Sleep,
        page_limit: u32,
        hold_ms: u32,
        ceiling: BootstrapCeiling,
    ) -> Self;
    pub fn generation(&self) -> u64;
    pub async fn drawers(&self) -> Result<Vec<DrawerView>, BrowseError>;
    pub async fn visit(&self, drawer: DrawerId) -> Result<Visit, BrowseError>;
    pub async fn put_theme(
        &self,
        drawer: DrawerId,
        title: String,
        css: String,
    ) -> Result<StoredTheme, BrowseError>;
    pub async fn save_theme(
        &self,
        stored: &StoredTheme,
        title: String,
        css: String,
    ) -> Result<StoredTheme, BrowseError>;
    pub async fn theme(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        key: &DatumKey,
    ) -> Result<StoredTheme, BrowseError>;
}

pub struct Visit { /* private fields */ }
impl Visit {
    pub fn generation(&self) -> u64;
    pub fn is_current(&self) -> bool;
    pub fn drawer(&self) -> DrawerId;
    pub async fn notes(&self, query: &Query) -> Result<BoardRows, BrowseError>;
}
impl Drop for Visit;

pub fn micro() -> InstalledMicro;
pub fn micro(operator: Operator, host: BrowserHost) -> InstalledMicro;
pub fn request_status(
    record: &Anchorship,
    drawer: DrawerId,
    member: Option<GroupKey>,
) -> Option<&'static str>;
```

## daytxt_core::lifecycle

```rust
pub const ID: &str = "dayframe.lifecycle";

pub fn micro() -> InstalledMicro;
pub fn plain_name(micro: &str) -> String;
```
