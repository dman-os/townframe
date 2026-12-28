# Public API of `daytxt_views`

Written by `cargo x guardrails api --package daytxt_views --bless`.

External crates in signatures: none.

## Datums

```rust
// org.example.daytxt.datumLocation, unstable
struct DatumLocation {
    subject: org.example.daybook.defs#datumPin,
    through?: Option<FixedDrawer>,
}

// org.example.daytxt.datums, unstable
struct Datums {
    keys: Vec<DatumKey>,
    tags: Vec<DatumTag>,
}

// org.example.daytxt.documentLocation, unstable
struct DocumentLocation {
    document: String,
    through?: Option<FixedDrawer>,
}

// org.example.daytxt.drawerLocation, unstable
struct DrawerLocation {
    through: FixedDrawer,
}

// org.example.daytxt.drawers, unstable
struct Drawers {
    refs: Vec<FixedDrawer>,
}

// org.example.daytxt.entry, unstable
struct Entry {
    label: String,
    location: org.example.daytxt.drawerLocation | org.example.daytxt.documentLocation | org.example.daytxt.datumLocation | org.example.daytxt.viewLocation | org.example.daytxt.toolLocation | unknown,
    version: u64,
}

// org.example.daytxt.filter, unstable
struct Filter {
    test: org.example.daytxt.hasTag | org.example.daytxt.hasKey | unknown,
}

// org.example.daytxt.hasKey, unstable
struct HasKey {
    key: DatumKey,
}

// org.example.daytxt.hasTag, unstable
struct HasTag {
    tag: DatumTag,
}

// org.example.daytxt.here, unstable
struct Here {
    empty?: Option<bool>,
}

// org.example.daytxt.listed, unstable
struct Listed {
    empty?: Option<bool>,
}

// org.example.daytxt.navigation, unstable
struct Navigation {
    entries: Vec<org.example.daybook.defs#datumPin>,
    version: u64,
}

// org.example.daytxt.presentation, unstable
struct Presentation {
    bindings: Vec<Binding>,
    contract: "org.example.daytxt.list.v1" | "org.example.daytxt.tiles.v1" | String,
    source: org.example.daybook.defs#datumPin,
    version: u64,
}

// org.example.daytxt.profile, unstable
struct Profile {
    defaultTable: org.example.daybook.defs#datumPin,
    tables: Vec<org.example.daybook.defs#datumPin>,
    version: u64,
}

// org.example.daytxt.query, unstable
struct Query {
    from: org.example.daytxt.here | org.example.daytxt.drawers | unknown,
    steps: Vec<org.example.daytxt.listed | org.example.daytxt.filter | org.example.daytxt.datums | unknown>,
    version: u64,
}

// org.example.daytxt.rowIdentity, unstable
struct RowIdentity {
    empty?: Option<bool>,
}

// org.example.daytxt.rowKey, unstable
struct RowKey {
    empty?: Option<bool>,
}

// org.example.daytxt.table, unstable
struct Table {
    home?: Option<org.example.daytxt.drawerLocation | org.example.daytxt.documentLocation | org.example.daytxt.datumLocation | org.example.daytxt.viewLocation | org.example.daytxt.toolLocation | unknown>,
    navigation: org.example.daybook.defs#datumPin,
    title: String,
    version: u64,
}

// org.example.daytxt.theme, unstable
struct Theme {
    css: String,
    title: String,
    version: u64,
}

// org.example.daytxt.toolLocation, unstable
struct ToolLocation {
    contract: String,
}

// org.example.daytxt.view, unstable
struct View {
    alternatives?: Option<Vec<org.example.daybook.defs#datumPin>>,
    context?: Option<FixedDrawer>,
    presentation: org.example.daybook.defs#datumPin,
    title: String,
    version: u64,
}

// org.example.daytxt.viewLocation, unstable
struct ViewLocation {
    definition: org.example.daybook.defs#datumPin,
    through?: Option<FixedDrawer>,
}

// org.example.note, unstable
struct Note {
    value: String,
}

struct Binding {
    role: "label" | "detail" | String,
    via: org.example.daytxt.rowIdentity | org.example.daytxt.rowKey | unknown,
}

type DatumKey = String;

type DatumTag = String;

struct FixedDrawer {
    descriptor?: Option<String>,
    drawer: String,
}
```

## daytxt_views

```rust
pub use presentation::Presentation;
pub use query::Query;

pub static UNIVERSE: LazyLock<Universe> = _;

#[macros::datum(authority = "org.example")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Note {
    pub value: String,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Theme {
    pub version: u64,
    pub title: String,
    pub css: String,
    pub extra: Extra,
}

#[cfg(feature = "registration")]
pub fn registration() -> big_cabinet::SchemaRegistrationGroup<'static>;
```

## daytxt_views::location

```rust
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DatumLocation {
    pub subject: DatumPin,
    pub through: Option<FixedDrawer>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DocumentLocation {
    pub document: DocId,
    pub through: Option<FixedDrawer>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DrawerLocation {
    pub through: FixedDrawer,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Location {
    Drawer(DrawerLocation),
    Document(DocumentLocation),
    Datum(DatumLocation),
    View(ViewLocation),
    Tool(ToolLocation),
    #[datum(other)]
    Unknown(UnknownMember),
}
impl Location {
    pub fn fragment(&self) -> Result<String, LocationError>;
    pub fn from_fragment(fragment: &str) -> Result<Self, LocationError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LocationError {
    Invalid,
    Unsupported,
    Relative,
    View,
    Contract,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolLocation {
    pub contract: String,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ViewLocation {
    pub definition: DatumPin,
    pub through: Option<FixedDrawer>,
    pub extra: Extra,
}
```

## daytxt_views::navigation

```rust
#[derive(Debug, Clone)]
pub struct Arrangement { /* private fields */ }
impl Arrangement {
    pub fn new(title: String) -> Self;
    pub fn read(records: &Records) -> Result<Self, ArrangementError>;
    pub fn datums(&self) -> Records;
    pub fn entries(&self) -> impl ExactSizeIterator<Item = (&DatumKey, &Entry)>;
    pub fn pin(
        &mut self,
        label: String,
        location: Location,
    ) -> Result<DatumKey, ArrangementError>;
    pub fn rename(
        &mut self,
        key: &DatumKey,
        label: String,
    ) -> Result<(), ArrangementError>;
    pub fn move_to(
        &mut self,
        key: &DatumKey,
        index: usize,
    ) -> Result<(), ArrangementError>;
    pub fn unpin(&mut self, key: &DatumKey) -> Result<(), ArrangementError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArrangementError {
    Link(&'static str),
    Missing(DatumKey),
    Unsupported(DatumKey),
    Duplicate(DatumKey),
    DefaultTable,
    Position(usize),
    Location(LocationError),
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Entry {
    pub version: u64,
    pub label: String,
    pub location: Location,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Navigation {
    pub version: u64,
    pub entries: Vec<DatumPin>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Profile {
    pub version: u64,
    pub default_table: DatumPin,
    pub tables: Vec<DatumPin>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Table {
    pub version: u64,
    pub title: String,
    pub navigation: DatumPin,
    pub home: Option<Location>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct View {
    pub version: u64,
    pub title: String,
    pub presentation: DatumPin,
    pub alternatives: Option<Vec<DatumPin>>,
    pub context: Option<FixedDrawer>,
    pub extra: Extra,
}
```

## daytxt_views::presentation

```rust
pub const VERSION: u64 = 1;

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Binding {
    pub role: Role,
    pub via: Via,
    pub extra: Extra,
}
impl Binding {
    pub fn new(role: Role, via: Via) -> Self;
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Contract {
    List,
    Tiles,
    #[datum(other)]
    Unknown(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    List { label: RowText, detail: Option<RowText> },
    Tiles { label: RowText },
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Presentation {
    pub version: u64,
    pub source: DatumPin,
    pub contract: Contract,
    pub bindings: Vec<Binding>,
    pub extra: Extra,
}
impl Presentation {
    pub const LIST: &str = "org.example.daytxt.presentation/list";
    pub const TILES: &str = "org.example.daytxt.presentation/tiles";
    pub fn list() -> Self;
    pub fn tiles() -> Self;
    pub fn resolve(&self, document: &DocId) -> Result<ResolvedView, ViewError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedView {
    pub query: DatumReference,
    pub layout: Layout,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Role {
    Label,
    Detail,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RowIdentity {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RowKey {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowText {
    Identity,
    Key,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Via {
    RowIdentity(RowIdentity),
    RowKey(RowKey),
    #[datum(other)]
    Unknown(UnknownMember),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ViewError {
    Version(u64),
    Contract(String),
    Role(String),
    Property(String),
    BoundTwice(&'static str),
    NoLabel,
    SourceKind(DatumTag),
    SourceFragment,
}
```

## daytxt_views::query

```rust
pub const VERSION: u64 = 1;

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Datums {
    pub tags: Vec<DatumTag>,
    pub keys: Vec<DatumKey>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Drawers {
    pub refs: Vec<FixedDrawer>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Filter {
    pub test: Test,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FixedDrawer {
    pub drawer: GroupKey,
    pub descriptor: Option<DocId>,
    pub extra: Extra,
}
impl FixedDrawer {
    pub fn drawer_id(&self) -> DrawerId;
}
impl From<DrawerId> for FixedDrawer;

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HasKey {
    pub key: DatumKey,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HasTag {
    pub tag: DatumTag,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Here {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Listed {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Query {
    pub version: u64,
    pub from: Source,
    pub steps: Vec<Step>,
    pub extra: Extra,
}
impl Query {
    pub const NOTES: &str = "org.example.daytxt.query/notes";
    pub fn notes() -> Self;
    pub fn themes() -> Self;
    pub fn lower(
        &self,
        bound: DrawerId,
    ) -> Result<(Predicate, DatumSelection), QueryError>;
    pub fn lower_themes(
        &self,
        bound: DrawerId,
    ) -> Result<(Predicate, DatumSelection), QueryError>;
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    Version(u64),
    Unsupported(String),
    StepInput { step: usize, takes: Set, given: Set },
    Result(Set),
    Path,
    Kind(DatumTag),
    NothingSelected,
    NoDrawer,
    OtherDrawer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Set {
    Drawers,
    Documents,
    Datums,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    Here(Here),
    Drawers(Drawers),
    #[datum(other)]
    Unknown(UnknownMember),
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Listed(Listed),
    Filter(Filter),
    Datums(Datums),
    #[datum(other)]
    Unknown(UnknownMember),
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Test {
    HasTag(HasTag),
    HasKey(HasKey),
    #[datum(other)]
    Unknown(UnknownMember),
}
```
