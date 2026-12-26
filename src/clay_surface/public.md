# Public API of `clay_surface`

Written by `cargo x guardrails api --package clay_surface --bless`.

External crates in signatures: `dioxus_core`, `dioxus_html`, `tokio`.

## clay_surface

```rust
pub const ELEMENT_REPLY: &str = "element-reply";

#[derive(Clone, Debug, PartialEq)]
pub enum AttributeValue {
    Text(String),
    Float(f64),
    Int(i64),
    Boolean(bool),
    None,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ElementAction {
    Scroll(ScrollOffsets),
    ScrollIntoView(ScrollIntoView),
    SetFocus(bool),
    Read(ElementRead),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ElementCommand {
    pub request: u64,
    pub action: ElementAction,
}

#[derive(Clone, Default)]
pub struct ElementHandles(_);
impl ElementHandles {
    pub fn insert(&self, element: NodeId, mounted: dioxus_html::MountedData);
    pub fn get(&self, element: NodeId) -> Option<Rc<dioxus_html::MountedData>>;
    pub fn remove(&self, elements: impl IntoIterator<Item = NodeId>);
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}
impl PartialEq for ElementHandles;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElementRead {
    ClientRect,
    ScrollOffset,
    ScrollSize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub revision: u64,
    pub element: NodeId,
    pub name: String,
    pub bubbles: bool,
    pub data_json: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EventResponse {
    pub prevent_default: bool,
    pub stop_propagation: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LightDomStylesheets;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountTarget<C> {
    pub component: C,
    pub props: Option<PropsFeed>,
}
impl<C> From<C> for MountTarget<C>;

#[derive(Clone, PartialEq)]
pub struct MountTemplate { /* private fields */ }
impl MountTemplate {
    pub const KIT_EXPORTPARTS: &'static str = _;
    pub fn new(owner: &str, binding: &str, parts: &[String]) -> Self;
    pub fn render(self, sheet: Option<String>, content: Element) -> Element;
}

#[derive(Clone, Debug, PartialEq)]
pub enum Mutation<C = ()> {
    PushId(NodeId),
    SetId(NodeId),
    Child(u32),
    Pop,
    CreateElement((String, Option<String>)),
    CreateText(String),
    MountComponent(C),
    CloneNode,
    AppendChildren(u32),
    ReplaceWith(u32),
    InsertAfter(u32),
    InsertBefore(u32),
    SetAttribute((String, Option<String>, AttributeValue)),
    SetText(String),
    SetStyleSheet(String),
    AddEventListener(String),
    RemoveEventListener(String),
    Remove,
}

pub type NodeId = u32;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PresentationError {
    InputUnavailable,
    Revoked,
    Unsupported(String),
    InvalidBatch(String),
}

#[derive(Clone)]
pub struct PropsFeed { /* private fields */ }
impl PropsFeed {
    pub fn new(initial: PropsSnapshot) -> (Self, watch::Sender<(u64, PropsSnapshot)>);
    pub fn id(&self) -> u64;
    pub fn current(&self) -> (u64, PropsSnapshot);
    pub fn subscribe(&self) -> watch::Receiver<(u64, PropsSnapshot)>;
}
impl Eq for PropsFeed;
impl PartialEq for PropsFeed;
impl std::fmt::Debug for PropsFeed;

#[derive(Clone)]
pub struct PropsSnapshot(_);
impl PropsSnapshot {
    pub fn new<T: Send + Sync + 'static>(payload: T) -> Self;
    pub fn payload<T: 'static>(&self) -> &T;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrollAlign {
    Start,
    Center,
    End,
    Nearest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScrollBehavior {
    Instant,
    Smooth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScrollIntoView {
    pub behavior: ScrollBehavior,
    pub vertical: ScrollAlign,
    pub horizontal: ScrollAlign,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScrollOffsets {
    pub left: f64,
    pub top: f64,
    pub behavior: ScrollBehavior,
}

pub type SurfaceEventHandler = Rc<dyn Fn(Event) -> EventResponse>;

pub struct SurfaceSession { /* private fields */ }
impl SurfaceSession {
    pub fn new(dispatch: impl Fn(Event) -> EventResponse + 'static) -> Self;
    pub fn with_drop(
        dispatch: impl Fn(Event) -> EventResponse + 'static,
        on_drop: impl FnOnce() + 'static,
    ) -> Self;
    pub fn with_props(
        mut self,
        update: impl Fn(crate::PropsSnapshot) -> Result<(), PresentationError> + 'static,
    ) -> Self;
    pub fn accepts_props(&self) -> bool;
    pub fn update_props(
        &self,
        snapshot: crate::PropsSnapshot,
    ) -> Result<(), PresentationError>;
    pub fn handler(&self) -> SurfaceEventHandler;
}
impl Drop for SurfaceSession;

pub trait SurfaceSink<C = ()>: Send + Sync {
    fn is_live(&self) -> bool;
    fn apply(&self, edits: &[Mutation<C>]) -> Result<u64, PresentationError>;
    fn element_command(
        &self,
        _element: NodeId,
        _command: ElementCommand,
    ) -> Result<(), PresentationError> { .. }
    fn withdraw(&self);
}

#[derive(Clone, Debug)]
pub struct SurfaceTree<C = ()> { /* private fields */ }
impl<C: Clone> SurfaceTree<C> {
    pub fn render(
        &self,
        dispatch: &SurfaceEventHandler,
        component: &dyn Fn(&C, Option<Element>) -> Element,
        handles: &ElementHandles,
        nested: bool,
    ) -> Element;
    pub fn stylesheet(&self) -> &str;
    pub const MAX_BATCH_MUTATIONS: usize = _;
    pub const MAX_BATCH_BYTES: usize = _;
    pub const MAX_STRING_BYTES: usize = _;
    pub const MAX_NODE_SLOTS: usize = 8192;
    pub const MAX_ELEMENT_ID: NodeId = 8191;
    pub const MAX_STACK_DEPTH: usize = 256;
    pub const MAX_TREE_DEPTH: usize = 64;
    pub const MAX_RETAINED_BYTES: usize = _;
    pub const MAX_ATTRIBUTES_PER_NODE: usize = 64;
    pub const MAX_LISTENERS_PER_NODE: usize = 32;
    pub const MAX_BATCH_WORK: usize = _;
    pub const MAX_DATA_ATTRIBUTE_NAMES: usize = 512;
    pub const MAX_CUSTOM_ELEMENT_NAMES: usize = 64;
    pub fn new() -> Self;
    pub fn apply(&mut self, batch: &[Mutation<C>]) -> Result<u64, PresentationError>;
    pub fn error(&self) -> Option<&PresentationError>;
    pub fn clear(&mut self);
    pub fn take_retired_elements(&mut self) -> BTreeSet<NodeId>;
    pub fn revision(&self) -> u64;
    pub fn accepts_event(&self, event: &crate::Event) -> bool;
    pub fn is_empty(&self) -> bool;
    pub fn text_content(&self) -> String;
    pub fn listener_id(&self, tag: &str, event: &str) -> Option<ElementId>;
    pub fn outline(&self) -> String;
}
impl<C: Clone> Default for SurfaceTree<C>;
impl<C: Clone> WriteMutations for SurfaceTree<C>;
impl<C: PartialEq> PartialEq for SurfaceTree<C>;

pub fn admits_attribute(name: &str) -> bool;
pub fn admits_element(tag: &str, namespace: Option<&str>) -> bool;
pub fn listeners_named<C: Clone>(
    tree: &SurfaceTree<C>,
    name: &str,
    event: &str,
) -> Vec<ElementId>;
pub fn refuse_fetching_stylesheet(sheet: &str) -> Result<(), String>;
pub fn render_diff_container(
    key: u64,
    mut attrs: Vec<Attribute>,
    sheet: String,
    children: Vec<Element>,
) -> Element;
pub fn replay<C>(
    batch: &[Mutation<C>],
    to: &mut impl WriteMutations,
) -> Result<(), PresentationError>;
pub fn wrap_in_media_query(query: &str, sheet: &str) -> Result<String, String>;
```
