# Public API of `pierre_diffs_dioxus`

Written by `cargo x guardrails api --package pierre_diffs_dioxus --bless`.

External crates in signatures: `dioxus`.

## pierre_diffs_dioxus

```rust
pub use pierre_diffs::highlighter_types::DiffsHighlighter;
pub use pierre_diffs::highlighter_types::PlainTextHighlighter;
pub use pierre_diffs::js_collections::PtrEq;
pub use pierre_diffs::managers::interaction_manager::LineHoverHighlight;
pub use pierre_diffs::types::layout::CodeViewLayout;
pub use pierre_diffs::types::options::DiffStyle;
pub use pierre_diffs::types::patch::FileContents;
pub use pierre_diffs::types::view::AnnotationSide;
pub use pierre_diffs::types::view::CodeViewScrollTarget;
pub use pierre_diffs::types::view::DiffLineAnnotation;
pub use pierre_diffs::types::view::SelectedLineRange;
pub use pierre_diffs::types::view::SelectionSide;
pub use pierre_diffs::utils::dom::platform::PlatformInfo;

#[derive(Clone)]
pub struct CodeViewFile<A> {
    pub id: String,
    pub diff: Rc<FileDiffMetadata>,
    pub annotations: Vec<DiffLineAnnotation<A>>,
    pub collapsed: bool,
}
impl<A> CodeViewFile<A> {
    pub fn new(id: impl Into<String>, diff: Rc<FileDiffMetadata>) -> Self;
    pub fn from_contents(
        id: impl Into<String>,
        old_file: FileContents,
        new_file: FileContents,
    ) -> Result<Self, ParsePatchError>;
    pub fn from_patch(patch: &str) -> Result<Vec<Self>, ParsePatchError>;
    pub fn with_annotations(mut self, annotations: Vec<DiffLineAnnotation<A>>) -> Self;
    pub fn with_collapsed(mut self, collapsed: bool) -> Self;
}
impl<A: PartialEq> PartialEq for CodeViewFile<A>;

#[derive(Props, Clone, PartialEq)]
pub struct CodeViewViewProps<A: Clone + PartialEq + 'static> {
    pub files: Vec<CodeViewFile<A>>,
    pub scroll: ScrollMode,
    pub runtime: Runtime,
    pub environment: Environment,
    pub diff_style: DiffStyle,
    pub expand_unchanged: bool,
    pub render_annotation: Option<Callback<FileAnnotation<A>, Element>>,
    pub highlighter: Option<PtrEq<dyn DiffsHighlighter>>,
    pub layout: Option<CodeViewLayout>,
    pub scroll_to: Option<ScrollRequest>,
    pub on_top_file: Option<Callback<String>>,
}

#[derive(Clone, Copy)]
pub struct DiffContainer(pub fn(u64, Vec<Attribute>, String, Vec<Element>) -> Element);

#[derive(Clone)]
pub enum DiffInput {
    Files { old_file: Box<FileContents>, new_file: Box<FileContents> },
    Parsed(Rc<FileDiffMetadata>),
}
impl DiffInput {
    pub fn from_patch(patch: &str) -> Result<Self, ParsePatchError>;
}
impl PartialEq for DiffInput;

#[derive(Clone, PartialEq)]
pub struct Environment {
    pub device_pixel_ratio: f64,
    pub prefers_reduced_motion: bool,
    pub platform: PlatformInfo,
}
impl Default for Environment;

#[derive(Clone, PartialEq)]
pub struct FileAnnotation<A> {
    pub file: String,
    pub annotation: DiffLineAnnotation<A>,
}

#[derive(Props, Clone, PartialEq)]
pub struct FileDiffViewProps<A: Clone + PartialEq + 'static> {
    pub input: DiffInput,
    pub diff_style: DiffStyle,
    pub expand_unchanged: bool,
    pub annotations: Vec<DiffLineAnnotation<A>>,
    pub render_annotation: Option<Callback<DiffLineAnnotation<A>, Element>>,
    pub highlighter: Option<PtrEq<dyn DiffsHighlighter>>,
    pub virtualized: Option<Virtualization>,
    pub interaction: Interaction,
}

#[derive(Clone, PartialEq, Default)]
pub struct Interaction {
    pub line_hover_highlight: LineHoverHighlight,
    pub enable_line_selection: bool,
    pub enable_gutter_utility: bool,
    pub selected_lines: Option<SelectedLineRange>,
    pub on_line_selected: Option<Callback<Option<SelectedLineRange>>>,
    pub on_gutter_utility_click: Option<Callback<SelectedLineRange>>,
}

#[derive(Clone, PartialEq)]
pub struct Runtime {
    pub sleep: PtrEq<dyn Fn(Duration) -> SleepFuture>,
    pub now: PtrEq<dyn Fn() -> f64>,
}

#[derive(Clone, PartialEq)]
pub enum ScrollMode {
    Own { height: String },
    Embedder(ScrollRoot),
}

#[derive(Clone, PartialEq)]
pub struct ScrollRequest {
    pub target: CodeViewScrollTarget,
    pub serial: u64,
}
impl ScrollRequest {
    pub fn to_file(serial: u64, id: impl Into<String>) -> Self;
    pub fn to_line(
        serial: u64,
        id: impl Into<String>,
        side: SelectionSide,
        line_number: usize,
    ) -> Self;
}

#[derive(Clone, Default)]
pub struct ScrollRoot(_);
impl ScrollRoot {
    pub fn onmounted(&self, event: Event<MountedData>);
    pub fn onscroll(&self, event: Event<ScrollData>);
    pub fn onresize(&self, event: Event<ResizeData>);
}
impl PartialEq for ScrollRoot;

pub type SleepFuture = Pin<Box<dyn std::future::Future<Output = ()>>>;

#[derive(Clone)]
pub struct SlotContent { /* private fields */ }
impl RenderedContent for SlotContent;

#[derive(Clone, PartialEq)]
pub struct Virtualization {
    pub height: String,
    pub sleep: PtrEq<dyn Fn(Duration) -> SleepFuture>,
}

pub fn CodeViewView<A: Clone + PartialEq + 'static>(
    props: CodeViewViewProps<A>,
) -> Element;
pub fn FileDiffView<A: Clone + PartialEq + 'static>(
    props: FileDiffViewProps<A>,
) -> Element;
pub fn use_scroll_root() -> ScrollRoot;
```
