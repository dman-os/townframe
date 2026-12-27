# Public API of `pierre_diffs`

Written by `cargo x guardrails api --package pierre_diffs --bless`.

External crates in signatures: `serde_json`.

## pierre_diffs::components::code_view

```rust
pub struct CodeView<Host, Rendered, LAnnotation>
where
    Host: CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub config: VirtualizerConfig,
    /* private fields */
}
impl<Host, Rendered, LAnnotation> CodeView<Host, Rendered, LAnnotation>
where
    Host: CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub fn new(
        host: Rc<Host>,
        resize_observer_hub: Rc<ResizeObserverHub<Host>>,
        render_queue: UniversalRenderingManager<Host>,
        highlighter: Rc<dyn DiffsHighlighter>,
        options: CodeViewOptions<Rendered, LAnnotation>,
    ) -> Rc<Self>;
    pub fn get_layout(&self) -> CodeViewLayout;
    pub fn get_item_top_offset(&self) -> f64;
    pub fn get_scroll_height(&self) -> f64;
    pub fn get_item(&self, item_id: &str) -> Option<CodeViewItem<LAnnotation>>;
    pub fn get_top_for_item(&self, id: &str) -> Option<f64>;
    pub fn get_selected_lines(&self) -> Option<CodeViewLineSelection>;
    pub fn update_item(&self, input: &CodeViewItem<LAnnotation>) -> bool;
    pub fn update_item_id(&self, old_id: &str, new_id: &str) -> bool;
    pub fn add_item(&self, input: &CodeViewItem<LAnnotation>);
    pub fn add_items(&self, inputs: &[CodeViewItem<LAnnotation>]);
    pub fn remove_item(&self, item_id: &str) -> bool;
    pub fn set_items(&self, items: &[CodeViewItem<LAnnotation>]);
    pub fn set_selected_lines(
        &self,
        selection: Option<CodeViewLineSelection>,
        options: SelectionWriteOptions,
    );
    pub fn clear_selected_lines(&self, options: SelectionWriteOptions);
    pub fn recompute_layout(
        &self,
        start_index: usize,
        reset: Option<PendingCodeViewLayoutReset>,
    );
    pub fn find_first_visible_index(&self, top: f64) -> usize;
    pub fn find_last_visible_index(&self, bottom: f64) -> Option<usize>;
    pub fn capture_pending_layout_anchor(
        &self,
        next_items: Option<&HashMap<String, ItemRef<Host, Rendered, LAnnotation>>>,
    );
    pub fn set_options(&self, options: Option<CodeViewOptions<Rendered, LAnnotation>>);
    pub fn scroll_to(&self, target: &CodeViewScrollTarget);
    pub fn render(&self, immediate: bool);
    pub fn get_scroll_top(&self) -> f64;
    pub fn get_height(&self) -> f64;
    pub fn setup(&self, root: NodeKey);
    pub fn reset(&self);
    pub fn clean_up(&self);
    pub fn slab_nodes(&self) -> Option<SlabNodes>;
    pub fn scroll_sync_manager_of(
        &self,
        element: NodeKey,
    ) -> Option<Rc<ScrollSyncManager<Host>>>;
    pub fn subscribe_to_scroll(
        &self,
        listener: super::ScrollListener<Host, Rendered, LAnnotation>,
    ) -> Box<dyn FnOnce()>;
    pub fn handle_scroll(&self);
    pub fn clear_pending_scroll(&self);
    pub fn handle_resize(&self, entries: &[ResizeObserverEntry<NodeKey>]);
}
impl<Host, Rendered, LAnnotation> AdvancedVirtualizer
for CodeView<Host, Rendered, LAnnotation>
where
    Host: CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static;

pub trait CodeViewHost: VirtualizedFileDiffHost {
    fn device_pixel_ratio(&self) -> f64;
    fn prefers_reduced_motion(&self) -> bool;
    fn platform_info(&self) -> PlatformInfo;
    fn random(&self) -> f64;
    fn now(&self) -> f64;
    fn create_shell_observer(&self);
    fn shell_observe(&self, element: &NodeKey);
    fn shell_unobserve(&self, element: &NodeKey);
    fn shell_disconnect(&self);
    fn add_shell_listeners(&self, root: &NodeKey);
    fn remove_shell_listeners(&self, root: &NodeKey);
    fn active_element(&self) -> Option<NodeKey>;
    fn shadow_active_element(&self, element: &NodeKey) -> Option<NodeKey>;
    fn focus_root(&self, root: &NodeKey);
    fn write_slab_spacer(&self, spacer: NodeKey, height: Option<f64>) { .. }
    fn write_slab_sticky(&self, slab: NodeKey, top: f64, bottom: f64) { .. }
    fn write_container_height(&self, container: NodeKey, height: f64) { .. }
}

pub type ScrollListener<Host, Rendered, LAnnotation> = Rc<
    dyn Fn(f64, &CodeView<Host, Rendered, LAnnotation>),
>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlabNodes {
    pub container: NodeKey,
    pub spacer: NodeKey,
    pub slab: NodeKey,
}
```

## pierre_diffs::components::code_view::options

```rust
pub struct CodeViewCallbacks<Rendered, LAnnotation> {
    pub render_custom_header: Option<
        ItemCallback<LAnnotation, FileDiffMetadata, Option<Rendered>>,
    >,
    pub render_header_prefix: Option<
        ItemCallback<LAnnotation, FileDiffMetadata, Option<Rendered>>,
    >,
    pub render_header_filename_suffix: Option<
        ItemCallback<LAnnotation, FileDiffMetadata, Option<Rendered>>,
    >,
    pub render_header_metadata: Option<
        ItemCallback<LAnnotation, FileDiffMetadata, Option<Rendered>>,
    >,
    pub render_annotation: Option<
        ItemCallback2<
            LAnnotation,
            DiffLineAnnotation<LAnnotation>,
            FileDiffMetadata,
            Option<Rendered>,
        >,
    >,
    pub render_gutter_utility: Option<ItemGutterUtilityCallback<LAnnotation, Rendered>>,
    pub on_post_render: Option<ItemCallback2<LAnnotation, NodeKey, PostRenderPhase>>,
    pub on_gutter_utility_click: Option<ItemCallback<LAnnotation, SelectedLineRange>>,
    pub on_line_click: Option<ItemCallback<LAnnotation, LineEventProps<NodeKey>>>,
    pub on_line_number_click: Option<ItemCallback<LAnnotation, LineEventProps<NodeKey>>>,
    pub on_line_enter: Option<ItemCallback<LAnnotation, LineEventProps<NodeKey>>>,
    pub on_line_leave: Option<ItemCallback<LAnnotation, LineEventProps<NodeKey>>>,
    pub on_line_selected: Option<ItemSelectionCallback<LAnnotation>>,
    pub on_line_selection_start: Option<ItemSelectionCallback<LAnnotation>>,
    pub on_line_selection_change: Option<ItemSelectionCallback<LAnnotation>>,
    pub on_line_selection_end: Option<ItemSelectionCallback<LAnnotation>>,
}
impl<Rendered, LAnnotation> Clone for CodeViewCallbacks<Rendered, LAnnotation>;
impl<Rendered, LAnnotation> Default for CodeViewCallbacks<Rendered, LAnnotation>;
impl<Rendered, LAnnotation> PartialEq for CodeViewCallbacks<Rendered, LAnnotation>;

#[derive(Debug, Clone, PartialEq)]
pub struct CodeViewDiffItemContext<LAnnotation> {
    pub item: CodeViewDiffItem<LAnnotation>,
    pub index: usize,
    pub top: f64,
    pub height: f64,
    pub element: Option<NodeKey>,
    pub version: Option<usize>,
    pub rendered_options_revision: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeViewHunkSeparators {
    Simple,
    Metadata,
    LineInfo,
    LineInfoBasic,
}

pub struct CodeViewOptions<Rendered, LAnnotation> {
    pub diff: FileDiffOptions<NodeKey, Rendered, LAnnotation>,
    pub callbacks: CodeViewCallbacks<Rendered, LAnnotation>,
    pub hunk_separators: Option<CodeViewHunkSeparators>,
    pub item_metrics: Option<PartialVirtualFileMetrics>,
    pub pointer_events_on_scroll: Option<bool>,
    pub smooth_scroll_settings: Option<SmoothScrollSettings>,
    pub sticky_headers: Option<bool>,
    pub on_selected_lines_change: Option<SelectedLinesChangeCallback>,
    pub layout: Option<CodeViewLayout>,
    pub render_code_view_header: Option<RenderCodeViewSlotCallback<Rendered>>,
    pub render_code_view_footer: Option<RenderCodeViewSlotCallback<Rendered>>,
}
impl<Rendered, LAnnotation> CodeViewOptions<Rendered, LAnnotation> {
    pub fn validate(&self);
    pub fn layout_or_default(&self) -> CodeViewLayout;
    pub fn smooth_scroll_settings_or_default(&self) -> SmoothScrollSettings;
    pub fn should_disable_pointer_events(&self) -> bool;
    pub fn is_equal(&self, other: &Self) -> bool;
}
impl<Rendered, LAnnotation> Clone for CodeViewOptions<Rendered, LAnnotation>;
impl<Rendered, LAnnotation> Default for CodeViewOptions<Rendered, LAnnotation>;

pub type ItemCallback<LAnnotation, A, R = ()> = PtrEq<
    dyn Fn(&A, &CodeViewDiffItemContext<LAnnotation>) -> R,
>;

pub type ItemCallback2<LAnnotation, A, B, R = ()> = PtrEq<
    dyn Fn(&A, &B, &CodeViewDiffItemContext<LAnnotation>) -> R,
>;

pub type ItemGutterUtilityCallback<LAnnotation, Rendered> = PtrEq<
    dyn Fn(
        &dyn Fn() -> Option<GetHoveredLineResult>,
        &CodeViewDiffItemContext<LAnnotation>,
    ) -> Option<Rendered>,
>;

pub type ItemSelectionCallback<LAnnotation> = PtrEq<
    dyn Fn(Option<&SelectedLineRange>, &CodeViewDiffItemContext<LAnnotation>),
>;

pub type RenderCodeViewSlotCallback<Rendered> = PtrEq<dyn Fn() -> Option<Rendered>>;

pub type SelectedLinesChangeCallback = Rc<dyn Fn(Option<&CodeViewLineSelection>)>;

pub fn compute_item_metrics(
    item_metrics: Option<PartialVirtualFileMetrics>,
) -> VirtualFileMetrics;
pub fn has_code_view_diff_estimate_option_changed<Rendered, LAnnotation>(
    previous: &CodeViewOptions<Rendered, LAnnotation>,
    next: &CodeViewOptions<Rendered, LAnnotation>,
) -> bool;
pub fn has_item_layout_option_changed<Rendered, LAnnotation>(
    previous: &CodeViewOptions<Rendered, LAnnotation>,
    next: &CodeViewOptions<Rendered, LAnnotation>,
) -> bool;
pub fn should_clear_pool<Rendered, LAnnotation>(
    previous: &CodeViewOptions<Rendered, LAnnotation>,
    next: &CodeViewOptions<Rendered, LAnnotation>,
) -> bool;
```

## pierre_diffs::components::code_view::state

```rust
pub const EMPTY_WINDOW_SPECS: VirtualWindowSpecs = _;

#[derive(Debug, Clone, PartialEq)]
pub struct CodeViewLineSelection {
    pub id: String,
    pub range: SelectedLineRange,
}

pub struct ContextItem<Host, Rendered, LAnnotation>
where
    Host: super::CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub index: usize,
    pub top: f64,
    pub height: f64,
    pub element: Option<NodeKey>,
    pub version: Option<usize>,
    pub rendered_options_revision: i64,
    pub kind: ItemKind<Host, Rendered, LAnnotation>,
}
impl<Host, Rendered, LAnnotation> ContextItem<Host, Rendered, LAnnotation>
where
    Host: super::CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub fn id(&self) -> &str;
    pub fn has_type_of(&self, input: &CodeViewItem<LAnnotation>) -> bool;
    pub fn snapshot(&self) -> CodeViewItem<LAnnotation>;
    pub fn instance_key(&self) -> usize;
    pub fn instance(&self) -> &Rc<VirtualizedFileDiff<Host, Rendered, LAnnotation>>;
}

pub struct DiffItemContext<Host, Rendered, LAnnotation>
where
    Host: super::CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub item: CodeViewDiffItem<LAnnotation>,
    pub instance: Rc<VirtualizedFileDiff<Host, Rendered, LAnnotation>>,
    pub options_state: Rc<ItemOptionsState>,
    pub callbacks: ItemCallbackCache<Rendered, LAnnotation>,
}

pub enum FileItemContext {}

pub struct HeaderFooterHost<Rendered> {
    pub element: Option<NodeKey>,
    pub render: Option<RenderCodeViewSlotCallback<Rendered>>,
    pub height: f64,
}
impl<Rendered> Default for HeaderFooterHost<Rendered>;

#[derive(Debug, Clone, PartialEq)]
pub struct ItemAnchor {
    pub id: String,
    pub viewport_offset: f64,
}

pub enum ItemKind<Host, Rendered, LAnnotation>
where
    Host: super::CodeViewHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    Diff(DiffItemContext<Host, Rendered, LAnnotation>),
    File(FileItemContext),
}

pub struct ItemOptionsState {
    pub id: RefCell<String>,
}

pub type ItemRef<Host, Rendered, LAnnotation> = Rc<
    RefCell<ContextItem<Host, Rendered, LAnnotation>>,
>;

#[derive(Debug, Clone, PartialEq)]
pub struct LineAnchor {
    pub id: String,
    pub line_number: usize,
    pub side: Option<SelectionSide>,
    pub viewport_offset: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingAlign {
    Start,
    Center,
    End,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingItemTarget {
    pub target: CodeViewItemScrollTarget,
    pub align: Option<PendingAlign>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingLineTarget {
    pub target: CodeViewLineScrollTarget,
    pub align: Option<PendingAlign>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingRangeTarget {
    pub target: CodeViewRangeScrollTarget,
    pub align: Option<PendingAlign>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PendingScrollTarget {
    Position(CodeViewPositionScrollTarget),
    Line(PendingLineTarget),
    Range(PendingRangeTarget),
    Item(PendingItemTarget),
}
impl PendingScrollTarget {
    pub fn id(&self) -> Option<&str>;
    pub fn with_id(&self, id: String) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RenderState {
    pub scroll_top: f64,
    pub first_index: i64,
    pub last_index: i64,
    pub sticky_height: f64,
    pub sticky_top: f64,
    pub sticky_bottom: f64,
}
impl RenderState {
    pub const RESET: Self = _;
}

#[derive(Debug, Clone, PartialEq)]
pub enum ScrollAnchor {
    Item(ItemAnchor),
    Line(LineAnchor),
}
impl ScrollAnchor {
    pub fn id(&self) -> &str;
    pub fn set_id(&mut self, id: String);
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScrollToAnimation {
    pub position: f64,
    pub velocity: f64,
    pub last_timestamp: f64,
}
```

## pierre_diffs::components::file_diff

```rust
pub use lifecycle::Lifecycle;
pub use lines::Lines;
pub use loading::Loading;
pub use virtualized::Virtualized;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CodeGroups {
    pub deletions: Option<NodeKey>,
    pub additions: Option<NodeKey>,
    pub unified: Option<NodeKey>,
}

pub struct DefaultFileDiffHooks;
impl<Host, Rendered, LAnnotation> FileDiffHooks<Host, Rendered, LAnnotation>
for DefaultFileDiffHooks
where
    Host: FileDiffHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static;

pub struct FileDiff<Host: FileDiffHost, Rendered: 'static, LAnnotation: 'static> { /* private fields */ }
impl<
    Host: FileDiffHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
> FileDiff<Host, Rendered, LAnnotation> {
    pub fn new(
        host: Rc<Host>,
        resize_observer_hub: Rc<ResizeObserverHub<Host>>,
        render_queue: UniversalRenderingManager<Host>,
        highlighter: Rc<dyn DiffsHighlighter>,
        hooks: Rc<dyn FileDiffHooks<Host, Rendered, LAnnotation>>,
        options: FileDiffOptions<NodeKey, Rendered, LAnnotation>,
        request_owner_render: Option<Rc<dyn Fn()>>,
    ) -> Rc<Self>;
    pub fn options(
        &self,
    ) -> std::cell::Ref<'_, FileDiffOptions<NodeKey, Rendered, LAnnotation>>;
    pub fn hunks_renderer(&self) -> std::cell::Ref<'_, DiffHunksRenderer<LAnnotation>>;
    pub fn resize_manager(&self) -> &Rc<ResizeManager<Host>>;
    pub fn scroll_sync_manager(&self) -> &Rc<ScrollSyncManager<Host>>;
    pub fn interaction_manager(&self) -> &Rc<InteractionManager<Host>>;
    pub fn get_theme(&self) -> ThemeOption;
    pub fn get_annotation_slot_name(
        annotation: &DiffLineAnnotation<LAnnotation>,
    ) -> String;
    pub fn get_line_index(
        &self,
        line_number: usize,
        side: Option<SelectionSide>,
    ) -> Option<(i64, i64)>;
    pub fn get_diff_for_line_index(&self) -> Option<Rc<FileDiffMetadata>>;
    pub fn set_options(
        &self,
        options: Option<FileDiffOptions<NodeKey, Rendered, LAnnotation>>,
    );
    pub fn store_options(
        &self,
        options: FileDiffOptions<NodeKey, Rendered, LAnnotation>,
    );
    pub fn sync_interaction_options(&self);
    pub fn set_theme_type(&self, theme_type: ThemeTypes);
    pub fn get_hovered_line(&self) -> Option<GetHoveredLineResult>;
    pub fn line_annotations(&self) -> LineAnnotations<LAnnotation>;
    pub fn get_latest_annotations(&self) -> LineAnnotations<LAnnotation>;
    pub fn get_annotations_for_diff(
        &self,
        file_diff: &FileDiffMetadata,
    ) -> LineAnnotations<LAnnotation>;
    pub fn is_new_annotations(
        &self,
        line_annotations: &LineAnnotations<LAnnotation>,
    ) -> bool;
    pub fn set_line_annotations(&self, line_annotations: LineAnnotations<LAnnotation>);
    pub fn get_input_diff(&self) -> Option<Rc<FileDiffMetadata>>;
    pub fn get_working_diff(
        &self,
        fallback_diff: Option<Rc<FileDiffMetadata>>,
    ) -> Option<Rc<FileDiffMetadata>>;
    pub fn get_rendered_diff(&self) -> Option<Rc<FileDiffMetadata>>;
    pub fn clear_reusable_header(&self);
    pub fn set_selected_lines(
        &self,
        range: Option<SelectedLineRange>,
        options: SelectionWriteOptions,
    );
    pub fn set_line_state_refresh_pending(&self, pending: bool);
    pub fn flush_deferred_line_state(&self);
    pub fn flush_managers(&self);
    pub fn retire(&self, node: NodeKey);
    pub fn should_apply_column_variables(&self, overflow: Overflow) -> bool;
    pub fn handle_expand_hunk(
        &self,
        hunk_index: i64,
        direction: ExpansionDirections,
        expansion_line_count_override: Option<f64>,
    );
    pub fn expand_hunk(
        &self,
        hunk_index: i64,
        direction: ExpansionDirections,
        expansion_line_count_override: Option<f64>,
    );
    pub fn lifecycle(&self) -> Lifecycle<'_, Host, Rendered, LAnnotation>;
    pub fn lines(&self) -> Lines<'_, Host, Rendered, LAnnotation>;
    pub fn loading(&self) -> Loading<'_, Host, Rendered, LAnnotation>;
    pub fn virtualized(&self) -> Virtualized<'_, Host, Rendered, LAnnotation>;
}

pub trait FileDiffHooks<
    Host: FileDiffHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
> {
    fn finalize_render(&self, _file_diff: &FileDiff<Host, Rendered, LAnnotation>) { .. }
    fn expand_hunk(
        &self,
        file_diff: &FileDiff<Host, Rendered, LAnnotation>,
        hunk_index: i64,
        direction: ExpansionDirections,
        expansion_line_count_override: Option<f64>,
    ) { .. }
    fn handle_files_loaded(
        &self,
        file_diff: &FileDiff<Host, Rendered, LAnnotation>,
        expected_diff: &Rc<FileDiffMetadata>,
        files: &FileDiffLoadedFiles,
    ) { .. }
    fn set_line_annotations(
        &self,
        file_diff: &FileDiff<Host, Rendered, LAnnotation>,
        line_annotations: LineAnnotations<LAnnotation>,
    ) { .. }
    fn load_files_if_necessary(
        &self,
        file_diff: &FileDiff<Host, Rendered, LAnnotation>,
    ) { .. }
    fn should_disable_virtualization_buffers(
        &self,
        file_diff: &FileDiff<Host, Rendered, LAnnotation>,
    ) -> bool { .. }
    fn flush_managers_done(&self, _file_diff: &FileDiff<Host, Rendered, LAnnotation>) { .. }
}

pub trait FileDiffHost: ResizeManagerHost + ScrollSyncHost + InteractionHost + ScrollbarGutterHost { .. }

pub enum FileDiffHunkSeparators<Rendered> {
    Simple,
    Metadata,
    LineInfo,
    LineInfoBasic,
    Custom(RenderHunkSeparatorCallback<Rendered>),
}
impl<Rendered> Clone for FileDiffHunkSeparators<Rendered>;
impl<Rendered> From<CodeViewHunkSeparators> for FileDiffHunkSeparators<Rendered>;
impl<Rendered> PartialEq for FileDiffHunkSeparators<Rendered>;

pub struct FileDiffOptions<Element, Rendered, LAnnotation> {
    pub base: BaseDiffOptions,
    pub interaction: InteractionManagerBaseOptions<Element>,
    pub hunk_separators: Option<FileDiffHunkSeparators<Rendered>>,
    pub render_header_prefix: Option<RenderHeaderCallback<Rendered>>,
    pub render_header_filename_suffix: Option<RenderHeaderCallback<Rendered>>,
    pub render_header_metadata: Option<RenderHeaderCallback<Rendered>>,
    pub render_custom_header: Option<RenderHeaderCallback<Rendered>>,
    pub disable_error_handling: Option<bool>,
    pub render_annotation: Option<RenderAnnotationCallback<Rendered, LAnnotation>>,
    pub render_gutter_utility: Option<RenderGutterUtilityCallback<Rendered>>,
    pub on_post_render: Option<OnPostRenderCallback<Element>>,
    pub has_diff_file_loader: bool,
}
impl<Element, Rendered, LAnnotation> FileDiffOptions<Element, Rendered, LAnnotation> {
    pub fn get_theme(&self) -> ThemeOption;
    pub fn expands_hunks_on_click(&self) -> bool;
    pub fn interaction_options(
        &self,
        handle_expand_hunk: Option<HunkExpandCallback>,
        get_line_index: Option<GetLineIndexUtility>,
    ) -> InteractionManagerOptions<Element>;
    pub fn can_partially_render(
        &self,
        force_render: bool,
        annotations_changed: bool,
        did_content_change: bool,
    ) -> bool;
    pub fn should_apply_column_variables(
        &self,
        overflow: crate::types::options::Overflow,
        line_annotation_count: usize,
        pre_has_merge_conflict: bool,
    ) -> bool;
    pub fn renderer_hunk_separators(&self) -> Option<HunkSeparators>;
}
impl<Element, Rendered, LAnnotation> Clone
for FileDiffOptions<Element, Rendered, LAnnotation>;
impl<Element, Rendered, LAnnotation> Default
for FileDiffOptions<Element, Rendered, LAnnotation>;
impl<Element, Rendered, LAnnotation> PartialEq
for FileDiffOptions<Element, Rendered, LAnnotation>;

pub struct FileDiffRenderData<LAnnotation> {
    pub file_diff: Rc<FileDiffMetadata>,
    pub line_annotations: LineAnnotations<LAnnotation>,
}
impl<LAnnotation> Clone for FileDiffRenderData<LAnnotation>;

pub struct FileDiffRenderProps<LAnnotation> {
    pub file_diff: Option<Rc<FileDiffMetadata>>,
    pub defer_managers: bool,
    pub force_render: bool,
    pub prevent_emit: bool,
    pub line_annotations: Option<LineAnnotations<LAnnotation>>,
    pub file_container: Option<NodeKey>,
    pub container_wrapper: Option<NodeKey>,
    pub render_range: Option<RenderRange>,
    pub old_file: Option<Option<FileContents>>,
    pub new_file: Option<Option<FileContents>>,
}
impl<LAnnotation> Default for FileDiffRenderProps<LAnnotation>;

#[derive(Default)]
pub struct HeaderCache {
    pub last_rendered_header: Option<hast::Element>,
    pub header: Option<hast::Element>,
    pub file_diff: Option<Rc<FileDiffMetadata>>,
}

pub type LineAnnotations<LAnnotation> = Rc<Vec<DiffLineAnnotation<LAnnotation>>>;

pub type OnPostRenderCallback<Element> = PtrEq<dyn Fn(&Element, PostRenderPhase)>;

pub type RenderAnnotationCallback<Rendered, LAnnotation> = PtrEq<
    dyn Fn(&DiffLineAnnotation<LAnnotation>, &FileDiffMetadata) -> Option<Rendered>,
>;

pub type RenderGutterUtilityCallback<Rendered> = PtrEq<
    dyn Fn(&dyn Fn() -> Option<GetHoveredLineResult>) -> Option<Rendered>,
>;

pub type RenderHeaderCallback<Rendered> = PtrEq<
    dyn Fn(&FileDiffMetadata) -> Option<Rendered>,
>;

pub type RenderHunkSeparatorCallback<Rendered> = PtrEq<
    dyn Fn(&HunkData) -> Option<Rendered>,
>;

pub trait RenderedContent {
    fn to_node(&self, document: &Document) -> NodeKey;
}

pub trait VirtualizedFileDiffHost: FileDiffHost + VirtualizerHost { .. }

pub fn get_line_index_for_diff(
    file_diff: Option<&FileDiffMetadata>,
    line_number: usize,
    side: SelectionSide,
) -> Option<(usize, usize)>;

impl RenderedContent for String;
impl<Host> FileDiffHost for Host
where
    Host: ResizeManagerHost + ScrollSyncHost + InteractionHost + ScrollbarGutterHost;
impl<Host> VirtualizedFileDiffHost for Host
where
    Host: FileDiffHost + VirtualizerHost;
```

## pierre_diffs::components::virtualized_file_diff::advanced

```rust
pub trait AdvancedVirtualizer {
    fn instance_changed(&self, instance: &InstanceRef, layout_dirty: bool);
    fn get_window_specs(&self) -> VirtualWindowSpecs;
    fn get_local_top_for_instance(&self, instance: &InstanceRef) -> f64;
}

pub enum VirtualizerKind<Host: VirtualizerHost> {
    Simple(Rc<Virtualizer<Host>>),
    Advanced(Weak<dyn AdvancedVirtualizer>),
}
impl<Host: VirtualizerHost> VirtualizerKind<Host> {
    pub fn is_simple(&self) -> bool;
    pub fn is_advanced(&self) -> bool;
    pub fn simple(&self) -> Option<&Rc<Virtualizer<Host>>>;
    pub fn advanced(&self) -> Option<Rc<dyn AdvancedVirtualizer>>;
    pub fn get_window_specs(&self) -> VirtualWindowSpecs;
    pub fn instance_changed(&self, instance: &InstanceRef, layout_dirty: bool);
}
```

## pierre_diffs::components::virtualized_file_diff::instance

```rust
#[derive(Debug, Clone)]
pub struct CodeViewLayoutUpdate {
    pub height: f64,
    pub hydrated_diff: Option<Rc<FileDiffMetadata>>,
}

pub struct PendingRenderUpdate {
    pub pending_render_diff: Rc<FileDiffMetadata>,
    pub layout_diff_changed: bool,
    pub rendered_diff_changed: bool,
    pub annotations_changed: bool,
}

pub struct VirtualizedFileDiff<
    Host: VirtualizedFileDiffHost,
    Rendered: 'static,
    LAnnotation: 'static,
> { /* private fields */ }
impl<Host, Rendered, LAnnotation> VirtualizedFileDiff<Host, Rendered, LAnnotation>
where
    Host: VirtualizedFileDiffHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static,
{
    pub fn new(
        host: Rc<Host>,
        resize_observer_hub: Rc<ResizeObserverHub<Host>>,
        render_queue: UniversalRenderingManager<Host>,
        highlighter: Rc<dyn DiffsHighlighter>,
        options: FileDiffOptions<NodeKey, Rendered, LAnnotation>,
        virtualizer: VirtualizerKind<Host>,
        metrics: PartialVirtualFileMetrics,
        request_owner_render: Option<Rc<dyn Fn()>>,
    ) -> Rc<Self>;
    pub fn file_diff(&self) -> &Rc<FileDiff<Host, Rendered, LAnnotation>>;
    pub fn is_setup(&self) -> bool;
    pub fn layout(&self) -> std::cell::Ref<'_, DiffLayout>;
    pub fn set_metrics(&self, metrics: PartialVirtualFileMetrics, force: bool);
    #[cfg(test)]
    pub fn pending_render_diffs(
        &self,
    ) -> Option<(Rc<FileDiffMetadata>, Rc<FileDiffMetadata>)>;
    pub fn get_virtualized_height(&self) -> f64;
    pub fn top(&self) -> Option<f64>;
    pub fn is_visible(&self) -> bool;
    pub fn with_layout<Output>(
        &self,
        layout_diff: Option<&FileDiffMetadata>,
        body: impl FnOnce(&mut DiffLayout, &LayoutContext<'_>) -> Output,
    ) -> Output;
    pub fn get_layout_diff(&self) -> Option<Rc<FileDiffMetadata>>;
    pub fn get_layout_annotations(&self) -> LineAnnotations<LAnnotation>;
    pub fn sync_virtualized_top(&self);
    pub fn reset_layout_cache(&self, options: ResetLayoutCacheOptions);
    pub fn invalidate_derived_layout_cache(&self, include_estimated_heights: bool);
    pub fn compute_approximate_size(
        &self,
        force: bool,
        file_diff: Option<&FileDiffMetadata>,
    );
    pub fn sync_line_annotations(
        &self,
        line_annotations: Option<&LineAnnotations<LAnnotation>>,
    ) -> bool;
    pub fn update_pending_render(
        &self,
        next_file_diff: &Rc<FileDiffMetadata>,
        line_annotations: Option<&LineAnnotations<LAnnotation>>,
    ) -> PendingRenderUpdate;
    pub fn pending_render_for(
        &self,
        next_file_diff: &Rc<FileDiffMetadata>,
    ) -> Option<Rc<FileDiffMetadata>>;
    pub fn update_code_view_layout(
        &self,
        file_diff: &Rc<FileDiffMetadata>,
        top: f64,
        reset: Option<PendingCodeViewLayoutReset>,
        line_annotations: Option<&LineAnnotations<LAnnotation>>,
    ) -> CodeViewLayoutUpdate;
    pub fn get_line_position(
        &self,
        line_number: usize,
        side: SelectionSide,
    ) -> Option<LinePosition>;
    pub fn compute_render_range_from_window(
        &self,
        file_diff: &FileDiffMetadata,
        file_top: f64,
        window: RenderWindow,
    ) -> RenderRange;
    pub fn get_numeric_scroll_anchor(
        &self,
        local_viewport_top: f64,
    ) -> Option<NumericScrollLineAnchor>;
    pub fn get_advanced_sticky_specs(
        &self,
        window_specs: Option<RenderWindow>,
    ) -> Option<StickySpecs>;
    pub fn reconcile_heights(&self) -> bool;
    pub fn set_line_annotations(&self, line_annotations: LineAnnotations<LAnnotation>);
    pub fn set_options(
        &self,
        options: Option<FileDiffOptions<NodeKey, Rendered, LAnnotation>>,
    );
    pub fn set_options_from_code_view(
        &self,
        options: FileDiffOptions<NodeKey, Rendered, LAnnotation>,
    );
    pub fn set_theme_type(&self, theme_type: ThemeTypes);
    pub fn is_line_renderable(&self, line_number: usize) -> bool;
    pub fn reveal_line(&self, line_number: usize) -> bool;
    pub fn expand_hunk(
        &self,
        hunk_index: i64,
        direction: ExpansionDirections,
        expansion_line_count_override: Option<f64>,
    );
    pub fn render(&self, props: FileDiffRenderProps<LAnnotation>) -> bool;
    pub fn rerender(&self);
    pub fn clean_up(&self, recycle: bool);
}
impl<Host, Rendered, LAnnotation> SubscribedInstance
for VirtualizedFileDiff<Host, Rendered, LAnnotation>
where
    Host: VirtualizedFileDiffHost,
    Rendered: RenderedContent + 'static,
    LAnnotation: Clone + PartialEq + 'static;
```

## pierre_diffs::components::virtualized_file_diff::layout

```rust
pub const VIRTUALIZED_FILE_DIFF_LAYOUT_CHECKPOINT_INTERVAL: usize = 3_000;

#[derive(Debug, Clone)]
pub struct DiffLayout {
    pub top: Option<f64>,
    pub height: f64,
    pub metrics: VirtualFileMetrics,
    pub cache: DiffLayoutCache,
    pub layout_dirty: bool,
}
impl DiffLayout {
    pub fn get_numeric_scroll_anchor(
        &mut self,
        local_viewport_top: f64,
        ctx: &LayoutContext<'_>,
    ) -> Option<NumericScrollLineAnchor>;
    pub fn new(metrics: PartialVirtualFileMetrics) -> Self;
    pub fn set_metrics(
        &mut self,
        metrics: PartialVirtualFileMetrics,
        force: bool,
        ctx: &LayoutContext<'_>,
    ) -> bool;
    pub fn set_file_annotation_height(&mut self, next_height: f64) -> bool;
    pub fn get_line_height(&self, line_index: i64, has_metadata_line: bool) -> f64;
    pub fn get_estimated_line_height(&self, has_metadata_line: bool) -> f64;
    pub fn reset_layout_cache(
        &mut self,
        options: ResetLayoutCacheOptions,
        ctx: &LayoutContext<'_>,
    ) -> bool;
    pub fn invalidate_derived_layout_cache(
        &mut self,
        include_estimated_heights: bool,
        reset_render_range: bool,
    ) -> bool;
    pub fn compute_approximate_size(
        &mut self,
        force: bool,
        file_diff: Option<&FileDiffMetadata>,
        ctx: &LayoutContext<'_>,
    );
    pub fn get_active_estimated_height(
        &mut self,
        file_diff: Option<&FileDiffMetadata>,
        ctx: &LayoutContext<'_>,
    ) -> f64;
    pub fn ensure_estimated_diff_heights(
        &mut self,
        file_diff: Option<&FileDiffMetadata>,
        ctx: &LayoutContext<'_>,
    );
    pub fn approximate_layout_checkpoints(
        &mut self,
        file_diff: &FileDiffMetadata,
        ctx: &LayoutContext<'_>,
    );
    pub fn get_layout_checkpoint_before_line_index(
        &self,
        line_index: i64,
    ) -> Option<DiffLayoutCheckpoint>;
    pub fn get_layout_checkpoint_before_top(
        &self,
        top: f64,
        hunk_line_count: Option<usize>,
    ) -> Option<DiffLayoutCheckpoint>;
    pub fn get_layout_line_count(
        &self,
        file_diff: &FileDiffMetadata,
        diff_style: DiffStyle,
        ctx: &LayoutContext<'_>,
    ) -> usize;
    pub fn get_line_position(
        &mut self,
        line_number: usize,
        side: SelectionSide,
        ctx: &LayoutContext<'_>,
    ) -> Option<LinePosition>;
    pub fn compute_render_range_from_window<Metadata>(
        &mut self,
        file_diff: &FileDiffMetadata,
        file_top: f64,
        window: RenderWindow,
        line_annotations: &[DiffLineAnnotation<Metadata>],
        ctx: &LayoutContext<'_>,
    ) -> RenderRange;
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DiffLayoutCache {
    pub height_deltas: HashMap<i64, f64>,
    pub measured_height_delta_total: f64,
    pub estimated_split_height: Option<f64>,
    pub estimated_unified_height: Option<f64>,
    pub checkpoints: Vec<DiffLayoutCheckpoint>,
    pub total_lines: usize,
    pub file_annotation_height: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiffLayoutCheckpoint {
    pub rendered_line_index: usize,
    pub line_index: i64,
    pub top: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct LayoutContext<'ctx> {
    pub options: LayoutOptions,
    pub expanded_hunks: &'ctx ExpandedHunks<'ctx>,
    pub layout_diff: Option<&'ctx FileDiffMetadata>,
    pub resize_debugging: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LayoutOptions {
    pub disable_file_header: bool,
    pub collapsed: bool,
    pub expand_unchanged: bool,
    pub collapsed_context_threshold: usize,
    pub diff_style: DiffStyle,
    pub hunk_separators: HunkSeparators,
    pub has_file_loader: bool,
}
impl LayoutOptions {
    pub fn of<Element, Rendered, LAnnotation>(
        options: &FileDiffOptions<Element, Rendered, LAnnotation>,
    ) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetLayoutCacheOptions {
    pub force_simple_recompute: bool,
    pub include_estimated_heights: bool,
    pub reset_render_range: bool,
}
impl Default for ResetLayoutCacheOptions;

pub fn are_optional_files_equal(
    file_a: Option<&FileContents>,
    file_b: Option<&FileContents>,
) -> bool;
pub fn can_hydrate_collapsed_context(
    file_diff: &FileDiffMetadata,
    has_file_loader: bool,
) -> bool;
pub fn get_expanded_line_count(
    file_diff: &FileDiffMetadata,
    diff_style: DiffStyle,
    ctx: &LayoutContext<'_>,
) -> usize;
pub fn get_option_hunk_separator_type<Rendered>(
    hunk_separators: Option<&FileDiffHunkSeparators<Rendered>>,
) -> HunkSeparators;
pub fn has_diff_estimate_option_changed<Element, Rendered, LAnnotation>(
    previous_options: &FileDiffOptions<Element, Rendered, LAnnotation>,
    next_options: &FileDiffOptions<Element, Rendered, LAnnotation>,
) -> bool;
pub fn has_diff_layout_option_changed<Element, Rendered, LAnnotation>(
    previous_options: &FileDiffOptions<Element, Rendered, LAnnotation>,
    next_options: &FileDiffOptions<Element, Rendered, LAnnotation>,
) -> bool;
pub fn has_file_annotations<Metadata>(
    file_diff: &FileDiffMetadata,
    line_annotations: &[DiffLineAnnotation<Metadata>],
) -> bool;
pub fn parse_line_index(line_index_attr: &str, diff_style: DiffStyle) -> i64;
```

## pierre_diffs::components::virtualized_file_diff::window

```rust
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LinePosition {
    pub top: f64,
    pub height: f64,
}
```

## pierre_diffs::components::virtualizer

```rust
pub const DEFAULT_OVERSCROLL_SIZE: f64 = 1000.0;
pub const INTERSECTION_OBSERVER_MARGIN: f64 = _;
pub const INTERSECTION_OBSERVER_THRESHOLD: [f64; 4] = _;

#[derive(Debug, Clone, PartialEq)]
pub struct AnchorLine<Element> {
    pub line_index: String,
    pub element: Element,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileTypeOffset {
    Top,
    Bottom,
}

pub type InstanceRef = Rc<dyn SubscribedInstance>;

#[derive(Debug, Clone, PartialEq)]
pub struct IntersectionEntry<Element> {
    pub target: Element,
    pub is_intersecting: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntersectionObserverInit<Element> {
    pub root: Root<Element>,
    pub threshold: [f64; 4],
    pub root_margin: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResizeEntry<Element> {
    pub target: Element,
    pub block_size: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Root<Element> {
    Document,
    Element(Element),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScrollBehavior {
    Auto,
    Instant,
    Smooth,
}

pub trait SubscribedInstance {
    fn on_render(&self, dirty: bool) -> bool;
    fn reconcile_heights(&self) -> bool;
    fn set_visibility(&self, visible: bool);
}

pub struct Virtualizer<Host: VirtualizerHost> {
    pub __id: String,
    pub config: VirtualizerConfig,
    /* private fields */
}
impl<Host: VirtualizerHost> Virtualizer<Host> {
    pub fn new(
        host: Rc<Host>,
        render_queue: UniversalRenderingManager<Host>,
        config: VirtualizerConfig,
    ) -> Rc<Self>;
    pub fn setup(&self, root: Root<NodeKey>, content_container: Option<NodeKey>);
    pub fn instance_changed(&self, instance: &InstanceRef, dom_dirty: bool);
    pub fn request_height_reconcile(&self, instance: &InstanceRef);
    pub fn get_window_specs(&self) -> VirtualWindowSpecs;
    pub fn get_root(&self) -> Option<Root<NodeKey>>;
    pub fn is_instance_visible(&self, element_top: f64, element_height: f64) -> bool;
    pub fn handle_container_resize(&self, entries: &[ResizeEntry<NodeKey>]);
    pub fn clean_up(&self);
    pub fn get_offset_in_scroll_container(&self, element: &NodeKey) -> f64;
    pub fn connect(
        self: &Rc<Self>,
        container: NodeKey,
        instance: InstanceRef,
    ) -> Box<dyn Fn()>;
    pub fn disconnect(&self, container: &NodeKey);
    pub fn handle_window_resize(&self);
    pub fn handle_window_scroll(&self);
    pub fn handle_element_scroll(&self);
    pub fn handle_intersection_change(&self, entries: &[IntersectionEntry<NodeKey>]);
    pub fn get_scroll_top(&self) -> f64;
    pub fn scroll_to(&self, options: VirtualizerScrollOptions);
    #[cfg(test)]
    pub fn observed_state(&self) -> (usize, usize, f64, f64);
    #[cfg(test)]
    pub fn instance_changed_calls(&self) -> Vec<bool>;
    #[cfg(test)]
    pub fn is_dom_dirty(&self) -> bool;
    pub fn mark_dom_dirty(&self);
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VirtualizerConfig {
    pub overscroll_size: f64,
    pub intersection_observer_margin: f64,
    pub resize_debugging: bool,
}
impl Default for VirtualizerConfig;

pub trait VirtualizerHost: AnimationFrames + Sized + 'static {
    fn document(&self) -> &Document;
    fn window_scroll_y(&self) -> f64;
    fn window_inner_height(&self) -> f64;
    fn document_scroll_height(&self) -> f64;
    fn element_scroll_top(&self, element: &NodeKey) -> f64;
    fn element_scroll_height(&self, element: &NodeKey) -> f64;
    fn element_bounding_height(&self, element: &NodeKey) -> f64;
    fn element_bounding_top(&self, element: &NodeKey) -> f64;
    fn element_offset_height(&self, element: &NodeKey) -> f64;
    fn window_scroll_to(&self, top: f64, behavior: ScrollBehavior);
    fn element_scroll_to(&self, element: &NodeKey, top: f64, behavior: ScrollBehavior);
    fn element_scroll_by(&self, element: &NodeKey, scroll_offset: f64) { .. }
    fn create_observers(&self, intersection: IntersectionObserverInit<NodeKey>);
    fn disconnect_observers(&self);
    fn observe_resize(&self, element: &NodeKey);
    fn observe_document_resize(&self);
    fn observe_intersection(&self, element: &NodeKey);
    fn unobserve_intersection(&self, element: &NodeKey);
    fn add_window_listeners(&self);
    fn add_element_scroll_listener(&self, root: &NodeKey);
    fn remove_listeners(&self, root: Option<&Root<NodeKey>>);
    fn console_log(
        &self,
        message: &str,
        virtualizer_id: &str,
        size_change: f64,
        new_size: f64,
    );
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VirtualizerScrollOptions {
    pub top: f64,
    pub behavior: ScrollBehavior,
}
```

## pierre_diffs::constants

```rust
pub const CODE_VIEW_FOOTER_ATTRIBUTE: &str = "data-diffs-code-view-footer";
pub const CODE_VIEW_HEADER_ATTRIBUTE: &str = "data-diffs-code-view-header";
pub const CORE_CSS_ATTRIBUTE: &str = "data-core-css";
pub const CUSTOM_HEADER_SLOT_ID: &str = "header-custom";
pub const DEFAULT_CODE_VIEW_FILE_METRICS: VirtualFileMetrics = _;
pub const DEFAULT_CODE_VIEW_LAYOUT: CodeViewLayout = _;
pub const DEFAULT_COLLAPSED_CONTEXT_THRESHOLD: usize = 1;
pub const DEFAULT_EXPANDED_REGION: HunkExpansionRegion = _;
pub const DEFAULT_HIGHLIGHTER: HighlighterTypes = _;
pub const DEFAULT_RENDER_RANGE: RenderRange = _;
pub const DEFAULT_SMOOTH_SCROLL_SETTINGS: SmoothScrollSettings = _;
pub const DEFAULT_TOKENIZE_MAX_LENGTH: usize = 100_000;
pub const DEFAULT_VIRTUAL_FILE_METRICS: VirtualFileMetrics = _;
pub const DIFFS_DEVELOPMENT_BUILD: bool = _;
pub const DIFFS_SCROLLBAR_GUTTER_MEASURED_PROPERTY: &str = "--diffs-scrollbar-gutter-measured";
pub const DIFFS_SCROLLBAR_MEASURE_ATTRIBUTE: &str = "data-diffs-scrollbar-measure";
pub const DIFFS_TAG_NAME: &str = "diffs-container";
pub const EMPTY_RENDER_RANGE: RenderRange = _;
pub const HEADER_FILENAME_SUFFIX_SLOT_ID: &str = "header-filename-suffix";
pub const HEADER_METADATA_SLOT_ID: &str = "header-metadata";
pub const HEADER_PREFIX_SLOT_ID: &str = "header-prefix";
pub const THEME_CSS_ATTRIBUTE: &str = "data-theme-css";
pub const UNSAFE_CSS_ATTRIBUTE: &str = "data-unsafe-css";

pub fn default_themes() -> ThemesType;
```

## pierre_diffs::diff

```rust
pub const INCLUDE_HEADERS: HeaderOptions = _;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeObject {
    pub count: usize,
    pub added: bool,
    pub removed: bool,
    pub value: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct HeaderOptions {
    pub include_index: bool,
    pub include_underline: bool,
    pub include_file_headers: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PatchOptions {
    pub context: Option<usize>,
    pub header_options: Option<HeaderOptions>,
    pub ignore_whitespace: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct PatchSide<'text> {
    pub file_name: &'text str,
    pub contents: &'text str,
    pub header: Option<&'text str>,
}

pub fn create_two_files_patch(
    old_side: PatchSide<'_>,
    new_side: PatchSide<'_>,
    options: PatchOptions,
) -> String;
pub fn diff_chars(old_string: &str, new_string: &str) -> Vec<ChangeObject>;
pub fn diff_lines(old_string: &str, new_string: &str) -> Vec<ChangeObject>;
pub fn diff_words_with_space(old_string: &str, new_string: &str) -> Vec<ChangeObject>;
```

## pierre_diffs::document

```rust
#[derive(Default)]
pub struct Document { /* private fields */ }
impl Document {
    pub fn new() -> Self;
    pub fn set_observer(&self, observer: Option<Observer>);
    pub fn exists(&self, node: NodeKey) -> bool;
    pub fn capacity(&self) -> usize;
    pub fn create_element(&self, tag: &str) -> NodeKey;
    pub fn create_text(&self, text: &str) -> NodeKey;
    pub fn create_from_hast(&self, element: &hast::Element) -> NodeKey;
    pub fn shadow_root(&self, host: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn attach_shadow(&self, host: impl Borrow<NodeKey>) -> NodeKey;
    pub fn append_child(
        &self,
        parent: impl Borrow<NodeKey>,
        child: impl Borrow<NodeKey>,
    );
    pub fn insert_before(
        &self,
        parent: impl Borrow<NodeKey>,
        child: impl Borrow<NodeKey>,
        reference: Option<NodeKey>,
    );
    pub fn prepend(&self, parent: impl Borrow<NodeKey>, child: impl Borrow<NodeKey>);
    pub fn before(&self, node: impl Borrow<NodeKey>, child: impl Borrow<NodeKey>);
    pub fn after(&self, node: impl Borrow<NodeKey>, child: impl Borrow<NodeKey>);
    pub fn first_child(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn next_sibling(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn remove(&self, node: impl Borrow<NodeKey>);
    pub fn discard(&self, node: impl Borrow<NodeKey>);
    pub fn replace_children(&self, parent: impl Borrow<NodeKey>, children: &[NodeKey]);
    pub fn parent(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn is_attached(
        &self,
        node: impl Borrow<NodeKey>,
        root: impl Borrow<NodeKey>,
    ) -> bool;
    pub fn child_nodes(&self, node: impl Borrow<NodeKey>) -> Vec<NodeKey>;
    pub fn edit_properties(
        &self,
        node: impl Borrow<NodeKey>,
        edit: impl FnOnce(&mut Properties),
    );
    pub fn attributes(&self, node: impl Borrow<NodeKey>) -> Vec<(String, String)>;
    pub fn children(&self, node: impl Borrow<NodeKey>) -> Vec<NodeKey>;
    pub fn element_child_from(
        &self,
        parent: impl Borrow<NodeKey>,
        start: usize,
    ) -> Option<(usize, NodeKey)>;
    pub fn previous_element_sibling(
        &self,
        node: impl Borrow<NodeKey>,
    ) -> Option<NodeKey>;
    pub fn next_sibling_element(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn next_element_sibling(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
    pub fn has_attribute(&self, node: impl Borrow<NodeKey>, name: &str) -> bool;
    pub fn tag_name(&self, node: impl Borrow<NodeKey>) -> String;
    pub fn text_content(&self, node: impl Borrow<NodeKey>) -> String;
    pub fn get_attribute(
        &self,
        node: impl Borrow<NodeKey>,
        name: &str,
    ) -> Option<String>;
    pub fn set_attribute(&self, node: impl Borrow<NodeKey>, name: &str, value: &str);
    pub fn remove_attribute(&self, node: impl Borrow<NodeKey>, name: &str);
    pub fn set_style_property(
        &self,
        node: impl Borrow<NodeKey>,
        name: &str,
        value: &str,
    );
    pub fn get_style_property(&self, node: impl Borrow<NodeKey>, name: &str) -> String;
    pub fn remove_style_property(&self, node: impl Borrow<NodeKey>, name: &str);
    pub fn query_by_attribute(
        &self,
        root: impl Borrow<NodeKey>,
        name: &str,
        value: Option<&str>,
    ) -> Vec<NodeKey>;
    pub fn closest(
        &self,
        node: impl Borrow<NodeKey>,
        matches: impl Fn(NodeKey) -> bool,
    ) -> Option<NodeKey>;
    pub fn assigned_slot(&self, node: impl Borrow<NodeKey>) -> Option<NodeKey>;
}

#[derive(Debug, Clone, PartialEq)]
pub enum Mutation {
    SetAttribute { node: NodeKey, name: String, value: String },
    RemoveAttribute { node: NodeKey, name: String },
    SetStyleProperty { node: NodeKey, name: String, value: String },
    RemoveStyleProperty { node: NodeKey, name: String },
    Append { parent: NodeKey, child: NodeKey },
    InsertBefore { parent: NodeKey, child: NodeKey, reference: Option<NodeKey> },
    Remove { node: NodeKey },
    ReplaceChildren { parent: NodeKey, children: Vec<NodeKey> },
    EditProperties { node: NodeKey },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeKey { /* private fields */ }
impl NodeKey {
    pub fn as_u64(self) -> u64;
}
```

## pierre_diffs::hast

```rust
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Element {
    pub tag_name: String,
    pub properties: Properties,
    pub children: Vec<ElementContent>,
    /* private fields */
}
impl Element {
    pub fn new(
        tag_name: &str,
        properties: Properties,
        children: Vec<ElementContent>,
    ) -> Self;
}
impl RenderedContent for hast::Element;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum ElementContent {
    Element(Element),
    Text(Text),
}
impl ElementContent {
    pub fn text_content(&self) -> String;
    pub fn as_element(&self) -> Option<&Element>;
    pub fn as_element_mut(&mut self) -> Option<&mut Element>;
}
impl From<Element> for ElementContent;
impl From<Text> for ElementContent;

#[derive(Debug, Clone, PartialEq)]
pub enum PropValue {
    Undefined,
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}
impl From<&str> for PropValue;
impl From<String> for PropValue;
impl From<i64> for PropValue;
impl From<usize> for PropValue;
impl Serialize for PropValue;
impl<Value: Into<PropValue>> From<Option<Value>> for PropValue;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Properties(_);
impl Properties {
    pub fn new() -> Self;
    pub fn set(&mut self, key: &str, value: impl Into<PropValue>);
    pub fn with(mut self, key: &str, value: impl Into<PropValue>) -> Self;
    pub fn extend(&mut self, other: &Properties);
    pub fn remove(&mut self, key: &str);
    pub fn set_style_property(&mut self, name: &str, value: &str);
    pub fn remove_style_property(&mut self, name: &str);
    pub fn get_style_property(&self, name: &str) -> String;
    pub fn get(&self, key: &str) -> Option<&PropValue>;
    pub fn defined(&self) -> impl Iterator<Item = (&str, &PropValue)>;
}
impl Serialize for Properties;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Text {
    pub value: String,
    /* private fields */
}
impl Text {
    pub fn new(value: &str) -> Self;
}
```

## pierre_diffs::highlighter_types

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct CodeToTokensOptions {
    pub lang: String,
    pub theme: ThemeOption,
    pub default_color: bool,
    pub css_variable_prefix: String,
    pub tokenize_max_line_length: Option<usize>,
    pub tokenize_time_limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecorationItem {
    pub start: DecorationPosition,
    pub end: DecorationPosition,
    pub properties: BTreeMap<String, String>,
    pub always_wrap: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecorationPosition {
    pub line: usize,
    pub character: usize,
}

pub trait DiffsHighlighter {
    fn name(&self) -> &str;
    fn get_theme(&self, theme_name: &str) -> ThemeData;
    fn code_to_tokens(
        &self,
        code: &str,
        options: &CodeToTokensOptions,
    ) -> Vec<Vec<ThemedToken>>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct PlainTextHighlighter;
impl DiffsHighlighter for PlainTextHighlighter;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ThemeData {
    pub theme_type: Option<crate::types::options::BaseThemeType>,
    pub fg: String,
    pub bg: String,
    pub colors: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ThemedToken {
    pub content: String,
    pub offset: usize,
    pub color: Option<String>,
    pub bg_color: Option<String>,
    pub font_style: Option<u8>,
    pub html_style: Option<Rc<[(String, String)]>>,
    pub html_attrs: Option<Vec<(String, String)>>,
    pub token_type: Option<u8>,
}

pub fn theme_names(theme: &ThemeOption) -> Vec<&str>;
```

## pierre_diffs::highlights::backend

```rust
pub struct HighlightsHighlighter<Source> {
    pub theme_resolver: ThemeResolver<DiffsTheme>,
    /* private fields */
}
impl<Source: HighlightRecords> HighlightsHighlighter<Source> {
    pub fn new(source: Source) -> Self;
    pub fn with_custom_themes(
        source: Source,
        custom: BTreeMap<String, serde_json::Value>,
    ) -> Self;
    pub fn is_disposed(&self) -> bool;
    pub fn dispose(&self);
    pub fn resolved_theme(&self, name: &str) -> Rc<DiffsTheme>;
    pub fn has_loaded_languages(&self, _languages: &[&str]) -> bool;
}
impl<Source: HighlightRecords> DiffsHighlighter for HighlightsHighlighter<Source>;
```

## pierre_diffs::highlights::data

```rust
pub fn bundled_themes() -> impl Iterator<Item = (&'static str, &'static Value)>;
pub fn language_id(lowercase_name: &str) -> Option<u8>;
pub fn token_types() -> &'static [String];
```

## pierre_diffs::highlights::highlighter

```rust
pub trait HighlightRecords {
    fn records(&self, text: &str, lang_id: u8) -> Vec<u32>;
}

#[derive(Debug, Clone)]
pub struct HighlightsOptions {
    pub lang: String,
    pub theme: ThemeChoice,
    pub default_color: DefaultColor,
    pub css_variable_prefix: String,
    pub tokenize_max_line_length: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TokensResult {
    pub tokens: Vec<Vec<ThemedToken>>,
    pub meta: ThemeMeta,
}

pub fn code_to_tokens(
    source: &dyn HighlightRecords,
    code: &str,
    options: &HighlightsOptions,
) -> Result<TokensResult, HighlightsError>;
pub fn is_ansi(lang: &str) -> bool;
pub fn is_supported_language(lang: &str) -> bool;
pub fn lang_id_of(lang: &str) -> Result<u8, HighlightsError>;
```

## pierre_diffs::highlights::theme

```rust
pub const DEFAULT_CSS_VARIABLE_PREFIX: &str = "--hls-";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CssPalette {
    pub prefix: Option<String>,
    pub defaults: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CssVariables {
    None,
    All,
    Palette(CssPalette),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Player {
    pub cursor: Option<String>,
    pub selection: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedTheme {
    pub name: String,
    pub styles: Vec<Option<ThemeStyle>>,
    pub fg: Option<String>,
    pub bg: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResolvedSyntax {
    pub color: Option<String>,
    pub font_style: Option<String>,
    pub font_weight: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SyntaxEntry {
    Color(String),
    Settings(SyntaxSettings),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SyntaxSettings {
    pub color: Option<String>,
    pub font_style: Option<String>,
    pub font_weight: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThemeStyle {
    pub color: Option<String>,
    pub italic: bool,
    pub weight: u16,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ZedStyle {
    pub strings: BTreeMap<String, String>,
    pub players: Vec<Player>,
    pub syntax: BTreeMap<String, SyntaxEntry>,
}

#[derive(Debug)]
pub struct ZedTheme {
    pub name: String,
    pub appearance: Option<String>,
    pub style: ZedStyle,
    pub css_variables: CssVariables,
    /* private fields */
}
impl ZedTheme {
    pub fn from_json(value: &Value) -> Self;
    pub fn with_name(&self, name: &str) -> Self;
}
impl Clone for ZedTheme;
impl PartialEq for ZedTheme;

pub fn css_variable(name: &str, css_variable_prefix: &str) -> String;
pub fn is_theme_color(value: &str) -> bool;
pub fn prepare_theme(theme: &ZedTheme, css_variable_prefix: &str) -> Rc<PreparedTheme>;
pub fn resolve_theme_style(style: &ZedStyle, name: &str) -> ThemeStyle;
pub fn resolve_theme_syntax(
    syntax: &BTreeMap<String, SyntaxEntry>,
    name: &str,
) -> Option<ResolvedSyntax>;
pub fn theme_background(style: &ZedStyle) -> Option<&str>;
pub fn theme_foreground(style: &ZedStyle) -> Option<&str>;
```

## pierre_diffs::highlights::themes

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct DiffsTheme {
    pub name: String,
    pub theme_type: BaseThemeType,
    pub fg: String,
    pub bg: String,
    pub colors: BTreeMap<String, String>,
    pub zed: Rc<ZedTheme>,
}
impl DiffsTheme {
    pub fn to_theme_data(&self) -> ThemeData;
}

pub fn create_diffs_highlights_theme_resolver(
    custom: BTreeMap<String, Value>,
) -> ThemeResolver<DiffsTheme>;
pub fn create_highlights_theme(name: &str, raw: &Value) -> DiffsTheme;
```

## pierre_diffs::highlights::theming

```rust
pub type FallbackLoader<Theme> = Box<dyn Fn(&str) -> Option<Theme>>;

pub type NormalizeTheme<Theme> = Box<dyn Fn(Theme, &str) -> Result<Theme, ThemeError>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThemeError {
    Duplicate(String),
    Unregistered(String),
    Unresolved(String),
    Invalid(String),
}
impl std::error::Error for ThemeError;
impl std::fmt::Display for ThemeError;

pub type ThemeLoader<Theme> = Box<dyn Fn() -> Option<Theme>>;

pub struct ThemeResolver<Theme> { /* private fields */ }
impl<Theme> ThemeResolver<Theme> {
    pub fn new(
        fallback_loader: Option<FallbackLoader<Theme>>,
        normalize_theme: Option<NormalizeTheme<Theme>>,
    ) -> Self;
    pub fn register_theme(
        &mut self,
        name: &str,
        loader: ThemeLoader<Theme>,
    ) -> Result<(), ThemeError>;
    pub fn register_theme_if_absent(
        &mut self,
        name: &str,
        loader: ThemeLoader<Theme>,
    ) -> bool;
    pub fn has_registered_theme(&self, name: &str) -> bool;
    pub fn resolve_theme(&self, name: &str) -> Result<Rc<Theme>, ThemeError>;
    pub fn resolve_themes(&self, names: &[&str]) -> Result<Vec<Rc<Theme>>, ThemeError>;
    pub fn seed_resolved_theme(&self, name: &str, theme: Theme);
    pub fn get_resolved_theme(&self, name: &str) -> Option<Rc<Theme>>;
    pub fn get_resolved_themes(
        &self,
        names: &[&str],
    ) -> Result<Vec<Rc<Theme>>, ThemeError>;
    pub fn has_resolved_theme(&self, name: &str) -> bool;
    pub fn has_resolved_themes(&self, names: &[&str]) -> bool;
    pub fn clear_resolved_themes(&self);
}
```

## pierre_diffs::highlights::tokens

```rust
pub const LINE_MARKER: u32 = _;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefaultColor {
    Key(String),
    False,
    LightDark,
}
impl Default for DefaultColor;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HighlightsError {
    EmptyThemes,
    MissingLightDark,
    MissingDefaultColor(String),
    UnknownLanguage(String),
}
impl std::error::Error for HighlightsError;
impl std::fmt::Display for HighlightsError;

#[derive(Debug, Clone)]
pub struct TaggedTheme {
    pub color: Option<String>,
    pub role: ThemeRole,
    pub prepared: Rc<PreparedTheme>,
}

#[derive(Debug, Clone)]
pub enum ThemeChoice {
    Single(Rc<ZedTheme>),
    Keyed(Vec<(String, Rc<ZedTheme>)>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThemeMeta {
    pub fg: Option<String>,
    pub bg: Option<String>,
    pub theme_name: String,
    pub root_style: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeRole {
    Single,
    Default,
    Variable,
    LightDark,
}

pub fn line_records_to_tokens(
    code: &str,
    records: &[u32],
    themes: &[TaggedTheme],
    css_variable_prefix: &str,
    max_line_length: Option<usize>,
    offset_base: usize,
) -> Vec<Vec<ThemedToken>>;
pub fn resolve_option_themes(
    choice: &ThemeChoice,
    default_color: &DefaultColor,
    css_variable_prefix: &str,
) -> Result<Vec<TaggedTheme>, HighlightsError>;
pub fn standard_types() -> Vec<u8>;
pub fn theme_meta(themes: &[TaggedTheme], css_variable_prefix: &str) -> ThemeMeta;
```

## pierre_diffs::js_collections

```rust
#[derive(Debug)]
pub struct InsertionMap<K, V> { /* private fields */ }
impl<K: Clone + Eq + Hash, V: Clone> InsertionMap<K, V> {
    pub fn next_entry(&self, cursor: &mut usize) -> Option<(K, V)>;
    pub fn entries(&self) -> Vec<(K, V)>;
}
impl<K: Clone + Eq + Hash, V> InsertionMap<K, V> {
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn contains_key(&self, key: &K) -> bool;
    pub fn get(&self, key: &K) -> Option<&V>;
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V>;
    pub fn insert(&mut self, key: K, value: V);
    pub fn remove(&mut self, key: &K) -> bool;
    pub fn clear(&mut self);
    pub fn compact(&mut self);
}
impl<K, V> Default for InsertionMap<K, V>;

pub struct PtrEq<Callback: ?Sized>(pub std::rc::Rc<Callback>);
impl<Callback: ?Sized> PtrEq<Callback> {
    pub fn new(callback: std::rc::Rc<Callback>) -> Self;
}
impl<Callback: ?Sized> Clone for PtrEq<Callback>;
impl<Callback: ?Sized> PartialEq for PtrEq<Callback>;
impl<Callback: ?Sized> std::fmt::Debug for PtrEq<Callback>;
impl<Callback: ?Sized> std::ops::Deref for PtrEq<Callback>;
```

## pierre_diffs::js_text

```rust
pub fn contains_whitespace(text: &str) -> bool;
pub fn is_line_terminator(ch: char) -> bool;
pub fn is_whitespace(ch: char) -> bool;
pub fn parse_int(text: &str) -> Option<i64>;
pub fn trim(text: &str) -> &str;
pub fn trim_end(text: &str) -> &str;
pub fn trim_start(text: &str) -> &str;
```

## pierre_diffs::managers::interaction_manager

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GetHoveredLineResult {
    pub line_number: i64,
    pub side: Option<AnnotationSide>,
}

pub type GetLineIndexUtility = Rc<
    dyn Fn(usize, Option<SelectionSide>) -> Option<(i64, i64)>,
>;

#[derive(Debug, Clone, PartialEq)]
pub enum HitTest<Element> {
    Unavailable,
    NoElement,
    Element(Element),
}

pub type HunkExpandCallback = Rc<dyn Fn(i64, ExpansionDirections, Option<f64>)>;

pub trait InteractionHost: AnimationFrames + Sized + 'static {
    fn document(&self) -> &Document;
    fn element_from_point(&self, x: f64, y: f64) -> HitTest<NodeKey>;
    fn add_pre_listeners(&self, pre: NodeKey);
    fn remove_pre_listeners(&self, pre: NodeKey);
    fn add_document_listeners(&self);
    fn remove_document_listeners(&self);
}

pub struct InteractionManager<Host: InteractionHost> { /* private fields */ }
impl<Host: InteractionHost> InteractionManager<Host> {
    pub fn new(
        host: Rc<Host>,
        render_queue: UniversalRenderingManager<Host>,
        mode: InteractionManagerMode,
        options: InteractionManagerOptions<NodeKey>,
    ) -> Rc<Self>;
    pub fn options(&self) -> Rc<InteractionManagerOptions<NodeKey>>;
    pub fn set_options(&self, options: InteractionManagerOptions<NodeKey>);
    pub fn clean_up(&self);
    pub fn setup(&self, pre: &NodeKey);
    pub fn set_selection_dirty(&self);
    pub fn is_selection_dirty(&self) -> bool;
    pub fn set_selection(
        &self,
        range: Option<SelectedLineRange>,
        options: SelectionWriteOptions,
    );
    pub fn get_selection(&self) -> Option<SelectedLineRange>;
    pub fn get_hovered_line(&self) -> Option<GetHoveredLineResult>;
    pub fn handle_pointer_click(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_pointer_move(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_pointer_leave(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_pointer_down(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_document_pointer_move(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_document_pointer_up(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
    pub fn handle_document_pointer_cancel(
        &self,
        event: &PointerEventData<NodeKey>,
    ) -> PointerResponse;
}

pub struct InteractionManagerBaseOptions<Element> {
    pub line_hover_highlight: Option<LineHoverHighlight>,
    pub enable_gutter_utility: Option<bool>,
    pub on_gutter_utility_click: Option<Rc<dyn Fn(SelectedLineRange)>>,
    pub on_line_click: Option<LineCallback<Element>>,
    pub on_line_number_click: Option<LineCallback<Element>>,
    pub on_line_enter: Option<LineCallback<Element>>,
    pub on_line_leave: Option<LineCallback<Element>>,
    pub enable_line_selection: Option<bool>,
    pub controlled_selection: Option<bool>,
    pub on_line_selected: Option<SelectionCallback>,
    pub on_line_selection_start: Option<SelectionCallback>,
    pub on_line_selection_change: Option<SelectionCallback>,
    pub on_line_selection_end: Option<SelectionCallback>,
    pub get_line_index: Option<GetLineIndexUtility>,
}
impl<Element> Clone for InteractionManagerBaseOptions<Element>;
impl<Element> Default for InteractionManagerBaseOptions<Element>;
impl<Element> PartialEq for InteractionManagerBaseOptions<Element>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InteractionManagerMode {
    File,
    Diff,
}

pub struct InteractionManagerOptions<Element> {
    pub base: InteractionManagerBaseOptions<Element>,
    pub uses_custom_gutter_utility: Option<bool>,
    pub on_hunk_expand: Option<HunkExpandCallback>,
}
impl<Element> Default for InteractionManagerOptions<Element>;

pub struct InteractionPluckOptions<Element> {
    pub base: InteractionManagerBaseOptions<Element>,
    pub has_render_gutter_utility: bool,
}

pub type LineCallback<Element> = Rc<dyn Fn(&LineEventProps<Element>)>;

#[derive(Debug, Clone, PartialEq)]
pub struct LineEventBaseProps<Element> {
    pub kind: LineEventKind,
    pub line_element: Element,
    pub line_number: i64,
    pub number_column: bool,
    pub number_element: Element,
    pub annotation_side: Option<AnnotationSide>,
    pub line_type: Option<LineTypes>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineEventKind {
    Line,
    DiffLine,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LineEventProps<Element> {
    pub base: LineEventBaseProps<Element>,
    pub event: PointerEventData<Element>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
pub enum LineHoverHighlight {
    Disabled,
    Both,
    Number,
    Line,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PointerEventData<Element> {
    pub pointer_id: i32,
    pub pointer_type: PointerType,
    pub button: i16,
    pub shift_key: bool,
    pub client_x: f64,
    pub client_y: f64,
    pub target: Option<Element>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PointerResponse {
    pub prevent_default: bool,
    pub stop_propagation: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointerType {
    Mouse,
    Touch,
    Pen,
    Other,
}

pub type SelectionCallback = Rc<dyn Fn(Option<&SelectedLineRange>)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SelectionWriteOptions {
    pub notify: Option<bool>,
    pub active_line_side: Option<SelectionSide>,
    pub line_number_only: bool,
}

pub fn pluck_interaction_options<Element>(
    options: InteractionPluckOptions<Element>,
    on_hunk_expand: Option<HunkExpandCallback>,
    get_line_index: Option<GetLineIndexUtility>,
) -> InteractionManagerOptions<Element>;
```

## pierre_diffs::managers::resize_manager

```rust
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CodeWidth {
    Auto,
    Px(f64),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CurrentHeight {
    Auto,
    Px(f64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObservedAnnotationColumn<Element> {
    pub container: Element,
    pub child: Element,
    pub child_height: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObservedAnnotationNodes<Element> {
    pub column1: ObservedAnnotationColumn<Element>,
    pub column2: ObservedAnnotationColumn<Element>,
    pub current_height: CurrentHeight,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObservedGridNodes<Element> {
    pub code_element: Element,
    pub number_element: Option<Element>,
    pub code_width: CodeWidth,
    pub number_width: f64,
    pub apply_column_variables: bool,
}

pub struct ResizeManager<Host: ResizeManagerHost> { /* private fields */ }
impl<Host: ResizeManagerHost> ResizeManager<Host> {
    pub fn new(host: Rc<Host>, hub: Rc<ResizeObserverHub<Host>>) -> Rc<Self>;
    pub fn setup(&self, pre: &NodeKey, options: ResizeManagerSetupOptions);
    pub fn clean_up(&self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
pub enum ResizeManagerColumnVariableMode {
    Apply,
    Measure,
}

pub trait ResizeManagerHost: 'static {
    fn document(&self) -> &Document;
    fn bounding_height(&self, element: NodeKey) -> f64;
    fn is_connected(&self, element: NodeKey) -> bool;
    fn create_resize_observer(&self);
    fn observe(&self, element: NodeKey);
    fn unobserve(&self, element: NodeKey);
    fn disconnect_resize_observer(&self);
    fn report(&self, message: &str, detail: Option<&str>);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResizeManagerSetupOptions {
    pub disable_annotations: bool,
    pub column_variables: ResizeManagerColumnVariableMode,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResizeObserverEntry<Element> {
    pub target: Element,
    pub border_box_block_size: f64,
    pub content_box_inline_size: f64,
}

pub struct ResizeObserverHub<Host: ResizeManagerHost> { /* private fields */ }
impl<Host: ResizeManagerHost> ResizeObserverHub<Host> {
    pub fn new(host: Rc<Host>) -> Rc<Self>;
    pub fn handle_shared_resize_entries(
        &self,
        entries: &[ResizeObserverEntry<NodeKey>],
    );
}
```

## pierre_diffs::managers::scroll_sync_manager

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrollSide {
    Deletions,
    Additions,
}

pub trait ScrollSyncHost: 'static {
    fn document(&self) -> &Document;
    fn add_scroll_listener(&self, element: NodeKey, side: ScrollSide);
    fn remove_scroll_listener(&self, element: NodeKey, side: ScrollSide);
    fn scroll_left(&self, element: NodeKey) -> f64;
    fn scroll_to_left(&self, element: NodeKey, left: Option<f64>);
    fn set_timeout(&self, callback: Box<dyn FnOnce()>, milliseconds: u32) -> TimeoutId;
    fn clear_timeout(&self, timeout_id: TimeoutId);
}

pub struct ScrollSyncManager<Host: ScrollSyncHost> { /* private fields */ }
impl<Host: ScrollSyncHost> ScrollSyncManager<Host> {
    pub fn new(host: Rc<Host>) -> Rc<Self>;
    pub fn is_deletions_scrolling(&self) -> bool;
    pub fn is_additions_scrolling(&self) -> bool;
    pub fn clean_up(&self);
    pub fn setup(
        &self,
        pre: &NodeKey,
        code_deletions: Option<NodeKey>,
        code_additions: Option<NodeKey>,
    );
    pub fn handle_deletions_scroll(&self);
    pub fn handle_additions_scroll(&self);
}

pub type TimeoutId = i64;
```

## pierre_diffs::managers::universal_rendering_manager

```rust
pub trait AnimationFrames {
    fn request_animation_frame(&self, callback: Box<dyn FnOnce(f64)>) -> FrameId;
    fn cancel_animation_frame(&self, frame_id: FrameId);
}

pub type FrameId = u32;

pub type RenderCallback = Rc<dyn Fn(f64)>;

pub struct UniversalRenderingManager<Frames: AnimationFrames> { /* private fields */ }
impl<Frames: AnimationFrames + 'static> UniversalRenderingManager<Frames> {
    pub fn new(frames: Rc<Frames>) -> Self;
    pub fn queue_render(&self, callback: &RenderCallback);
    pub fn dequeue_render(&self, callback: &RenderCallback);
    pub fn clear_render_queue(&self);
}
impl<Frames: AnimationFrames> Clone for UniversalRenderingManager<Frames>;
```

## pierre_diffs::renderers::diff_hunks_renderer

```rust
pub type AnnotationSlotName<LAnnotation> = Box<
    dyn Fn(&DiffLineAnnotation<LAnnotation>) -> String,
>;

#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultHooks;
impl DiffHunksRendererHooks for DefaultHooks;

pub struct DiffHunksRenderer<LAnnotation> {
    pub options: DiffHunksRendererOptions,
    /* private fields */
}
impl<LAnnotation> DiffHunksRenderer<LAnnotation> {
    pub fn new(options: DiffHunksRendererOptions) -> Self;
    pub fn with_hooks(
        options: DiffHunksRendererOptions,
        annotation_slot_name: AnnotationSlotName<LAnnotation>,
        hooks: Box<dyn DiffHunksRendererHooks>,
    ) -> Self;
    pub fn recycle(&mut self);
    pub fn clean_up(&mut self);
    pub fn set_options(&mut self, options: DiffHunksRendererOptions);
    pub fn expand_hunk(
        &mut self,
        index: usize,
        direction: ExpansionDirections,
        expansion_line_count: Option<usize>,
    );
    pub fn get_expanded_hunk(&self, hunk_index: usize) -> HunkExpansionRegion;
    pub fn get_expanded_hunks_map(&self) -> &HashMap<usize, HunkExpansionRegion>;
    pub fn set_line_annotations(
        &mut self,
        line_annotations: Vec<DiffLineAnnotation<LAnnotation>>,
    );
    pub fn options_with_defaults(&self) -> DiffHunksRendererOptionsWithDefaults;
    pub fn render_diff(
        &self,
        highlighter: &dyn DiffsHighlighter,
        diff: &FileDiffMetadata,
        render_range: &RenderRange,
    ) -> HunksRenderResult;
    pub fn create_pre_element(
        &self,
        split: bool,
        total_lines: usize,
        custom_properties: Option<CustomPreProperties>,
    ) -> Element;
    pub fn render_code_ast(
        &self,
        column: CodeColumnType,
        result: &HunksRenderResult,
    ) -> Option<Vec<ElementContent>>;
    pub fn render_full_ast(
        &self,
        result: &HunksRenderResult,
        mut children: Vec<ElementContent>,
    ) -> Element;
    pub fn process_diff_result(
        &self,
        file_diff: &FileDiffMetadata,
        render_range: &RenderRange,
        themed: ThemedDiffResult,
    ) -> HunksRenderResult;
}

pub trait DiffHunksRendererHooks {
    fn unified_line_decoration(
        &self,
        props: &UnifiedLineDecorationProps,
    ) -> LineDecoration { .. }
    fn split_line_decoration(&self, props: &SplitLineDecorationProps) -> LineDecoration { .. }
    fn create_annotation_element(&self, span: &AnnotationSpan) -> Element { .. }
    fn unified_injected_rows_for_line(
        &self,
        _context: &RenderedLineContext,
    ) -> Option<UnifiedInjectedRowPlacement> { .. }
    fn split_injected_rows_for_line(
        &self,
        _context: &RenderedLineContext,
    ) -> Option<SplitInjectedRowPlacement> { .. }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiffHunksRendererOptions {
    pub base: BaseDiffOptions,
    pub header_render_mode: Option<FileHeaderRenderMode>,
    pub has_diff_file_loader: bool,
}
impl Default for DiffHunksRendererOptions;

#[derive(Debug, Clone, PartialEq)]
pub struct DiffHunksRendererOptionsWithDefaults {
    pub base: BaseDiffOptionsWithDefaults,
    pub header_render_mode: FileHeaderRenderMode,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HunksRenderResult {
    pub unified_gutter_ast: Option<Vec<ElementContent>>,
    pub unified_content_ast: Option<Vec<ElementContent>>,
    pub deletions_gutter_ast: Option<Vec<ElementContent>>,
    pub deletions_content_ast: Option<Vec<ElementContent>>,
    pub additions_gutter_ast: Option<Vec<ElementContent>>,
    pub additions_content_ast: Option<Vec<ElementContent>>,
    pub hunk_data: Vec<HunkData>,
    pub css: String,
    pub pre_node: Element,
    pub header_element: Option<Element>,
    pub total_lines: usize,
    pub theme_styles: String,
    pub base_theme_type: Option<BaseThemeType>,
    pub row_count: usize,
    pub buffer_before: f64,
    pub buffer_after: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InjectedRow {
    pub content: Element,
    pub gutter: Element,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LineDecoration {
    pub gutter_line_type: LineTypes,
    pub gutter_properties: Option<Properties>,
    pub content_properties: Option<Properties>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenderedLineContext {
    pub row_type: DiffLineType,
    pub hunk_index: usize,
    pub line_index: usize,
    pub unified_line_index: usize,
    pub split_line_index: usize,
    pub deletion_line: Option<DiffLineMetadata>,
    pub addition_line: Option<DiffLineMetadata>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SplitInjectedRow {
    pub deletion: Option<InjectedRow>,
    pub addition: Option<InjectedRow>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SplitInjectedRowPlacement {
    pub before: Option<Vec<SplitInjectedRow>>,
    pub after: Option<Vec<SplitInjectedRow>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitLineDecorationProps {
    pub side: AnnotationSide,
    pub row_type: DiffLineType,
    pub line_index: Option<usize>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UnifiedInjectedRowPlacement {
    pub before: Option<Vec<InjectedRow>>,
    pub after: Option<Vec<InjectedRow>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnifiedLineDecorationProps {
    pub row_type: DiffLineType,
    pub line_type: LineTypes,
    pub addition_line_index: Option<usize>,
    pub deletion_line_index: Option<usize>,
}
```

## pierre_diffs::scanners

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilenameHeaderMatch<'text> {
    pub length: usize,
    pub marker: &'text str,
    pub name: &'text str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HunkHeaderMatch<'text> {
    pub index: usize,
    pub length: usize,
    pub old_start: &'text str,
    pub old_count: Option<&'text str>,
    pub new_start: &'text str,
    pub new_count: Option<&'text str>,
    pub context: Option<&'text str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexLineMatch<'text> {
    pub old_id: &'text str,
    pub new_id: &'text str,
    pub mode: Option<&'text str>,
}

pub fn has_git_diff_file_break(text: &str) -> bool;
pub fn is_merge_conflict_base_marker(line: &str) -> bool;
pub fn is_merge_conflict_end_marker(line: &str) -> bool;
pub fn is_merge_conflict_separator_marker(line: &str) -> bool;
pub fn is_merge_conflict_start_marker(line: &str) -> bool;
pub fn match_filename_header(text: &str) -> Option<FilenameHeaderMatch<'_>>;
pub fn match_git_diff_header_filenames(line: &str) -> Option<(&str, &str)>;
pub fn match_hunk_header(text: &str) -> Option<HunkHeaderMatch<'_>>;
pub fn match_index_line(text: &str) -> Option<IndexLineMatch<'_>>;
pub fn split_commit_metadata(text: &str) -> Vec<&str>;
pub fn split_file_context_blobs(text: &str) -> Vec<&str>;
pub fn split_git_diff_files(text: &str) -> Vec<&str>;
pub fn split_unified_diff_files(text: &str) -> Vec<&str>;
pub fn split_with_newlines(text: &str) -> Vec<&str>;
```

## pierre_diffs::sprite

```rust
pub const SVG_SPRITE_SHEET: &str = r####"<svg data-icon-sprite aria-hidden="true" width="0" height="0">
  <symbol id="diffs-icon-arrow-right-short" viewBox="0 0 16 16">
    <path d="M8.47 4.22a.75.75 0 0 0 0 1.06l1.97 1.97H3.75a.75.75 0 0 0 0 1.5h6.69l-1.97 1.97a.75.75 0 1 0 1.06 1.06l3.25-3.25a.75.75 0 0 0 0-1.06L9.53 4.22a.75.75 0 0 0-1.06 0"/>
  </symbol>
  <symbol id="diffs-icon-brand-github" viewBox="0 0 16 16">
    <path d="M8 0c4.42 0 8 3.58 8 8a8.01 8.01 0 0 1-5.45 7.59c-.4.08-.55-.17-.55-.38 0-.27.01-1.13.01-2.2 0-.75-.25-1.23-.54-1.48 1.78-.2 3.65-.88 3.65-3.95 0-.88-.31-1.59-.82-2.15.08-.2.36-1.02-.08-2.12 0 0-.67-.22-2.2.82-.64-.18-1.32-.27-2-.27s-1.36.09-2 .27c-1.53-1.03-2.2-.82-2.2-.82-.44 1.1-.16 1.92-.08 2.12-.51.56-.82 1.28-.82 2.15 0 3.06 1.86 3.75 3.64 3.95-.23.2-.44.55-.51 1.07-.46.21-1.61.55-2.33-.66-.15-.24-.6-.83-1.23-.82-.67.01-.27.38.01.53.34.19.73.9.82 1.13.16.45.68 1.31 2.69.94 0 .67.01 1.3.01 1.49 0 .21-.15.45-.55.38A7.995 7.995 0 0 1 0 8c0-4.42 3.58-8 8-8"/>
  </symbol>
  <symbol id="diffs-icon-chevron" viewBox="0 0 16 16">
    <path d="M1.47 4.47a.75.75 0 0 1 1.06 0L8 9.94l5.47-5.47a.75.75 0 1 1 1.06 1.06l-6 6a.75.75 0 0 1-1.06 0l-6-6a.75.75 0 0 1 0-1.06"/>
  </symbol>
  <symbol id="diffs-icon-chevrons-narrow" viewBox="0 0 10 16">
    <path d="M4.47 2.22a.75.75 0 0 1 1.06 0l3.25 3.25a.75.75 0 0 1-1.06 1.06L5 3.81 2.28 6.53a.75.75 0 0 1-1.06-1.06zM1.22 9.47a.75.75 0 0 1 1.06 0L5 12.19l2.72-2.72a.75.75 0 0 1 1.06 1.06l-3.25 3.25a.75.75 0 0 1-1.06 0l-3.25-3.25a.75.75 0 0 1 0-1.06"/>
  </symbol>
  <symbol id="diffs-icon-diff-split" viewBox="0 0 16 16">
    <path d="M14 0H8.5v16H14a2 2 0 0 0 2-2V2a2 2 0 0 0-2-2m-1.5 6.5v1h1a.5.5 0 0 1 0 1h-1v1a.5.5 0 0 1-1 0v-1h-1a.5.5 0 0 1 0-1h1v-1a.5.5 0 0 1 1 0"/><path d="M2 0a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h5.5V0zm.5 7.5h3a.5.5 0 0 1 0 1h-3a.5.5 0 0 1 0-1" opacity=".3"/>
  </symbol>
  <symbol id="diffs-icon-diff-unified" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M16 14a2 2 0 0 1-2 2H2a2 2 0 0 1-2-2V8.5h16zm-8-4a.5.5 0 0 0-.5.5v1h-1a.5.5 0 0 0 0 1h1v1a.5.5 0 0 0 1 0v-1h1a.5.5 0 0 0 0-1h-1v-1A.5.5 0 0 0 8 10" clip-rule="evenodd"/><path fill-rule="evenodd" d="M14 0a2 2 0 0 1 2 2v5.5H0V2a2 2 0 0 1 2-2zM6.5 3.5a.5.5 0 0 0 0 1h3a.5.5 0 0 0 0-1z" clip-rule="evenodd" opacity=".4"/>
  </symbol>
  <symbol id="diffs-icon-expand" viewBox="0 0 16 16">
    <path d="M3.47 5.47a.75.75 0 0 1 1.06 0L8 8.94l3.47-3.47a.75.75 0 1 1 1.06 1.06l-4 4a.75.75 0 0 1-1.06 0l-4-4a.75.75 0 0 1 0-1.06"/>
  </symbol>
  <symbol id="diffs-icon-expand-all" viewBox="0 0 16 16">
    <path d="M11.47 9.47a.75.75 0 1 1 1.06 1.06l-4 4a.75.75 0 0 1-1.06 0l-4-4a.75.75 0 1 1 1.06-1.06L8 12.94zM7.526 1.418a.75.75 0 0 1 1.004.052l4 4a.75.75 0 1 1-1.06 1.06L8 3.06 4.53 6.53a.75.75 0 1 1-1.06-1.06l4-4z"/>
  </symbol>
  <symbol id="diffs-icon-eye-slash" viewBox="0 0 16 16">
    <path d="m13.47 1.47-12 12 1.06 1.06 12-12zM8 14c-.92 0-1.802-.208-2.624-.547l1.173-1.174c.476.142.963.221 1.451.221 1.66 0 3.307-.949 4.626-2.196a10.4 10.4 0 0 0 1.494-1.751A5 5 0 0 0 14.443 8a5 5 0 0 0-.323-.553 10 10 0 0 0-1.238-1.5l1.061-1.062C15.222 6.173 16 7.511 16 8c0 1.05-3.582 6-8 6"/><path d="M8 11q-.084 0-.167-.005l3.162-3.162q.006.083.005.167a3 3 0 0 1-3 3M5.005 8.167l3.162-3.162a3 3 0 0 0-3.162 3.162"/><path d="M8 3.5c.485 0 .97.081 1.445.227l1.168-1.169C9.794 2.212 8.915 2 8 2 3.582 2 0 6.8 0 8c0 .555.766 1.88 2.027 3.144l1.06-1.06a9.5 9.5 0 0 1-1.203-1.461 4.3 4.3 0 0 1-.345-.617L1.536 8l.003-.006c.064-.149.176-.359.345-.617a9.8 9.8 0 0 1 1.482-1.73C4.675 4.427 6.326 3.5 8 3.5"/>
  </symbol>
  <symbol id="diffs-icon-file-code" viewBox="0 0 16 16">
    <path d="M10.75 0c.199 0 .39.08.53.22l3.5 3.5c.14.14.22.331.22.53v9A2.75 2.75 0 0 1 12.25 16h-8.5A2.75 2.75 0 0 1 1 13.25V2.75A2.75 2.75 0 0 1 3.75 0zm-7 1.5c-.69 0-1.25.56-1.25 1.25v10.5c0 .69.56 1.25 1.25 1.25h8.5c.69 0 1.25-.56 1.25-1.25V5h-1.25A2.25 2.25 0 0 1 10 2.75V1.5z"/><path d="M7.248 6.19a.75.75 0 0 1 .063 1.058L5.753 9l1.558 1.752a.75.75 0 0 1-1.122.996l-2-2.25a.75.75 0 0 1 0-.996l2-2.25a.75.75 0 0 1 1.06-.063M8.69 7.248a.75.75 0 1 1 1.12-.996l2 2.25a.75.75 0 0 1 0 .996l-2 2.25a.75.75 0 1 1-1.12-.996L10.245 9z"/>
  </symbol>
  <symbol id="diffs-icon-plus" viewBox="0 0 16 16">
    <path d="M8 3a.75.75 0 0 1 .75.75v3.5h3.5a.75.75 0 0 1 0 1.5h-3.5v3.5a.75.75 0 0 1-1.5 0v-3.5h-3.5a.75.75 0 0 1 0-1.5h3.5v-3.5A.75.75 0 0 1 8 3"/>
  </symbol>
  <symbol id="diffs-icon-symbol-added" viewBox="0 0 16 16">
    <path d="M8 4a.75.75 0 0 1 .75.75v2.5h2.5a.75.75 0 0 1 0 1.5h-2.5v2.5a.75.75 0 0 1-1.5 0v-2.5h-2.5a.75.75 0 0 1 0-1.5h2.5v-2.5A.75.75 0 0 1 8 4"/><path d="M1.788 4.296c.196-.88.478-1.381.802-1.706s.826-.606 1.706-.802C5.194 1.588 6.387 1.5 8 1.5s2.806.088 3.704.288c.88.196 1.381.478 1.706.802s.607.826.802 1.706c.2.898.288 2.091.288 3.704s-.088 2.806-.288 3.704c-.195.88-.478 1.381-.802 1.706s-.826.607-1.706.802c-.898.2-2.091.288-3.704.288s-2.806-.088-3.704-.288c-.88-.195-1.381-.478-1.706-.802s-.606-.826-.802-1.706C1.588 10.806 1.5 9.613 1.5 8s.088-2.806.288-3.704M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8"/>
  </symbol>
  <symbol id="diffs-icon-symbol-added-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M8 4a.75.75 0 0 1 .75.75v2.5h2.5a.75.75 0 0 1 0 1.5h-2.5v2.5a.75.75 0 0 1-1.5 0v-2.5h-2.5a.75.75 0 0 1 0-1.5h2.5v-2.5A.75.75 0 0 1 8 4"/>
  </symbol>
  <symbol id="diffs-icon-symbol-added-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8m0 4a.75.75 0 0 0-.75.75v2.5h-2.5a.75.75 0 0 0 0 1.5h2.5v2.5a.75.75 0 0 0 1.5 0v-2.5h2.5a.75.75 0 0 0 0-1.5h-2.5v-2.5A.75.75 0 0 0 8 4" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-deleted" viewBox="0 0 16 16">
    <path d="M4 8a.75.75 0 0 1 .75-.75h6.5a.75.75 0 0 1 0 1.5h-6.5A.75.75 0 0 1 4 8"/><path d="M1.788 4.296c.196-.88.478-1.381.802-1.706s.826-.606 1.706-.802C5.194 1.588 6.387 1.5 8 1.5s2.806.088 3.704.288c.88.196 1.381.478 1.706.802s.607.826.802 1.706c.2.898.288 2.091.288 3.704s-.088 2.806-.288 3.704c-.195.88-.478 1.381-.802 1.706s-.826.607-1.706.802c-.898.2-2.091.288-3.704.288s-2.806-.088-3.704-.288c-.88-.195-1.381-.478-1.706-.802s-.606-.826-.802-1.706C1.588 10.806 1.5 9.613 1.5 8s.088-2.806.288-3.704M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8"/>
  </symbol>
  <symbol id="diffs-icon-symbol-deleted-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M4 8a.75.75 0 0 1 .75-.75h6.5a.75.75 0 0 1 0 1.5h-6.5A.75.75 0 0 1 4 8"/>
  </symbol>
  <symbol id="diffs-icon-symbol-deleted-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8M4.75 7.25a.75.75 0 0 0 0 1.5h6.5a.75.75 0 0 0 0-1.5z" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-diffstat" viewBox="0 0 16 16">
    <path d="M1.788 4.296c.196-.88.478-1.381.802-1.706s.826-.606 1.706-.802C5.194 1.588 6.387 1.5 8 1.5s2.806.088 3.704.288c.88.196 1.381.478 1.706.802s.607.826.802 1.706c.2.898.288 2.091.288 3.704s-.088 2.806-.288 3.704c-.195.88-.478 1.381-.802 1.706s-.826.607-1.706.802c-.898.2-2.091.288-3.704.288s-2.806-.088-3.704-.288c-.88-.195-1.381-.478-1.706-.802s-.606-.826-.802-1.706C1.588 10.806 1.5 9.613 1.5 8s.088-2.806.288-3.704M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8"/><path d="M8.75 4.296a.75.75 0 0 0-1.5 0V6.25h-2a.75.75 0 0 0 0 1.5h2v1.5h1.5v-1.5h2a.75.75 0 0 0 0-1.5h-2zM5.25 10a.75.75 0 0 0 0 1.5h5.5a.75.75 0 0 0 0-1.5z"/>
  </symbol>
  <symbol id="diffs-icon-symbol-diffstat-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M8.75 4.296a.75.75 0 0 0-1.5 0V6.25h-2a.75.75 0 0 0 0 1.5h2v1.5h1.5v-1.5h2a.75.75 0 0 0 0-1.5h-2zM5.25 10a.75.75 0 0 0 0 1.5h5.5a.75.75 0 0 0 0-1.5z"/>
  </symbol>
  <symbol id="diffs-icon-symbol-diffstat-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8M5.25 10a.75.75 0 0 0 0 1.5h5.5a.75.75 0 0 0 0-1.5zM8 3.546a.75.75 0 0 0-.75.75V6.25h-2a.75.75 0 0 0 0 1.5h2v1.5h1.5v-1.5h2a.75.75 0 0 0 0-1.5h-2V4.296a.75.75 0 0 0-.75-.75" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-extracted" viewBox="0 0 16 16">
    <path d="M8.25 4.25a.75.75 0 0 1 0 1.5H6.81l3.302 3.302a1.5 1.5 0 1 1-1.06 1.06L5.75 6.811V8.25a.75.75 0 0 1-1.5 0V5A.75.75 0 0 1 5 4.25z"/><path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8m0 1.5c-1.613 0-2.807.089-3.704.288-.88.196-1.382.477-1.706.802-.325.324-.606.826-.802 1.706C1.588 5.193 1.5 6.387 1.5 8s.089 2.807.288 3.704c.196.88.477 1.382.802 1.706.324.325.826.606 1.706.802.897.2 2.091.288 3.704.288s2.807-.089 3.704-.288c.88-.196 1.382-.477 1.706-.802.325-.324.606-.826.802-1.706.2-.897.288-2.091.288-3.704s-.089-2.807-.288-3.704c-.196-.88-.477-1.382-.802-1.706-.324-.325-.826-.606-1.706-.802C10.807 1.588 9.613 1.5 8 1.5" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-extracted-duo" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8" clip-rule="evenodd" opacity=".2"/><path d="M8.25 4.25a.75.75 0 0 1 0 1.5H6.81l3.302 3.302a1.5 1.5 0 1 1-1.06 1.06L5.75 6.811V8.25a.75.75 0 0 1-1.5 0V5A.75.75 0 0 1 5 4.25z"/>
  </symbol>
  <symbol id="diffs-icon-symbol-extracted-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8M5 4.25a.75.75 0 0 0-.75.75v3.25a.75.75 0 0 0 1.5 0V6.81l3.302 3.302a1.5 1.5 0 1 0 1.06-1.06L6.811 5.75H8.25a.75.75 0 0 0 0-1.5z" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-ignored" viewBox="0 0 16 16">
    <path d="M1.5 8c0 1.613.088 2.806.288 3.704.196.88.478 1.381.802 1.706s.826.607 1.706.802c.898.2 2.091.288 3.704.288s2.806-.088 3.704-.288c.88-.195 1.381-.478 1.706-.802s.607-.826.802-1.706c.2-.898.288-2.091.288-3.704s-.088-2.806-.288-3.704c-.195-.88-.478-1.381-.802-1.706s-.826-.606-1.706-.802C10.806 1.588 9.613 1.5 8 1.5s-2.806.088-3.704.288c-.88.196-1.381.478-1.706.802s-.606.826-.802 1.706C1.588 5.194 1.5 6.387 1.5 8M0 8c0-6.588 1.412-8 8-8s8 1.412 8 8-1.412 8-8 8-8-1.412-8-8m11.53-2.47a.75.75 0 0 0-1.06-1.06l-6 6a.75.75 0 1 0 1.06 1.06z"/>
  </symbol>
  <symbol id="diffs-icon-symbol-ignored-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M11.53 4.47a.75.75 0 0 1 0 1.06l-6 6a.75.75 0 0 1-1.06-1.06l6-6a.75.75 0 0 1 1.06 0"/>
  </symbol>
  <symbol id="diffs-icon-symbol-ignored-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8m3.53 4.47a.75.75 0 0 0-1.06 0l-6 6a.75.75 0 1 0 1.06 1.06l6-6a.75.75 0 0 0 0-1.06" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-inlined" viewBox="0 0 16 16">
    <path d="M7.75 11.75a.75.75 0 0 1 0-1.5h1.44L5.887 6.948a1.5 1.5 0 1 1 1.06-1.06l3.302 3.301V7.75a.75.75 0 0 1 1.5 0V11a.75.75 0 0 1-.75.75z"/><path fill-rule="evenodd" d="M8 16c-6.588 0-8-1.412-8-8s1.412-8 8-8 8 1.412 8 8-1.412 8-8 8m0-1.5c1.613 0 2.807-.089 3.704-.288.88-.196 1.382-.477 1.706-.802.325-.324.606-.826.802-1.706.2-.897.288-2.091.288-3.704s-.089-2.807-.288-3.704c-.196-.88-.477-1.382-.802-1.706-.324-.325-.826-.606-1.706-.802C10.807 1.588 9.613 1.5 8 1.5s-2.807.089-3.704.288c-.88.196-1.382.477-1.706.802-.325.324-.606.826-.802 1.706C1.588 5.193 1.5 6.387 1.5 8s.089 2.807.288 3.704c.196.88.477 1.382.802 1.706.324.325.826.606 1.706.802.897.2 2.091.288 3.704.288" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-inlined-duo" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 16c-6.588 0-8-1.412-8-8s1.412-8 8-8 8 1.412 8 8-1.412 8-8 8" clip-rule="evenodd" opacity=".2"/><path d="M7.75 11.75a.75.75 0 0 1 0-1.5h1.44L5.887 6.948a1.5 1.5 0 1 1 1.06-1.06l3.302 3.301V7.75a.75.75 0 0 1 1.5 0V11a.75.75 0 0 1-.75.75z"/>
  </symbol>
  <symbol id="diffs-icon-symbol-inlined-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8M5.5 4a1.5 1.5 0 1 0 .388 2.948l3.301 3.302H7.75a.75.75 0 0 0 0 1.5H11a.75.75 0 0 0 .75-.75V7.75a.75.75 0 0 0-1.5 0v1.44L6.948 5.887A1.5 1.5 0 0 0 5.5 4" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-modified" viewBox="0 0 16 16">
    <path d="M1.5 8c0 1.613.088 2.806.288 3.704.196.88.478 1.381.802 1.706s.826.607 1.706.802c.898.2 2.091.288 3.704.288s2.806-.088 3.704-.288c.88-.195 1.381-.478 1.706-.802s.607-.826.802-1.706c.2-.898.288-2.091.288-3.704s-.088-2.806-.288-3.704c-.195-.88-.478-1.381-.802-1.706s-.826-.606-1.706-.802C10.806 1.588 9.613 1.5 8 1.5s-2.806.088-3.704.288c-.88.196-1.381.478-1.706.802s-.606.826-.802 1.706C1.588 5.194 1.5 6.387 1.5 8M0 8c0-6.588 1.412-8 8-8s8 1.412 8 8-1.412 8-8 8-8-1.412-8-8m8 3a3 3 0 1 0 0-6 3 3 0 0 0 0 6"/>
  </symbol>
  <symbol id="diffs-icon-symbol-modified-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M11 8a3 3 0 1 1-6 0 3 3 0 0 1 6 0"/>
  </symbol>
  <symbol id="diffs-icon-symbol-modified-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8m0 5a3 3 0 1 0 0 6 3 3 0 0 0 0-6" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-moved" viewBox="0 0 16 16">
    <path d="M1.788 4.296c.196-.88.478-1.381.802-1.706s.826-.606 1.706-.802C5.194 1.588 6.387 1.5 8 1.5s2.806.088 3.704.288c.88.196 1.381.478 1.706.802s.607.826.802 1.706c.2.898.288 2.091.288 3.704s-.088 2.806-.288 3.704c-.195.88-.478 1.381-.802 1.706s-.826.607-1.706.802c-.898.2-2.091.288-3.704.288s-2.806-.088-3.704-.288c-.88-.195-1.381-.478-1.706-.802s-.606-.826-.802-1.706C1.588 10.806 1.5 9.613 1.5 8s.088-2.806.288-3.704M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8"/><path d="M8.495 4.695a.75.75 0 0 0-.05 1.06L10.486 8l-2.041 2.246a.75.75 0 0 0 1.11 1.008l2.5-2.75a.75.75 0 0 0 0-1.008l-2.5-2.75a.75.75 0 0 0-1.06-.051m-4 0a.75.75 0 0 0-.05 1.06l2.044 2.248-1.796 1.995a.75.75 0 0 0 1.114 1.004l2.25-2.5a.75.75 0 0 0-.002-1.007l-2.5-2.75a.75.75 0 0 0-1.06-.05"/>
  </symbol>
  <symbol id="diffs-icon-symbol-moved-duo" viewBox="0 0 16 16">
    <path d="M8 0C1.412 0 0 1.412 0 8s1.412 8 8 8 8-1.412 8-8-1.412-8-8-8" opacity=".2"/><path d="M8.496 4.695a.75.75 0 0 0-.051 1.06L10.486 8l-2.041 2.246a.75.75 0 0 0 1.11 1.008l2.5-2.75a.75.75 0 0 0 0-1.008l-2.5-2.75a.75.75 0 0 0-1.06-.051m-4 0a.75.75 0 0 0-.051 1.06L6.49 8.003 4.693 9.998a.75.75 0 0 0 1.114 1.004l2.25-2.5a.75.75 0 0 0-.002-1.007l-2.5-2.75a.75.75 0 0 0-1.06-.05"/>
  </symbol>
  <symbol id="diffs-icon-symbol-moved-fill" viewBox="0 0 16 16">
    <path fill-rule="evenodd" d="M8 0c6.588 0 8 1.412 8 8s-1.412 8-8 8-8-1.412-8-8 1.412-8 8-8m1.555 4.745a.75.75 0 0 0-1.11 1.01L10.486 8l-2.04 2.245a.75.75 0 0 0 1.109 1.01l2.5-2.75a.75.75 0 0 0 0-1.01zm-4 0a.75.75 0 0 0-1.11 1.01l2.043 2.248-1.796 1.995a.75.75 0 0 0 1.116 1.004l2.25-2.5a.75.75 0 0 0-.003-1.007z" clip-rule="evenodd"/>
  </symbol>
  <symbol id="diffs-icon-symbol-ref" viewBox="0 0 16 16">
    <path d="M1.5 8c0 1.613.088 2.806.288 3.704.196.88.478 1.381.802 1.706.286.286.71.54 1.41.73V1.86c-.7.19-1.124.444-1.41.73-.324.325-.606.826-.802 1.706C1.588 5.194 1.5 6.387 1.5 8m4 6.397c.697.07 1.522.103 2.5.103 1.613 0 2.806-.088 3.704-.288.88-.195 1.381-.478 1.706-.802s.607-.826.802-1.706c.2-.898.288-2.091.288-3.704s-.088-2.806-.288-3.704c-.195-.88-.478-1.381-.802-1.706s-.826-.606-1.706-.802C10.806 1.588 9.613 1.5 8 1.5c-.978 0-1.803.033-2.5.103zM0 8c0-6.588 1.412-8 8-8s8 1.412 8 8-1.412 8-8 8-8-1.412-8-8m7-2a1 1 0 0 1 1-1h3a1 1 0 0 1 1 1v1a1 1 0 0 1-1 1H8a1 1 0 0 1-1-1z"/>
  </symbol>
</svg>"####;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SvgSpriteName {
    ArrowRightShort,
    BrandGithub,
    Chevron,
    ChevronsNarrow,
    DiffSplit,
    DiffUnified,
    Expand,
    ExpandAll,
    EyeSlash,
    FileCode,
    Plus,
    SymbolAdded,
    SymbolAddedDuo,
    SymbolAddedFill,
    SymbolDeleted,
    SymbolDeletedDuo,
    SymbolDeletedFill,
    SymbolDiffstat,
    SymbolDiffstatDuo,
    SymbolDiffstatFill,
    SymbolExtracted,
    SymbolExtractedDuo,
    SymbolExtractedFill,
    SymbolIgnored,
    SymbolIgnoredDuo,
    SymbolIgnoredFill,
    SymbolInlined,
    SymbolInlinedDuo,
    SymbolInlinedFill,
    SymbolModified,
    SymbolModifiedDuo,
    SymbolModifiedFill,
    SymbolMoved,
    SymbolMovedDuo,
    SymbolMovedFill,
    SymbolRef,
}
impl SvgSpriteName {
    pub fn as_str(self) -> &'static str;
}

pub fn sprite_sheet_element() -> crate::hast::Element;
```

## pierre_diffs::types::conflict

```rust
pub type ConflictResolverTypes = MergeConflictResolution;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffAcceptRejectHunkConfig {
    pub hunk_type: DiffAcceptRejectHunkType,
    pub change_index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiffAcceptRejectHunkType {
    Accept,
    Reject,
    Both,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeConflictActionPayload {
    pub resolution: MergeConflictResolution,
    pub conflict: MergeConflictRegion,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeConflictMarkerRow {
    pub row_type: MergeConflictMarkerRowType,
    pub hunk_index: usize,
    pub content_index: usize,
    pub conflict_index: usize,
    pub line_text: String,
    pub line_index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MergeConflictMarkerRowType {
    MarkerStart,
    MarkerBase,
    MarkerSeparator,
    MarkerEnd,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeConflictRegion {
    pub conflict_index: usize,
    pub start_line_index: usize,
    pub start_line_number: usize,
    pub separator_line_index: usize,
    pub separator_line_number: usize,
    pub end_line_index: usize,
    pub end_line_number: usize,
    pub base_marker_line_index: Option<usize>,
    pub base_marker_line_number: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MergeConflictResolution {
    Current,
    Incoming,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessFileConflictData {
    pub hunk_index: usize,
    pub start_content_index: usize,
    pub end_content_index: usize,
    pub current_content_index: Option<usize>,
    pub base_content_index: Option<usize>,
    pub incoming_content_index: Option<usize>,
    pub end_marker_content_index: usize,
}
```

## pierre_diffs::types::layout

```rust
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CodeViewLayout {
    pub padding_top: f64,
    pub padding_bottom: f64,
    pub gap: f64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PendingCodeViewLayoutReset {
    pub metrics: Option<VirtualFileMetrics>,
    pub reset_file_layout_cache: bool,
    pub reset_diff_layout_cache: bool,
    pub include_estimated_diff_heights: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RenderRange {
    pub starting_line: f64,
    pub total_lines: f64,
    pub buffer_before: f64,
    pub buffer_after: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RenderWindow {
    pub top: f64,
    pub bottom: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SmoothScrollSettings {
    pub omega: f64,
    pub position_epsilon: f64,
    pub velocity_epsilon: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StickySpecs {
    pub top_offset: f64,
    pub height: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VirtualFileMetrics {
    pub hunk_line_count: usize,
    pub line_height: f64,
    pub diff_header_height: f64,
    pub hunk_separator_height: Option<f64>,
    pub spacing: f64,
    pub padding_top: Option<f64>,
    pub padding_bottom: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VirtualWindowSpecs {
    pub top: f64,
    pub bottom: f64,
}
```

## pierre_diffs::types::lines

```rust
pub type AnnotationLineMap<Metadata> = HashMap<
    usize,
    Option<Vec<DiffLineAnnotation<Metadata>>>,
>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnnotationSpan {
    pub hunk_index: i64,
    pub line_index: i64,
    pub annotations: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeColumnType {
    Unified,
    Additions,
    Deletions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpandedHunks<'regions> {
    All,
    Regions(Cow<'regions, HashMap<usize, HunkExpansionRegion>>),
}
impl ExpandedHunks<'static> {
    pub fn owned(regions: HashMap<usize, HunkExpansionRegion>) -> Self;
}
impl<'regions> ExpandedHunks<'regions> {
    pub fn borrowed(regions: &'regions HashMap<usize, HunkExpansionRegion>) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExpansionDirections {
    Up,
    Down,
    Both,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ForceDiffPlainTextOptions<'regions> {
    pub force_plain_text: bool,
    pub lazy_line_ast: Option<bool>,
    pub starting_line: Option<usize>,
    pub total_lines: Option<usize>,
    pub expanded_hunks: Option<ExpandedHunks<'regions>>,
    pub collapsed_context_threshold: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForceFilePlainTextOptions {
    pub force_plain_text: bool,
    pub lazy_line_ast: Option<bool>,
    pub starting_line: Option<usize>,
    pub total_lines: Option<usize>,
    pub lines: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapSpan {
    pub rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HunkData {
    pub slot_name: String,
    pub hunk_index: usize,
    pub lines: usize,
    pub line_count_known: bool,
    pub column_type: CodeColumnType,
    pub expandable: Option<HunkDataExpandable>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HunkDataExpandable {
    pub chunked: bool,
    pub up: bool,
    pub down: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HunkExpansionRegion {
    pub from_start: usize,
    pub from_end: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineIndex {
    Single(usize),
    Pair(usize, usize),
}
impl TryFrom<LineIndexRepr> for LineIndex;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineInfo {
    pub line_type: LineTypes,
    pub line_number: usize,
    pub alt_line_number: Option<usize>,
    pub line_index: LineIndex,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineSpans {
    Gap(GapSpan),
    Annotation(AnnotationSpan),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineTypes {
    ChangeDeletion,
    ChangeAddition,
    Context,
    ContextExpanded,
}
impl LineTypes {
    pub fn as_str(self) -> &'static str;
}
```

## pierre_diffs::types::options

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct AppliedThemeStyleCache {
    pub theme: ThemeOption,
    pub theme_styles: String,
    pub theme_type: ThemeTypes,
    pub base_theme_type: Option<BaseThemeType>,
    pub scrollbar_gutter: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct BaseCodeOptions {
    pub theme: Option<ThemeOption>,
    pub disable_line_numbers: Option<bool>,
    pub overflow: Option<Overflow>,
    pub theme_type: Option<ThemeTypes>,
    pub collapsed: Option<bool>,
    pub disable_file_header: Option<bool>,
    pub disable_virtualization_buffers: Option<bool>,
    pub sticky_header: Option<bool>,
    pub preferred_highlighter: Option<HighlighterTypes>,
    pub use_css_classes: Option<bool>,
    pub use_token_transformer: Option<bool>,
    pub tokenize_max_line_length: Option<usize>,
    pub tokenize_max_length: Option<usize>,
    pub unsafe_css: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct BaseDiffOptions {
    pub base: BaseCodeOptions,
    pub diff_style: Option<DiffStyle>,
    pub diff_indicators: Option<DiffIndicators>,
    pub disable_background: Option<bool>,
    pub hunk_separators: Option<HunkSeparators>,
    pub expand_unchanged: Option<bool>,
    pub collapsed_context_threshold: Option<usize>,
    pub line_diff_type: Option<LineDiffTypes>,
    pub max_line_diff_length: Option<usize>,
    pub expansion_line_count: Option<usize>,
    pub parse_diff_options: Option<ParseDiffOptions>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BaseDiffOptionsWithDefaults {
    pub theme: ThemeOption,
    pub disable_line_numbers: bool,
    pub overflow: Overflow,
    pub theme_type: ThemeTypes,
    pub collapsed: bool,
    pub disable_file_header: bool,
    pub disable_virtualization_buffers: bool,
    pub sticky_header: bool,
    pub use_css_classes: bool,
    pub use_token_transformer: bool,
    pub tokenize_max_line_length: usize,
    pub tokenize_max_length: usize,
    pub diff_style: DiffStyle,
    pub diff_indicators: DiffIndicators,
    pub disable_background: bool,
    pub hunk_separators: HunkSeparators,
    pub expand_unchanged: bool,
    pub collapsed_context_threshold: usize,
    pub line_diff_type: LineDiffTypes,
    pub max_line_diff_length: usize,
    pub expansion_line_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BaseThemeType {
    Light,
    Dark,
}

pub type CustomPreProperties = HashMap<String, Option<CustomPreProperty>>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CustomPreProperty {
    Text(String),
    Number(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiffIndicators {
    Classic,
    Bars,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiffStyle {
    Unified,
    Split,
}

pub type DiffsThemeNames = String;

pub type ExtensionFormatMap = HashMap<String, Option<SupportedLanguages>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileHeaderRenderMode {
    Default,
    Custom,
}

pub type HighlightedToken = (u32, String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HighlighterTypes {
    ShikiJs,
    ShikiWasm,
    Highlights,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HunkSeparators {
    Simple,
    Metadata,
    LineInfo,
    LineInfoBasic,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineDiffTypes {
    WordAlt,
    WordLine,
    Word,
    Char,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Overflow {
    Scroll,
    Wrap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PostRenderPhase {
    Mount,
    Update,
    Unmount,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PrePropertiesConfig {
    pub diff_indicators: DiffIndicators,
    pub disable_background: bool,
    pub disable_line_numbers: bool,
    pub overflow: Overflow,
    pub pre_type: PreType,
    pub split: bool,
    pub total_lines: usize,
    pub custom_properties: Option<CustomPreProperties>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PreType {
    Diff,
    File,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RenderDiffOptions {
    pub theme: ThemeOption,
    pub use_token_transformer: bool,
    pub tokenize_max_line_length: usize,
    pub line_diff_type: LineDiffTypes,
    pub max_line_diff_length: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RenderFileOptions {
    pub theme: ThemeOption,
    pub use_token_transformer: bool,
    pub tokenize_max_line_length: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThemeOption {
    Name(DiffsThemeNames),
    Themes(ThemesType),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThemeTypes {
    System,
    Light,
    Dark,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThemesType {
    pub dark: DiffsThemeNames,
    pub light: DiffsThemeNames,
}
```

## pierre_diffs::types::patch

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeContent {
    pub deletions: usize,
    pub deletion_line_index: i64,
    pub additions: usize,
    pub addition_line_index: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeTypes {
    Change,
    RenamePure,
    RenameChanged,
    New,
    Deleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextContent {
    pub lines: usize,
    pub addition_line_index: i64,
    pub deletion_line_index: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiffFileInput {
    Both { old_file: FileContents, new_file: FileContents },
    Added { new_file: FileContents },
    Deleted { old_file: FileContents },
}
impl DiffFileInput {
    pub fn files(&self) -> (Option<&FileContents>, Option<&FileContents>);
    pub fn into_render_props(
        self,
    ) -> (Option<Option<FileContents>>, Option<Option<FileContents>>);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileContents {
    pub name: String,
    pub contents: String,
    pub lang: Option<SupportedLanguages>,
    pub header: Option<String>,
    pub cache_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileDiffLoadedFiles {
    Changed { old_file: FileContents, new_file: FileContents },
    PureRenamed { new_file: FileContents },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDiffMetadata {
    pub name: String,
    pub prev_name: Option<String>,
    pub lang: Option<SupportedLanguages>,
    pub new_object_id: Option<String>,
    pub prev_object_id: Option<String>,
    pub mode: Option<String>,
    pub prev_mode: Option<String>,
    pub change_type: ChangeTypes,
    pub hunks: Vec<Hunk>,
    pub split_line_count: usize,
    pub unified_line_count: usize,
    pub is_partial: bool,
    pub deletion_lines: Vec<String>,
    pub addition_lines: Vec<String>,
    pub deletion_character_count: usize,
    pub addition_character_count: usize,
    pub edit_session_dirty: Option<bool>,
    pub cache_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hunk {
    pub collapsed_before: usize,
    pub addition_start: usize,
    pub addition_count: usize,
    pub addition_lines: usize,
    pub addition_line_index: i64,
    pub deletion_start: usize,
    pub deletion_count: usize,
    pub deletion_lines: usize,
    pub deletion_line_index: i64,
    pub hunk_content: Vec<HunkContent>,
    pub hunk_context: Option<String>,
    pub hunk_specs: Option<String>,
    pub split_line_start: usize,
    pub split_line_count: usize,
    pub unified_line_start: usize,
    pub unified_line_count: usize,
    pub no_eofcr_deletions: bool,
    pub no_eofcr_additions: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HunkContent {
    Context(ContextContent),
    Change(ChangeContent),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HunkLineType {
    Context,
    Expanded,
    Addition,
    Deletion,
    Metadata,
}

pub type MaybeDiffFileInput = Option<DiffFileInput>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParseDiffOptions {
    pub create_patch: PatchOptions,
    pub disable_line_matching: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsePatchOptions {
    pub disable_line_matching: Option<bool>,
    pub cache_key_prefix: Option<String>,
    pub throw_on_error: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedPatch {
    pub patch_metadata: Option<String>,
    pub files: Vec<FileDiffMetadata>,
}

pub type SupportedLanguages = String;

pub fn line_slot(line_index: i64) -> usize;
pub fn signed(count: usize) -> i64;
```

## pierre_diffs::types::view

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AnnotationSide {
    Deletions,
    Additions,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewDiffItem<Metadata> {
    pub id: String,
    pub file_diff: Rc<FileDiffMetadata>,
    pub annotations: Option<Rc<Vec<DiffLineAnnotation<Metadata>>>>,
    pub version: Option<usize>,
    pub collapsed: Option<bool>,
    pub edit: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewFileItem<Metadata> {
    pub id: String,
    pub file: FileContents,
    pub annotations: Option<Vec<LineAnnotation<Metadata>>>,
    pub version: Option<usize>,
    pub collapsed: Option<bool>,
    pub edit: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CodeViewItem<Metadata> {
    File(CodeViewFileItem<Metadata>),
    Diff(CodeViewDiffItem<Metadata>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewItemScrollTarget {
    pub id: String,
    pub align: Option<ScrollAlign>,
    pub offset: Option<f64>,
    pub behavior: Option<CodeViewScrollBehavior>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewLineScrollTarget {
    pub id: String,
    pub line_number: usize,
    pub side: Option<SelectionSide>,
    pub align: Option<ScrollAlign>,
    pub offset: Option<f64>,
    pub behavior: Option<CodeViewScrollBehavior>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewPositionScrollTarget {
    pub position: f64,
    pub behavior: Option<CodeViewScrollBehavior>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CodeViewRangeScrollTarget {
    pub id: String,
    pub range: SelectedLineRange,
    pub align: Option<ScrollAlign>,
    pub offset: Option<f64>,
    pub behavior: Option<CodeViewScrollBehavior>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodeViewScrollBehavior {
    Instant,
    Smooth,
    SmoothAuto,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CodeViewScrollTarget {
    Position(CodeViewPositionScrollTarget),
    Line(CodeViewLineScrollTarget),
    Range(CodeViewRangeScrollTarget),
    Item(CodeViewItemScrollTarget),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiffLineAnnotation<Metadata> {
    pub side: AnnotationSide,
    pub line_number: usize,
    pub metadata: Option<Metadata>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LineAnnotation<Metadata> {
    pub line_number: usize,
    pub metadata: Option<Metadata>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NumericScrollLineAnchor {
    pub line_number: usize,
    pub top: f64,
    pub side: Option<SelectionSide>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScrollAlign {
    Start,
    Center,
    End,
    Nearest,
}
impl From<PendingAlign> for ScrollAlign;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedLineRange {
    pub start: usize,
    pub side: Option<SelectionSide>,
    pub end: usize,
    pub end_side: Option<SelectionSide>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectionPoint {
    pub line_number: usize,
    pub side: Option<SelectionSide>,
}

pub type SelectionSide = AnnotationSide;
```

## pierre_diffs::utf16

```rust
pub fn byte_offset(text: &str, utf16_offset: usize) -> Option<usize>;
pub fn len(text: &str) -> usize;
pub fn utf16_offset(text: &str, byte_offset: usize) -> usize;
```

## pierre_diffs::utils::clean_last_newline

```rust
pub fn clean_last_newline(contents: &str) -> &str;
```

## pierre_diffs::utils::clone_file_diff_metadata

```rust
pub fn clone_file_diff_metadata(file_diff: &FileDiffMetadata) -> FileDiffMetadata;
pub fn clone_hunks(hunks: &[Hunk]) -> Vec<Hunk>;
```

## pierre_diffs::utils::compose_cache_key

```rust
pub fn compose_cache_key(scope: &str, segments: &[&str]) -> String;
```

## pierre_diffs::utils::compute_estimated_diff_heights

```rust
#[derive(Debug, Clone, Copy)]
pub struct ComputeEstimatedDiffHeightsOptions<'diff> {
    pub file_diff: &'diff FileDiffMetadata,
    pub metrics: &'diff VirtualFileMetrics,
    pub disable_file_header: bool,
    pub hunk_separators: HunkSeparators,
    pub expand_unchanged: bool,
    pub expanded_hunks: Option<&'diff ExpandedHunks<'diff>>,
    pub collapsed_context_threshold: usize,
    pub can_hydrate_partial_diff: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EstimatedDiffHeights {
    pub split_height: f64,
    pub unified_height: f64,
}

pub fn compute_estimated_diff_heights(
    options: ComputeEstimatedDiffHeightsOptions<'_>,
) -> EstimatedDiffHeights;
```

## pierre_diffs::utils::compute_file_offsets

```rust
pub fn compute_line_offsets(contents: &str) -> Vec<usize>;
pub fn count_line_breaks(contents: &str) -> usize;
pub fn lines_from_file_contents(contents: &str) -> Vec<&str>;
```

## pierre_diffs::utils::compute_virtual_file_metrics

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialVirtualFileMetrics {
    pub hunk_line_count: Option<usize>,
    pub line_height: Option<f64>,
    pub diff_header_height: Option<f64>,
    pub hunk_separator_height: Option<f64>,
    pub spacing: Option<f64>,
    pub padding_top: Option<f64>,
    pub padding_bottom: Option<f64>,
}
impl From<VirtualFileMetrics> for PartialVirtualFileMetrics;

pub fn compute_virtual_file_metrics(
    metrics: PartialVirtualFileMetrics,
) -> VirtualFileMetrics;
pub fn get_default_hunk_separator_height(separator_type: HunkSeparators) -> f64;
pub fn get_virtual_file_header_height(
    metrics: &VirtualFileMetrics,
    disable_file_header: bool,
) -> f64;
pub fn get_virtual_file_header_region(
    metrics: &VirtualFileMetrics,
    disable_file_header: bool,
) -> f64;
pub fn get_virtual_file_padding_bottom(metrics: &VirtualFileMetrics) -> f64;
pub fn get_virtual_file_padding_top(
    metrics: &VirtualFileMetrics,
    disable_file_header: bool,
) -> f64;
```

## pierre_diffs::utils::create_window_from_scroll_position

```rust
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowFromScrollPositionProps {
    pub scroll_top: f64,
    pub height: f64,
    pub scroll_height: f64,
    pub fit_perfectly: bool,
    pub fit_perfectly_overscroll: f64,
    pub overscroll_size: f64,
}
impl WindowFromScrollPositionProps {
    pub fn new(
        scroll_top: f64,
        height: f64,
        scroll_height: f64,
        overscroll_size: f64,
    ) -> Self;
}

pub fn create_window_from_scroll_position(
    props: WindowFromScrollPositionProps,
) -> VirtualWindowSpecs;
```

## pierre_diffs::utils::dom::create_annotation_wrapper_node

```rust
pub fn create_annotation_wrapper_node(slot: &str) -> Element;
```

## pierre_diffs::utils::dom::create_gutter_utility_content_node

```rust
pub fn create_gutter_utility_content_node() -> Element;
```

## pierre_diffs::utils::dom::create_unsafe_css_style_node

```rust
pub fn create_unsafe_css_style_node() -> Element;
```

## pierre_diffs::utils::dom::css_wrappers

```rust
pub fn patch_scrollbar_gutter_size(
    theme_css: &str,
    scrollbar_gutter: Option<f64>,
) -> String;
pub fn wrap_core_css(main_css: &str) -> String;
pub fn wrap_theme_css(
    theme_css: &str,
    theme_type: ThemeTypes,
    scrollbar_gutter: Option<f64>,
) -> String;
pub fn wrap_unsafe_css(unsafe_css: &str) -> String;
```

## pierre_diffs::utils::dom::get_or_create_code_node

```rust
#[derive(Debug, Clone, Default)]
pub struct CreateCodeNodeProps {
    pub code: Option<Element>,
    pub column_type: Option<CodeColumnType>,
    pub row_span: Option<usize>,
    pub container_size: bool,
}

pub fn get_or_create_code_node(props: CreateCodeNodeProps) -> Element;
```

## pierre_diffs::utils::dom::host_theme

```rust
pub fn create_host_theme_style_node() -> Element;
pub fn upsert_host_theme_style(
    current_node: Option<Element>,
    theme_css: &str,
) -> Option<Element>;
```

## pierre_diffs::utils::dom::is_gutter_utility_path

```rust
pub fn is_gutter_utility_path<Element>(
    path: &[Element],
    get_attribute: impl Fn(&Element, &str) -> Option<String>,
) -> bool;
```

## pierre_diffs::utils::dom::is_style_node

```rust
pub fn is_style_node(element: &Element) -> bool;
```

## pierre_diffs::utils::dom::platform

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlatformInfo {
    pub platform: Option<String>,
    pub user_agent_data_platform: Option<String>,
    pub user_agent: String,
    pub has_safari_push_notification: bool,
    pub max_touch_points: u32,
}

pub fn is_firefox(info: &PlatformInfo) -> bool;
pub fn is_linux(info: &PlatformInfo) -> bool;
pub fn is_mac_like(info: &PlatformInfo) -> bool;
pub fn is_safari(info: &PlatformInfo) -> bool;
```

## pierre_diffs::utils::dom::scrollbar_gutter

```rust
pub trait ScrollbarGutterHost {
    fn is_host_connected(&self) -> bool;
    fn measure_probe(&self, probe: &Element) -> f64;
}

pub fn create_measured_scrollbar_gutter_declaration(
    scrollbar_gutter: Option<f64>,
) -> String;
pub fn get_measured_scrollbar_gutter(host: &impl ScrollbarGutterHost) -> Option<f64>;
```

## pierre_diffs::utils::dom::set_wrapper_node_props

```rust
pub fn set_pre_node_properties(pre: &mut Element, config: &PrePropertiesConfig);
```

## pierre_diffs::utils::get_filetype_from_file_name

```rust
pub static EXTENSION_TO_FILE_FORMAT: &[(&str, &str)] = _;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CustomExtensions { /* private fields */ }
impl CustomExtensions {
    pub fn replace(&mut self, version: u32, map: &ExtensionFormatMap) -> bool;
    pub fn version(&self) -> u32;
    pub fn set(&mut self, key: &str, lang: &str) -> bool;
    pub fn to_map(&self) -> HashMap<String, SupportedLanguages>;
}

pub fn get_filetype_from_file_name(file_name: &str) -> SupportedLanguages;
pub fn get_filetype_with_custom(
    file_name: &str,
    custom: &CustomExtensions,
) -> SupportedLanguages;
```

## pierre_diffs::utils::get_hunk_side_boundaries

```rust
pub fn get_hunk_side_end_boundary(start: usize, count: usize) -> usize;
pub fn get_hunk_side_start_boundary(start: usize, count: usize) -> usize;
```

## pierre_diffs::utils::get_line_ending_type

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LineEndingType {
    Crlf,
    Cr,
    Lf,
    None,
}

pub fn get_line_ending_type(content: &str) -> LineEndingType;
```

## pierre_diffs::utils::get_singular_patch

```rust
pub fn get_singular_patch(patch: &str) -> Result<FileDiffMetadata, ParsePatchError>;
```

## pierre_diffs::utils::get_total_line_count_from_hunks

```rust
pub fn get_total_line_count_from_hunks(hunks: &[Hunk]) -> usize;
```

## pierre_diffs::utils::hydrate_partial_diff

```rust
pub fn hydrate_partial_diff_clone(
    file_diff: &FileDiffMetadata,
    files: &FileDiffLoadedFiles,
    parse_diff_options: &ParseDiffOptions,
) -> FileDiffMetadata;
pub fn hydrate_partial_diff_merge(
    target_file_diff: &mut FileDiffMetadata,
    files: &FileDiffLoadedFiles,
    parse_diff_options: &ParseDiffOptions,
);
```

## pierre_diffs::utils::iterate_over_diff

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiffLineCallbackProps<'diff> {
    pub hunk_index: usize,
    pub hunk: Option<&'diff Hunk>,
    pub collapsed_before: usize,
    pub collapsed_after: usize,
    pub line_type: DiffLineType,
    pub deletion_line: Option<DiffLineMetadata>,
    pub addition_line: Option<DiffLineMetadata>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiffLineMetadata {
    pub unified_line_index: usize,
    pub split_line_index: usize,
    pub line_index: usize,
    pub line_number: usize,
    pub no_eofcr: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffLineType {
    Change,
    Context,
    ContextExpanded,
}

#[derive(Debug, Clone, Copy)]
pub struct IterateOverDiffProps<'diff> {
    pub diff: &'diff FileDiffMetadata,
    pub diff_style: IterationDiffStyle,
    pub starting_line: usize,
    pub total_lines: Option<usize>,
    pub expanded_hunks: Option<&'diff ExpandedHunks<'diff>>,
    pub collapsed_context_threshold: usize,
}
impl<'diff> IterateOverDiffProps<'diff> {
    pub fn new(diff: &'diff FileDiffMetadata, diff_style: IterationDiffStyle) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IterationDiffStyle {
    Unified,
    Split,
    Both,
}

pub fn iterate_over_diff<'diff>(
    props: IterateOverDiffProps<'diff>,
    callback: impl FnMut(DiffLineCallbackProps<'diff>) -> bool,
);
```

## pierre_diffs::utils::options::get_diff_file_input

```rust
pub fn get_diff_file_input(
    old_file: Option<Option<FileContents>>,
    new_file: Option<Option<FileContents>>,
    context: &str,
) -> Option<DiffFileInput>;
```

## pierre_diffs::utils::options::get_diff_hunks_renderer_options

```rust
pub fn get_diff_hunks_renderer_options<Element, Rendered, LAnnotation>(
    options: &FileDiffOptions<Element, Rendered, LAnnotation>,
) -> DiffHunksRendererOptions;
```

## pierre_diffs::utils::options::should_use_token_transformer

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShouldUseTokenTransformerProps {
    pub has_on_token_click: bool,
    pub has_on_token_enter: bool,
    pub has_on_token_leave: bool,
    pub use_token_transformer: Option<bool>,
}

pub fn should_use_token_transformer(
    options: Option<&ShouldUseTokenTransformerProps>,
) -> bool;
```

## pierre_diffs::utils::parse_diff_decorations

```rust
#[derive(Debug, Clone, Copy)]
pub struct CreateDiffSpanDecorationProps {
    pub line: usize,
    pub span_start: usize,
    pub span_length: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct PushOrJoinSpanProps<'item> {
    pub item: &'item ChangeObject,
    pub enable_join: bool,
    pub is_neutral: bool,
    pub is_last_item: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    pub highlighted: bool,
    pub text: String,
}

pub fn create_diff_span_decoration(
    props: CreateDiffSpanDecorationProps,
) -> DecorationItem;
pub fn push_or_join_span(spans: &mut Vec<Span>, props: PushOrJoinSpanProps<'_>);
```

## pierre_diffs::utils::parse_diff_from_file

```rust
pub fn parse_diff_from_file(
    input: &DiffFileInput,
    options: &ParseDiffOptions,
    throw_on_error: bool,
) -> Result<Parsed<FileDiffMetadata>, ParsePatchError>;
```

## pierre_diffs::utils::parse_line_type

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedLine {
    pub line: String,
    pub line_type: ParsedLineType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedLineType {
    Context,
    Metadata,
    Addition,
    Deletion,
}

pub fn parse_line_type(line: &str) -> Option<ParsedLine>;
```

## pierre_diffs::utils::parse_patch_files

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsePatchError {
    pub message: String,
}
impl std::error::Error for ParsePatchError;
impl std::fmt::Display for ParsePatchError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed<Value> {
    pub value: Value,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ProcessFileOptions<'files> {
    pub disable_line_matching: Option<bool>,
    pub cache_key: Option<String>,
    pub is_git_diff: Option<bool>,
    pub old_file: Option<&'files FileContents>,
    pub new_file: Option<&'files FileContents>,
    pub throw_on_error: Option<bool>,
}

pub fn parse_patch_files(
    data: &str,
    options: &ParsePatchOptions,
) -> Result<Parsed<Vec<ParsedPatch>>, ParsePatchError>;
pub fn process_file(
    file_diff_string: &str,
    options: ProcessFileOptions<'_>,
) -> Result<Parsed<Option<FileDiffMetadata>>, ParsePatchError>;
pub fn process_patch(
    data: &str,
    options: &ParsePatchOptions,
) -> Result<Parsed<ParsedPatch>, ParsePatchError>;
```

## pierre_diffs::utils::parse_quoted_diff_file_name

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotedDiffFileName {
    pub file_name: String,
    pub raw_length: usize,
}

pub fn parse_quoted_diff_file_name(input: &str) -> Option<QuotedDiffFileName>;
```

## pierre_diffs::utils::predicates::are_diff_line_annotations_equal

```rust
pub fn are_diff_line_annotations_equal<Metadata: PartialEq>(
    annotation_a: &DiffLineAnnotation<Metadata>,
    annotation_b: &DiffLineAnnotation<Metadata>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_diff_targets_equal

```rust
pub fn are_diff_targets_equal(
    diff_a: Option<&FileDiffMetadata>,
    diff_b: Option<&FileDiffMetadata>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_files_equal

```rust
pub fn are_files_equal(
    file_a: Option<&FileContents>,
    file_b: Option<&FileContents>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_hunk_data_equal

```rust
pub fn are_hunk_data_equal(hunk_a: &HunkData, hunk_b: &HunkData) -> bool;
```

## pierre_diffs::utils::predicates::are_objects_equal

```rust
pub fn are_objects_equal<Value: PartialEq>(
    obj_a: Option<&HashMap<String, Value>>,
    obj_b: Option<&HashMap<String, Value>>,
    omit_keys: &[&str],
) -> bool;
```

## pierre_diffs::utils::predicates::are_options_equal

```rust
pub fn are_options_equal<Element, Rendered, LAnnotation>(
    options_a: Option<&FileDiffOptions<Element, Rendered, LAnnotation>>,
    options_b: Option<&FileDiffOptions<Element, Rendered, LAnnotation>>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_pre_properties_equal

```rust
pub fn are_pre_properties_equal(
    props_a: Option<&PrePropertiesConfig>,
    props_b: Option<&PrePropertiesConfig>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_render_ranges_equal

```rust
pub fn are_render_ranges_equal(
    render_range_a: Option<&RenderRange>,
    render_range_b: Option<&RenderRange>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_selection_points_equal

```rust
pub fn are_selection_points_equal(a: &SelectionPoint, b: &SelectionPoint) -> bool;
```

## pierre_diffs::utils::predicates::are_selections_equal

```rust
pub fn are_selections_equal(
    selection_a: Option<&SelectedLineRange>,
    selection_b: Option<&SelectedLineRange>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_themes_equal

```rust
pub fn are_themes_equal(
    theme_a: Option<&ThemeOption>,
    theme_b: Option<&ThemeOption>,
) -> bool;
```

## pierre_diffs::utils::predicates::are_virtual_window_specs_equal

```rust
pub fn are_virtual_window_specs_equal(
    window_specs_a: Option<&VirtualWindowSpecs>,
    window_specs_b: Option<&VirtualWindowSpecs>,
) -> bool;
```

## pierre_diffs::utils::predicates::is_default_render_range

```rust
pub fn is_default_render_range(render_range: &RenderRange) -> bool;
```

## pierre_diffs::utils::predicates::is_diff_plain_text

```rust
pub fn is_diff_plain_text(diff: &FileDiffMetadata) -> bool;
```

## pierre_diffs::utils::realign_change_content

```rust
pub fn realign_change_content_by_similarity(diff: &mut FileDiffMetadata);
```

## pierre_diffs::utils::render::create_annotation_element

```rust
pub fn create_annotation_element(span: &AnnotationSpan) -> Element;
```

## pierre_diffs::utils::render::create_content_column

```rust
pub fn create_content_column(
    children: Vec<ElementContent>,
    row_count: usize,
) -> Element;
```

## pierre_diffs::utils::render::create_empty_row_buffer

```rust
pub fn create_empty_row_buffer(size: usize) -> Element;
```

## pierre_diffs::utils::render::create_file_header_element

```rust
#[derive(Debug, Clone, Copy)]
pub struct CreateFileHeaderElementProps<'file> {
    pub file_or_diff: FileOrDiff<'file>,
    pub mode: FileHeaderRenderMode,
    pub sticky_header: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum FileOrDiff<'file> {
    Diff(&'file FileDiffMetadata),
    File(&'file FileContents),
}

pub fn create_file_header_element(props: CreateFileHeaderElementProps<'_>) -> Element;
```

## pierre_diffs::utils::render::create_gutter_utility_element

```rust
pub fn create_gutter_utility_element() -> Element;
```

## pierre_diffs::utils::render::create_no_newline_element

```rust
pub fn create_no_newline_element(line_type: LineTypes) -> Element;
```

## pierre_diffs::utils::render::create_pre_element

```rust
pub fn create_pre_element(options: &PrePropertiesConfig) -> Element;
pub fn create_pre_wrapper_properties(options: &PrePropertiesConfig) -> Properties;
```

## pierre_diffs::utils::render::create_separator

```rust
#[derive(Debug, Clone, Default)]
pub struct CreateSeparatorProps {
    pub separator_type: Option<HunkSeparators>,
    pub content: Option<String>,
    pub expand_index: Option<usize>,
    pub chunked: bool,
    pub slot_name: Option<String>,
    pub is_first_hunk: bool,
    pub is_last_hunk: bool,
}

pub fn create_separator(props: CreateSeparatorProps) -> Element;
```

## pierre_diffs::utils::render::format_css_variable_prefix

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CssVariablePrefix {
    Global,
    Token,
}

pub fn format_css_variable_prefix(prefix_type: CssVariablePrefix) -> &'static str;
```

## pierre_diffs::utils::render::get_highlighter_theme_styles

```rust
pub fn get_highlighter_theme_styles(
    theme: &ThemeOption,
    highlighter: &dyn DiffsHighlighter,
    prefix: Option<&str>,
) -> String;
```

## pierre_diffs::utils::render::get_hunk_separator_slot_name

```rust
pub fn get_hunk_separator_slot_name(
    column_type: CodeColumnType,
    hunk_index: usize,
) -> String;
```

## pierre_diffs::utils::render::get_icon_for_type

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IconType {
    File,
    Change(ChangeTypes),
}

pub fn get_icon_for_type(icon_type: IconType) -> SvgSpriteName;
```

## pierre_diffs::utils::render::get_line_annotation_name

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnotationName {
    Line { line_number: usize },
    DiffLine { side: AnnotationSide, line_number: usize },
}

pub fn get_line_annotation_name(annotation: AnnotationName) -> String;
```

## pierre_diffs::utils::render::get_token_options

```rust
pub fn get_token_options(
    lang: &str,
    theme: &ThemeOption,
    tokenize_max_line_length: Option<usize>,
) -> CodeToTokensOptions;
```

## pierre_diffs::utils::render::hast_utils

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GutterBufferType {
    Annotation,
    Buffer,
    Metadata,
}

pub fn create_gutter_gap(
    line_type: Option<LineTypes>,
    buffer_type: GutterBufferType,
    size: usize,
) -> Element;
pub fn create_gutter_item(
    line_type: &str,
    line_number: usize,
    line_index: &str,
    properties: &Properties,
) -> Element;
pub fn create_gutter_wrapper(children: Vec<ElementContent>) -> Element;
pub fn create_hast_element(
    tag_name: &str,
    children: Vec<ElementContent>,
    properties: Properties,
) -> Element;
pub fn create_icon_element(
    name: SvgSpriteName,
    width: i64,
    height: i64,
    properties: &Properties,
) -> Element;
pub fn create_text_node_element(value: &str) -> Text;
pub fn find_code_element(node: &Element) -> Option<&Element>;
```

## pierre_diffs::utils::render::includes_file_annotations

```rust
pub const FILE_ANNOTATION_HUNK_INDEX: i64 = -1;
pub const FILE_ANNOTATION_LINE_INDEX: i64 = -1;
pub const FILE_ANNOTATION_LINE_NUMBER: usize = 0;

pub fn file_annotation_dom_key() -> String;
pub fn get_file_annotations<Annotation>(
    annotations: &HashMap<usize, Vec<Annotation>>,
) -> Option<&Vec<Annotation>>;
pub fn includes_file_annotations(line_numbers: impl IntoIterator<Item = usize>) -> bool;
pub fn should_render_file_annotations(render_range: &RenderRange) -> bool;
```

## pierre_diffs::utils::render::process_line

```rust
pub type SharedRenderState<'state> = &'state [Option<LineInfo>];

pub fn process_line(
    mut node: Element,
    line: usize,
    state: SharedRenderState<'_>,
) -> Element;
```

## pierre_diffs::utils::render::render_diff_with_highlighter

```rust
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RenderDiffFilesResult {
    pub deletion_lines: Vec<Option<ElementContent>>,
    pub addition_lines: Vec<Option<ElementContent>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThemedDiffResult {
    pub code: RenderDiffFilesResult,
    pub theme_styles: String,
    pub base_theme_type: Option<BaseThemeType>,
}

pub fn render_diff_with_highlighter(
    diff: &FileDiffMetadata,
    highlighter: &dyn DiffsHighlighter,
    options: &RenderDiffOptions,
    plain_text: &ForceDiffPlainTextOptions,
) -> ThemedDiffResult;
```

## pierre_diffs::utils::render::render_token_lines

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MergeWhitespaces {
    Never,
    Always,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RenderTokenLinesOptions<'state, 'decorations> {
    pub state: Option<SharedRenderState<'state>>,
    pub merge_whitespaces: MergeWhitespaces,
    pub decorations: &'decorations [DecorationItem],
}

pub fn render_token_lines(
    lines: &[Vec<ThemedToken>],
    options: RenderTokenLinesOptions<'_, '_>,
) -> Vec<ElementContent>;
```

## pierre_diffs::utils::render::token_style

```rust
pub fn token_style(token: &ThemedToken) -> String;
```

## pierre_diffs::utils::round_to_device_pixel

```rust
pub fn round_to_device_pixel(value: f64, device_pixel_ratio: f64) -> f64;
```

## pierre_diffs::utils::split_file_contents

```rust
pub fn split_file_contents(contents: &str) -> Vec<&str>;
```

## pierre_diffs::utils::trim_patch_context

```rust
pub const DEFAULT_TRIM_CONTEXT_SIZE: usize = 10;

pub fn trim_patch_context(patch: &str, context_size: usize) -> String;
```

## pierre_diffs::utils::virtual_diff_layout

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpandedRegionResult {
    pub from_start: usize,
    pub from_end: usize,
    pub range_size: usize,
    pub collapsed_lines: usize,
    pub render_all: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct GetExpandedRegionProps<'expanded> {
    pub is_partial: bool,
    pub range_size: usize,
    pub expanded_hunks: Option<&'expanded ExpandedHunks<'expanded>>,
    pub hunk_index: usize,
    pub collapsed_context_threshold: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct GetTrailingExpandedRegionProps<'diff> {
    pub file_diff: &'diff FileDiffMetadata,
    pub hunk_index: usize,
    pub expanded_hunks: Option<&'diff ExpandedHunks<'diff>>,
    pub collapsed_context_threshold: usize,
    pub error_prefix: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub struct HunkSeparatorBaseProps<'metrics> {
    pub separator_type: HunkSeparators,
    pub metrics: &'metrics VirtualFileMetrics,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HunkSeparatorLayout {
    pub height: f64,
    pub gap_before: f64,
    pub gap_after: f64,
    pub total_height: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct IsAdditionLineRenderableProps<'diff> {
    pub file_diff: &'diff FileDiffMetadata,
    pub line_number: usize,
    pub expanded_hunks: Option<&'diff ExpandedHunks<'diff>>,
    pub collapsed_context_threshold: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenderableDirection {
    Up,
    Down,
}

pub fn get_expanded_region(props: GetExpandedRegionProps<'_>) -> ExpandedRegionResult;
pub fn get_hunk_addition_line_range(hunk: &Hunk) -> (usize, usize);
pub fn get_hunk_separator_gap(props: HunkSeparatorBaseProps<'_>) -> f64;
pub fn get_hunk_separator_height(props: HunkSeparatorBaseProps<'_>) -> f64;
pub fn get_leading_hunk_separator_layout(
    props: HunkSeparatorBaseProps<'_>,
    hunk_index: usize,
    hunk_specs: Option<&str>,
) -> Option<HunkSeparatorLayout>;
pub fn get_nearest_renderable_addition_line(
    props: IsAdditionLineRenderableProps<'_>,
    direction: RenderableDirection,
) -> Option<usize>;
pub fn get_trailing_context_range_size(
    file_diff: &FileDiffMetadata,
    error_prefix: &str,
) -> usize;
pub fn get_trailing_expanded_region(
    props: GetTrailingExpandedRegionProps<'_>,
) -> Option<ExpandedRegionResult>;
pub fn get_trailing_hunk_separator_layout(
    props: HunkSeparatorBaseProps<'_>,
) -> Option<HunkSeparatorLayout>;
pub fn has_leading_hunk_separator(
    separator_type: HunkSeparators,
    hunk_index: usize,
    hunk_specs: Option<&str>,
) -> bool;
pub fn has_trailing_context(file_diff: &FileDiffMetadata) -> bool;
pub fn has_trailing_context_mismatch(file_diff: &FileDiffMetadata) -> bool;
pub fn has_trailing_hunk_separator(separator_type: HunkSeparators) -> bool;
pub fn is_addition_line_renderable(props: IsAdditionLineRenderableProps<'_>) -> bool;
```
