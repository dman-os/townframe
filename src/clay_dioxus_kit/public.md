# Public API of `clay_dioxus_kit`

Written by `cargo x guardrails api --package clay_dioxus_kit --bless`.

External crates in signatures: none.

## clay_dioxus_kit

```rust
pub use headless::Orientation;
pub use headless::Status;
pub use headless::alert::Alert;
pub use headless::app_bar::AppBar;
pub use headless::button::Button;
pub use headless::button::ButtonSize;
pub use headless::button::ButtonVariant;
pub use headless::card::Card;
pub use headless::card::CardContent;
pub use headless::card::CardFooter;
pub use headless::card::CardHeader;
pub use headless::card::CardVariant;
pub use headless::chip::Chip;
pub use headless::chip::ChipVariant;
pub use headless::drawer::Drawer;
pub use headless::list_details::ListDetails;
pub use headless::list_details::ListDetailsActions;
pub use headless::list_details::use_list_details;
pub use headless::list_row::ListRow;
pub use headless::nav_button::NavButton;
pub use headless::nav_button::NavButtonKind;
pub use headless::nav_rack::NavRack;
pub use headless::panel_page::PanelPage;
pub use headless::panel_page::use_pane_rack;
pub use headless::part;
pub use headless::scrub_strip::ScrubStrip;
pub use headless::sections::Renderer;
pub use headless::sections::SectionPane;
pub use headless::sections::Sections;
pub use headless::sections::SizeRule;
pub use headless::sections::Snap;
pub use headless::sections::Split;
pub use headless::separator::Separator;
pub use headless::sheet::Sheet;
pub use headless::tabs::TabItem;
pub use headless::tabs::TabPanel;
pub use headless::tabs::Tabs;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThemeMode {
    Light,
    Dark,
}
impl ThemeMode {
    pub fn class_name(self) -> &'static str;
    pub fn toggle(self) -> Self;
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum WidthClass {
    Compact,
    Medium,
    Expanded,
}
impl WidthClass {
    pub const MEDIUM_MIN_PX: f64 = 600.0;
    pub const EXPANDED_MIN_PX: f64 = 840.0;
    pub fn from_px(width: f64) -> Self;
    pub fn as_str(self) -> &'static str;
    pub fn fits_side_by_side(self) -> bool;
}

pub fn FoundationStyles() -> Element;
pub fn ThemeRoot(family: String, mode: ThemeMode, children: Element) -> Element;
pub fn ThemeStyles(css: String) -> Element;
pub fn unthemed_css() -> &'static str;
```

## clay_dioxus_kit::headless

```rust
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum Orientation {
    Horizontal,
    Vertical,
}
impl Orientation {
    pub fn as_str(self) -> &'static str;
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum Status {
    Info,
    Success,
    Warning,
    Danger,
}
impl Status {
    pub fn as_str(self) -> &'static str;
}

pub fn part(name: &str, axes: &[(&str, Option<&str>)]) -> String;
```

## clay_dioxus_kit::headless::alert

```rust
pub fn Alert(
    status: Status,
    title: Option<String>,
    on_dismiss: Option<EventHandler<()>>,
    children: Element,
) -> Element;
```

## clay_dioxus_kit::headless::app_bar

```rust
pub fn AppBar(
    title: String,
    leading: Option<Element>,
    trailing: Option<Element>,
) -> Element;
```

## clay_dioxus_kit::headless::button

```rust
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum ButtonSize {
    Sm,
    Md,
    Lg,
}
impl ButtonSize {
    pub const ALL: [Self; 3] = _;
    pub fn as_str(self) -> &'static str;
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum ButtonVariant {
    Primary,
    Secondary,
    Outline,
    Ghost,
    Destructive,
}
impl ButtonVariant {
    pub const ALL: [Self; 5] = _;
    pub fn as_str(self) -> &'static str;
}

pub fn Button(
    variant: ButtonVariant,
    size: ButtonSize,
    disabled: bool,
    pressed: Option<bool>,
    current: bool,
    label: Option<String>,
    onclick: EventHandler<()>,
    children: Element,
) -> Element;
```

## clay_dioxus_kit::headless::card

```rust
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum CardVariant {
    Tonal,
    Sunken,
    Plain,
    Outlined,
}

pub fn Card(variant: CardVariant, status: Option<Status>, children: Element) -> Element;
pub fn CardContent(children: Element) -> Element;
pub fn CardFooter(children: Element) -> Element;
pub fn CardHeader(children: Element) -> Element;
```

## clay_dioxus_kit::headless::chip

```rust
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub enum ChipVariant {
    Filled,
    Outline,
}
impl ChipVariant {
    pub const ALL: [Self; 2] = _;
    pub fn as_str(self) -> &'static str;
}

pub fn Chip(
    label: String,
    variant: ChipVariant,
    status: Option<Status>,
    selected: Option<bool>,
    on_toggle: Option<EventHandler<bool>>,
    on_remove: Option<EventHandler<()>>,
) -> Element;
```

## clay_dioxus_kit::headless::drawer

```rust
pub fn Drawer(
    width: WidthClass,
    name: String,
    open: bool,
    on_dismiss: EventHandler<()>,
    children: Element,
) -> Element;
```

## clay_dioxus_kit::headless::list_details

```rust
#[derive(Clone, Copy, PartialEq)]
pub struct ListDetailsActions { /* private fields */ }
impl ListDetailsActions {
    pub fn provide(
        current: Option<String>,
        on_open: impl FnMut(String) + 'static,
        on_back: impl FnMut(()) + 'static,
    );
    pub fn open(&self, key: impl Into<String>);
    pub fn back(&self);
    pub fn current(&self) -> Option<String>;
    pub fn is_current(&self, key: &str) -> bool;
}

pub fn ListDetails(
    width: WidthClass,
    list_name: String,
    list: Element,
    details_name: String,
    details: Option<Element>,
    current: Option<String>,
    split: Split,
    on_resize: EventHandler<Vec<f64>>,
    on_open: EventHandler<String>,
    on_back: EventHandler<()>,
) -> Element;
pub fn ListDetailsPanes(
    width: WidthClass,
    list_name: String,
    list: Element,
    details_name: String,
    details: Option<Element>,
    split: Split,
    on_resize: EventHandler<Vec<f64>>,
) -> Element;
pub fn use_list_details() -> ListDetailsActions;
```

## clay_dioxus_kit::headless::list_row

```rust
pub fn ListRow(id: String, name: String, children: Element) -> Element;
```

## clay_dioxus_kit::headless::nav_button

```rust
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum NavButtonKind {
    Sidebar,
    HideSidebar,
    Back,
    Forward,
}
impl NavButtonKind {
    pub fn label(self) -> &'static str;
}

pub fn NavButton(
    kind: NavButtonKind,
    disabled: bool,
    mark: Option<String>,
    onclick: EventHandler<()>,
) -> Element;
```

## clay_dioxus_kit::headless::nav_rack

```rust
pub fn NavRack(children: Element) -> Element;
```

## clay_dioxus_kit::headless::panel_page

```rust
pub fn PanelPage(app_bar: Element, rack: Option<Element>, children: Element) -> Element;
pub fn use_pane_rack(rack: Element);
```

## clay_dioxus_kit::headless::scrub_strip

```rust
pub fn ScrubStrip(
    items: Vec<&'static str>,
    on_select: EventHandler<usize>,
    label: String,
    renderer: Renderer,
    current: Option<usize>,
) -> Element;
```

## clay_dioxus_kit::headless::sections

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Renderer {
    Browser,
    Blitz,
}
impl Renderer {
    pub fn takes_focus(self) -> bool;
    pub fn measures_layout(self) -> bool;
    pub fn captures_pointer(self) -> bool;
}

#[derive(Clone, Debug, PartialEq)]
pub struct SectionPane {
    pub name: String,
    pub content: Element,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SizeRule {
    pub min: f64,
    pub max: f64,
    pub snap: Option<Snap>,
    pub collapse_past: Option<f64>,
}
impl Default for SizeRule;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Snap {
    pub below: f64,
    pub to: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Split {
    pub weights: Vec<f64>,
    pub extent: f64,
    pub rules: Vec<SizeRule>,
    pub renderer: Renderer,
}
impl Split {
    pub const KEYBOARD_STEP_PX: f64 = 16.0;
    pub fn new(weights: Vec<f64>, extent: f64) -> Self;
    pub fn rule(mut self, index: usize, rule: SizeRule) -> Self;
    pub fn renderer(mut self, renderer: Renderer) -> Self;
    pub fn sizes(&self) -> Vec<f64>;
    pub fn collapses(&self, handle: usize, delta: f64) -> Option<usize>;
    pub fn preview(&self, handle: usize, delta: f64) -> Vec<f64>;
    pub fn dragged(&self, handle: usize, delta: f64) -> Vec<f64>;
}

pub fn Sections(
    label: String,
    panes: Vec<SectionPane>,
    split: Split,
    on_resize: EventHandler<Vec<f64>>,
    on_collapse: EventHandler<usize>,
    on_expand: EventHandler<()>,
    folded: bool,
) -> Element;
```

## clay_dioxus_kit::headless::separator

```rust
pub fn Separator(orientation: Orientation, decorative: bool) -> Element;
```

## clay_dioxus_kit::headless::sheet

```rust
pub fn Sheet(
    width: WidthClass,
    name: String,
    on_dismiss: EventHandler<()>,
    children: Element,
) -> Element;
```

## clay_dioxus_kit::headless::tabs

```rust
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TabItem {
    pub value: String,
    pub label: String,
    pub disabled: bool,
}
impl TabItem {
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self;
    pub fn disabled(mut self) -> Self;
}

pub fn TabPanel(value: String, children: Element) -> Element;
pub fn Tabs(
    items: Vec<TabItem>,
    value: ReadSignal<String>,
    on_value_change: EventHandler<String>,
    label: String,
    orientation: Orientation,
    renderer: Renderer,
    children: Element,
) -> Element;
```
