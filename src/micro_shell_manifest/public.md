# Public API of `micro_shell_manifest`

Written by `cargo x guardrails api --package micro_shell_manifest --bless`.

External crates in signatures: none.

## micro_shell_manifest

```rust
pub const AUTHORITY: &str = "org.example.dayframe.shell";
pub const BACK: &str = "back";
pub const BACK_CONTRACT: &str = "org.example.dayframe.shell.back";
pub const CLOSE_SHEET: &str = "close-sheet";
pub const CLOSE_SHEET_CONTRACT: &str = "org.example.dayframe.shell.closeSheet";
pub const CONFIG_KEY: &str = "main";
pub const CONFIG_NAME: &str = "shell";
pub const CONFIG_TAG: &str = "org.example.dayframe.shell.config";
pub const FORWARD: &str = "forward";
pub const FORWARD_CONTRACT: &str = "org.example.dayframe.shell.forward";
pub const FRAME: &str = "frame";
pub const GET_THEME: &str = "get-theme";
pub const GET_THEME_CONTRACT: &str = "org.example.dayframe.shell.getTheme";
pub const HOME: &str = "home";
pub const HOME_PANEL_BINDING: &str = "home-panel";
pub const ID: &str = "dayframe.shell";
pub const NAVIGATE: &str = "navigate";
pub const NAVIGATE_CONTRACT: &str = "org.example.dayframe.shell.navigate";
pub const NAVIGATION_RACK: &str = "navigation-rack";
pub const NAVIGATION_RACK_CONTRACT: &str = "org.example.dayframe.shell.navigationRack";
pub const OPENED: &str = "opened";
pub const OPENED_CONTRACT: &str = "org.example.dayframe.shell.opened";
pub const OPENERS: &str = "org.example.dayframe.shell.openers";
pub const OPENERS_BINDING: &str = "openers";
pub const OPENER_KEY_SCHEMA: &str = "org.example.dayframe.shell.openerKey";
pub const OPENER_SELECTOR_SCHEMA: &str = "org.example.dayframe.shell.openerSelector";
pub const OPENER_VALUE_SCHEMA: &str = "org.example.dayframe.shell.opener";
pub const OPEN_SHEET: &str = "open-sheet";
pub const OPEN_SHEET_CONTRACT: &str = "org.example.dayframe.shell.openSheet";
pub const PACKAGE_VERSION: u32 = 1;
pub const PANELS: &str = "org.example.dayframe.shell.panels";
pub const PANELS_BINDING: &str = "panels";
pub const PANEL_KEY_SCHEMA: &str = "org.example.dayframe.shell.panelKey";
pub const PANEL_SELECTOR_SCHEMA: &str = "org.example.dayframe.shell.panelSelector";
pub const PANEL_VALUE_SCHEMA: &str = "org.example.dayframe.shell.panel";
pub const ROOTS_BINDING: &str = "roots";
pub const SET_THEME: &str = "set-theme";
pub const SET_THEME_CONTRACT: &str = "org.example.dayframe.shell.setTheme";
pub const THEME_CONFIG_KEY: &str = "main";
pub const THEME_CONFIG_NAME: &str = "shell-theme";
pub const THEME_CONFIG_TAG: &str = "org.example.dayframe.shell.theme";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NavigateRequest {
    pub panel: String,
    pub row: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OpenSheetRequest {
    pub panel: String,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OpenedDocument {
    pub document: String,
    pub datum: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Opener {
    pub title: String,
    pub view: Link,
}

pub struct Openers;
impl CollectionDecl for Openers;
impl DeclaredCollection for Openers;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Panel {
    pub title: String,
    pub sockets: Vec<Socket>,
    pub content: Link,
    pub details: Option<Link>,
    pub home: bool,
}

pub struct Shell;
impl PackageDecl for Shell;

pub struct ShellArrangement;
impl ConfigDecl for ShellArrangement;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShellConfig {
    pub sidebar: f64,
    pub list: f64,
    pub details: f64,
}
impl Default for ShellConfig;

pub struct ShellFrame;
impl ComponentDecl for ShellFrame;

pub struct ShellHome;
impl ComponentDecl for ShellHome;

pub struct ShellNavigationRack;
impl ComponentDecl for ShellNavigationRack;

pub struct ShellPanels;
impl CollectionDecl for ShellPanels;
impl DeclaredCollection for ShellPanels;

pub struct ShellTheme;
impl ConfigDecl for ShellTheme;

#[derive(
    Clone,
    Copy,
    Debug,
    Eq,
    Hash,
    Ord,
    PartialEq,
    PartialOrd,
    Serialize,
    Deserialize
)]
pub enum Socket {
    Sidebar,
    List,
    Details,
    Sheet,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ThemeSheet {
    pub css: String,
}

pub fn manifest() -> MicroManifest;
pub fn sidecar() -> Sidecar;
```
