//! Trusted, in-process navigation seam. A guest can neither publish a profile
//! through the panel collection nor ask this resolver to redeem arbitrary links.
use crate::Shell;
use clay_mdk::Row;
use dioxus::prelude::Element;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ThemeSheet;
use std::rc::Rc;

#[derive(Clone)]
pub struct Locations(pub Rc<dyn Resolver>);

pub trait Resolver {
    /// None while unconfigured or unavailable. An empty table is different.
    fn entries(&self) -> Option<Vec<Shortcut>>;
    fn editor(&self) -> Element;
    fn resolve(
        &self,
        address: &str,
        panels: &[Row<String, Panel>],
        theme: AppliedTheme,
    ) -> Result<Target, String>;
}

pub struct Shortcut {
    pub key: String,
    pub label: String,
    pub address: Option<String>,
}

pub enum Target {
    Panel(String),
    Page { title: String, body: Element },
}

/// Passed only to the trusted renderer. The same no-fetch check and settlement
/// apply as for a change submitted through the shell's theme endpoint.
#[derive(Clone, PartialEq)]
pub struct AppliedTheme(pub(super) Shell);

impl AppliedTheme {
    pub fn current(&self) -> Result<String, String> {
        self.0
            .theme()
            .map(|sheet| sheet.css)
            .map_err(|e| e.to_string())
    }

    pub async fn apply(&self, css: String) -> Result<(), String> {
        self.0
            .set_theme(ThemeSheet { css })
            .await
            .map_err(|e| e.to_string())
    }
}
