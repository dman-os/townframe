//! Trusted, in-process navigation seam. A guest can neither claim an address through the panel
//! collection nor ask this resolver to redeem arbitrary links.
use std::rc::Rc;

use clay_mdk::FacetState;
use clay_mdk::Row;
use clay_mdk::hooks::use_facet;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ThemeSheet;

use crate::Shell;
use crate::navigation::Entry;

/// Provided by the composition around the frame. Without it nothing has an address: panels open by
/// key and the URL never changes.
#[derive(Clone)]
pub struct Locations(pub Rc<dyn Resolver>);

pub trait Resolver {
    /// The address that names the whole of `panel`, if one does. Opening the panel from Home or the
    /// sidebar goes to that address, so what is on screen can be linked to and reloaded.
    fn address(&self, panel: &str) -> Option<String>;

    /// The panel that shows `address`, or why nothing here can.
    fn resolve(&self, address: &str, panels: &[Row<String, Panel>]) -> Result<String, String>;
}

/// Where a panel is mounted: the address it was opened at, and the shell acts a trusted panel may
/// take from there. It is a Dioxus context around the panel's mount, which only an in-process view
/// inherits, so a guest never sees it.
///
/// The main position is a fresh mount for each address, so the address is fixed for the life of
/// whatever reads it.
#[derive(Clone, PartialEq)]
pub struct Place {
    pub(super) address: Option<Rc<str>>,
    pub(super) shell: Shell,
}

impl Place {
    /// `None` when the panel was opened by its key alone.
    pub fn address(&self) -> Option<&str> {
        self.address.as_deref()
    }

    /// Go to `address`, as following a link does: back returns here.
    pub fn open(&self, address: String) {
        self.shell.edit(|state| {
            state.navigation.push(Entry::Address(address));
            true
        });
    }

    /// The CSS the end user's theme applies now, empty for the default look; `None` until it has
    /// loaded. The calling component re-renders when it changes.
    pub fn use_theme(&self) -> Option<String> {
        match use_facet(&self.shell.theme).state {
            FacetState::Loading => None,
            FacetState::Absent => Some(String::new()),
            FacetState::Present(sheet) => Some(sheet.css),
        }
    }

    /// Apply `css` on this device, under the same check and settlement as the shell's own
    /// `set-theme` call.
    pub async fn apply(&self, css: String) -> Result<(), String> {
        self.shell
            .set_theme(ThemeSheet { css })
            .await
            .map_err(clay_mdk::Error::into_reason)
    }
}
