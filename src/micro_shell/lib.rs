//! The shell (ADR 032): a native micro that owns the frame, the navigation stack and the
//! navigation rack, and arranges the panels other micros contribute. It is native because it
//! is on every startup path and owns the frame, not because it needs a platform API; its
//! contract ([`micro_shell_manifest`]) is backend-free so any micro can contribute to it and an
//! alternative shell can implement it.
//!
//! The mechanism: the `shell.panels` collection holds one row per panel, a title, the sockets it
//! may fill and lazy presentation references. The frame reads rows without starting any
//! contributor and mounts exactly the panels the navigation stack shows, each through a
//! `PresentationSlot`, so a panel that is listed but not shown never activates its provider.
//! The stack ([`navigation::Navigation`]) is device-local state held in the shell's
//! incarnation: it is never written to a document, so it is never synced or applied from
//! another device (FDR 006 "Sync and restore"); only the arrangement weights live in the
//! shell's configuration document. Because it lives in the incarnation, it starts over at home
//! when the shell restarts; persisting it through a store that never syncs is future work.
//!
//! The host tells the shell what only it knows through [`HostInputs`], a Dioxus context the
//! composition provides around the frame: the size available to the frame (the shell never
//! measures the DOM, `KIT-040`) and the platform back gesture.
pub use clay_dioxus_kit::Renderer;
pub use micro_shell_manifest as contract;

use clay_mdk::Collection;
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::Facet;
use clay_mdk::FacetState;
use clay_mdk::OperationStatus;
use contract::NavigateRequest;
use contract::OpenSheetRequest;
use contract::Panel;
use contract::ShellConfig;
use contract::Socket;
use contract::ThemeSheet;
use dioxus::prelude::*;

use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::watch;

pub mod history;
pub mod locations;

mod navigation;
use navigation::Entry;
use navigation::Navigation;

mod plates;
pub use plates::Plate;
pub use plates::PlateFigure;

mod view;

/// The system chrome that overlaps the window, in logical px (a status bar, a gesture bar, a
/// display cutout). The composition pads the frame by it, so neither the shell nor any kit
/// component ever sees an inset. Every launcher reports zero today; the Android launcher is the
/// one that fills it in.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Insets {
    pub top: f64,
    pub right: f64,
    pub bottom: f64,
    pub left: f64,
}

/// What the host tells the native shell. The composition provides it as a Dioxus context around
/// every presentation of the shell, which are all mounted in-process.
///
/// A launcher hands the composition the whole window: `width` and `height` are the viewport and
/// `insets` the part of it the system covers. The composition pads the frame by the insets and
/// provides this same struct to the shell with `width` and `height` reduced to the frame's own
/// size, so inside the shell they are the frame, edge to edge, and `insets` is not read.
#[derive(Clone, PartialEq)]
pub struct HostInputs {
    /// The logical px width of the window. The host owns the window, so it classifies nothing:
    /// the shell derives the width class from the frame's width and passes the px down as the
    /// extent a drag converts pointer travel with.
    pub width: ReadSignal<f64>,
    /// The logical px height of the window.
    pub height: ReadSignal<f64>,
    pub insets: ReadSignal<Insets>,
    /// Incremented by the host for every platform back gesture (Android `KEYCODE_BACK`, which
    /// winit reports as `BrowserBack`, a mouse back button, a browser's back).
    pub platform_back: Signal<u64>,
    /// Written by the shell: whether back has somewhere to go, so a host that must decide
    /// whether to claim the platform gesture (the browser's history) can.
    pub can_back: Signal<bool>,
    /// The engine rendering the shell. Blitz panics on `tabindex` and has no pointer capture, so
    /// the kit gates keyboard-resizable handles and the drag overlay's pointer-leave handling on
    /// it (`Split::renderer`). This reaches the shell's own layout; a guest micro's components
    /// cannot read it yet (see ADR 032, open items).
    pub renderer: Renderer,
    /// A development seed: the navigation stack the shell starts on instead of home, so a state
    /// that needs clicks can be captured (the native window takes no injected pointer input).
    /// Comma-separated entries opened in order: `panel` opens a panel, `panel/row` opens one of
    /// its rows, `@sidebar` opens the compact sidebar. A name without a dot is shorthand for
    /// `dayframe.<name>`, so `settings,settings/counter` starts on the counter's Settings
    /// section. The desktop launcher fills it from `DAYTXT_SHELL_OPEN`.
    pub start: Option<String>,
}

/// The device-local part of the shell: the stack, and whether a wide host's sidebar is folded.
#[derive(Clone, Default, PartialEq)]
struct State {
    navigation: Navigation,
    sidebar_hidden: bool,
}

/// The shell's handles, shared by every presentation and call it publishes. Equal when they are
/// the same activation.
#[derive(Clone)]
struct Shell {
    state: Rc<watch::Sender<State>>,
    panels: Collection<String, Panel>,
    config: Facet<ShellConfig>,
    /// The end user's theme: the one place the applied CSS is stored (see [`Shell::set_theme`]).
    theme: Facet<ThemeSheet>,
    /// Whether the development seed ([`HostInputs::start`]) has been applied: the frame remounts
    /// when the window crosses a breakpoint, and that must not reset the user's place.
    started: Rc<Cell<bool>>,
}

/// The entries a [`HostInputs::start`] spec opens, in order: a request to navigate, or `None`
/// for the compact sidebar.
fn parse_start(spec: &str) -> Vec<Option<NavigateRequest>> {
    // Keys are plug ids (`dayframe.settings`); a bare name is shorthand for the common prefix.
    let full = |name: &str| {
        if name.contains('.') {
            name.to_owned()
        } else {
            format!("dayframe.{name}")
        }
    };
    spec.split(',')
        .map(str::trim)
        .filter(|step| !step.is_empty())
        .map(|step| {
            if step == "@sidebar" {
                return None;
            }
            Some(match step.split_once('/') {
                Some((panel, row)) => NavigateRequest {
                    panel: full(panel),
                    row: Some(full(row)),
                },
                None => NavigateRequest {
                    panel: full(step),
                    row: None,
                },
            })
        })
        .collect()
}

/// How opening a row treats the row of the same list that is already open.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Opening {
    /// From the list beside it: the new row takes its place, so back leaves the list.
    Preview,
    /// From inside the open row: the new row goes over it, so back returns to it.
    Follow,
}

impl PartialEq for Shell {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.state, &other.state)
    }
}

impl Shell {
    /// Change the stack, and tell watchers only if it changed.
    fn edit(&self, edit: impl FnOnce(&mut State) -> bool) -> bool {
        let mut moved = false;
        self.state.send_if_modified(|state| {
            moved = edit(state);
            moved
        });
        moved
    }

    /// Store the arrangement weights the user dragged to.
    fn write_config(&self, next: ShellConfig) {
        self.config
            .write(next)
            .expect("the shell may write its own configuration");
    }

    /// The theme the host applies now: an absent facet is no theme. A facet still loading is
    /// [`Error::Unavailable`], not an empty theme, so a caller that reads before it writes
    /// cannot mistake loading for "nothing applied".
    fn theme(&self) -> Result<ThemeSheet, Error> {
        Ok(match self.theme.current()?.state {
            FacetState::Loading => return Err(Error::Unavailable),
            FacetState::Absent => ThemeSheet::default(),
            FacetState::Present(sheet) => sheet,
        })
    }

    /// Apply `sheet` to the host and every micro's mount, and keep it. CSS that could make the
    /// host fetch anything is refused (the guest stylesheet rule, applied to a theme without the
    /// repair), and refused before anything is stored. The frame observes the facet, so the
    /// write is what applies the theme live; this returns once it is settled, so an `Ok` is a
    /// theme that will survive a restart.
    async fn set_theme(&self, sheet: ThemeSheet) -> Result<(), Error> {
        clay_mdk::host::refuse_fetching_stylesheet(&sheet.css).map_err(Error::Rejected)?;
        let operation = self.theme.write(sheet)?;
        // Revision 0 is the local application; the next receipt is the settlement.
        let settled = operation
            .next(0)
            .await?
            .expect("a pending operation delivers its settlement");
        match settled.status {
            OperationStatus::Accepted => Ok(()),
            OperationStatus::RolledBack(failure) => Err(Error::Rejected(failure.to_string())),
            OperationStatus::LocallyApplied => {
                unreachable!("a settlement receipt is not the local application")
            }
        }
    }

    /// Fold the sidebar of a wide host away (the "Hide sidebar" button, dragging it shut) or
    /// bring it back (the navigation rack, its edge strip).
    fn set_sidebar_hidden(&self, hidden: bool) {
        self.edit(|state| {
            state.sidebar_hidden = hidden;
            true
        });
    }

    /// The panels once the collection has loaded: a call made before that would otherwise find
    /// no panel at all.
    async fn loaded_panels(&self) -> Result<std::rc::Rc<[clay_mdk::Row<String, Panel>]>, Error> {
        self.panels.bootstrapped().await;
        self.panels.rows()
    }

    /// Open what `request` names. `opening` says how a row stands to the row already open.
    async fn navigate(&self, request: NavigateRequest, opening: Opening) -> Result<(), Error> {
        let rows = self.loaded_panels().await?;
        let panel = rows
            .iter()
            .find(|row| row.key == request.panel)
            .ok_or_else(|| Error::Rejected(format!("no panel {:?}", request.panel)))?;
        let sockets = &panel.value.sockets;
        let entry = match request.row {
            Some(row) if panel.value.details.is_some() => Entry::Details {
                panel: request.panel,
                registration: panel.stamp.clone(),
                row: Some(row),
            },
            Some(_) => {
                return Err(Error::Rejected(format!(
                    "panel {:?} opens no rows",
                    request.panel
                )));
            }
            None if sockets.contains(&Socket::List) => Entry::Main(request.panel),
            None if sockets.contains(&Socket::Details) => Entry::Details {
                panel: request.panel,
                registration: panel.stamp.clone(),
                row: None,
            },
            None => {
                return Err(Error::Rejected(format!(
                    "panel {:?} fills neither the list nor the details socket",
                    request.panel
                )));
            }
        };
        self.edit(|state| {
            match opening {
                Opening::Preview => state.navigation.push(entry),
                Opening::Follow => state.navigation.follow(entry),
            }
            true
        });
        Ok(())
    }

    async fn open_sheet(&self, request: OpenSheetRequest) -> Result<(), Error> {
        let rows = self.loaded_panels().await?;
        let panel = rows
            .iter()
            .find(|row| row.key == request.panel)
            .ok_or_else(|| Error::Rejected(format!("no panel {:?}", request.panel)))?;
        if !panel.value.sockets.contains(&Socket::Sheet) {
            return Err(Error::Rejected(format!(
                "panel {:?} does not fill the sheet socket",
                request.panel
            )));
        }
        self.edit(|state| {
            state.navigation.push(Entry::Sheet(request.panel));
            true
        });
        Ok(())
    }

    /// Open the stack `spec` names (see [`HostInputs::start`]), once. A step the shell refuses
    /// (a typo in a development seed) is returned for the frame to show.
    async fn start_on(&self, spec: &str) -> Result<(), Error> {
        if self.started.replace(true) {
            return Ok(());
        }
        for step in parse_start(spec) {
            match step {
                Some(request) => self.navigate(request, Opening::Preview).await?,
                None => {
                    self.edit(|state| {
                        state.navigation.push(Entry::Sidebar);
                        true
                    });
                }
            }
        }
        Ok(())
    }

    fn back(&self) -> bool {
        self.edit(|state| state.navigation.back())
    }

    fn forward(&self) -> bool {
        self.edit(|state| state.navigation.forward())
    }

    fn close_sheet(&self) -> bool {
        self.edit(|state| state.navigation.close_sheet())
    }

    fn opened(&self, panel: &str) -> Option<String> {
        // The panel mirror can change before the prune task has run.
        let state = self.state.borrow();
        let (open, token, stamp) = state.navigation.frame().details?;
        let rows = self
            .panels
            .rows()
            .expect("the panels mirror outlives the shell");
        (open == panel
            && rows
                .iter()
                .any(|row| row.key == panel && &row.stamp == stamp))
        .then(|| token.map(str::to_owned))
        .flatten()
    }

    /// Drop stack entries whose panel is gone (a sheet goes with its panel, ADR 032 §6).
    fn prune(&self) {
        let rows = self
            .panels
            .rows()
            .expect("the panels mirror outlives the shell");
        self.edit(|state| {
            let before = state.navigation.clone();
            state.navigation.retain_panels(|panel, stamp| {
                rows.iter()
                    .any(|row| row.key == panel && stamp.is_none_or(|s| s == &row.stamp))
            });
            before != state.navigation
        });
    }
}

/// The shell reads its panels and its arrangement, and publishes its frame, home panel, button
/// and navigation calls. The home panel and the frame's root row are declared in the manifest,
/// so they exist before this runs.
pub async fn activate(context: Context) -> Result<(), Error> {
    let panels: Collection<String, Panel> = context
        .collection::<contract::ShellPanels>()
        .expect("configuration binds the panels collection");
    let config = context
        .config::<contract::ShellArrangement>()?
        .expect("manifest declares the shell configuration");
    let theme = context
        .config::<contract::ShellTheme>()?
        .expect("manifest declares the theme configuration");
    let (state, _) = watch::channel(State::default());
    let shell = Shell {
        state: Rc::new(state),
        panels,
        config,
        theme,
        started: Rc::default(),
    };

    context.publish::<contract::ShellFrame>({
        let shell = shell.clone();
        move || view::frame(shell.clone())
    })?;
    context.publish::<contract::ShellHome>({
        let shell = shell.clone();
        move || view::home(shell.clone())
    })?;
    context.publish::<contract::ShellNavigationRack>({
        let shell = shell.clone();
        move || view::navigation_rack(shell.clone())
    })?;

    context.publish_call(contract::NAVIGATE, {
        let shell = shell.clone();
        move |request: NavigateRequest| {
            let shell = shell.clone();
            async move { shell.navigate(request, Opening::Preview).await }
        }
    })?;
    context.publish_call(contract::OPEN_SHEET, {
        let shell = shell.clone();
        move |request: OpenSheetRequest| {
            let shell = shell.clone();
            async move { shell.open_sheet(request).await }
        }
    })?;
    let simple = |name: &str, act: fn(&Shell) -> bool| {
        let shell = shell.clone();
        context.publish_call(name, move |(): ()| {
            let shell = shell.clone();
            async move { Ok(act(&shell)) }
        })
    };
    simple(contract::BACK, Shell::back)?;
    simple(contract::FORWARD, Shell::forward)?;
    simple(contract::CLOSE_SHEET, Shell::close_sheet)?;
    context.publish_call(contract::OPENED, {
        let shell = shell.clone();
        move |panel: String| {
            let shell = shell.clone();
            async move { Ok(shell.opened(&panel)) }
        }
    })?;

    context.publish_call(contract::GET_THEME, {
        let shell = shell.clone();
        move |(): ()| {
            let shell = shell.clone();
            async move { shell.theme() }
        }
    })?;
    context.publish_call(contract::SET_THEME, {
        let shell = shell.clone();
        move |sheet: ThemeSheet| {
            let shell = shell.clone();
            async move { shell.set_theme(sheet).await }
        }
    })?;

    context.spawn({
        let mut changes = shell.panels.clone();
        async move {
            // The feed ends with the incarnation, which ends the wait.
            while changes.changed().await.is_ok() {
                shell.prune();
            }
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_spec_opens_panels_rows_and_the_sidebar_in_order() {
        let request = |panel: &str, row: Option<&str>| {
            Some(NavigateRequest {
                panel: panel.to_owned(),
                row: row.map(str::to_owned),
            })
        };
        assert_eq!(
            parse_start("settings, settings/counter,@sidebar"),
            [
                request("dayframe.settings", None),
                request("dayframe.settings", Some("dayframe.counter")),
                None,
            ]
        );
        // A name with a dot is a full key and is left alone; empty steps are skipped.
        assert_eq!(
            parse_start("org.other.panel/org.other.row,,"),
            [request("org.other.panel", Some("org.other.row"))]
        );
    }
}
