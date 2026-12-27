//! The navigation rack (ADR 058): separate buttons for the sidebar, back and forward, which ones
//! depending on the width class and the position it is mounted in.
use clay_dioxus_kit::NavButton;
use clay_dioxus_kit::NavButtonKind;
use clay_dioxus_kit::NavRack;
use clay_dioxus_kit::WidthClass;
use clay_mdk::host::MountTemplate;
use dioxus::prelude::*;

use super::Placement;
use super::use_state;
use crate::HostInputs;
use crate::Shell;
use crate::navigation::Entry;
use crate::navigation::Overlay;

/// What the rack is drawn from: the width class, the position it is mounted in, whether the
/// sidebar is shown and what the stack can do.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Situation {
    pub(super) wide: bool,
    pub(super) placement: Placement,
    /// The sidebar is docked (wide, not folded) or open as the drawer (compact): its header
    /// holds the controls, so no mounted rack draws any.
    pub(super) sidebar_shown: bool,
    pub(super) can_back: bool,
    pub(super) can_forward: bool,
}

/// The rack's buttons for one [`Situation`], the table of ADR 058 §2.1. A button's `Some` says
/// whether it is enabled.
#[derive(Debug, PartialEq)]
pub(super) struct Buttons {
    pub(super) toggle: bool,
    pub(super) back: Option<bool>,
    pub(super) forward: Option<bool>,
}

impl Buttons {
    /// `None` when the rack draws nothing here.
    pub(super) fn of(situation: Situation) -> Option<Self> {
        let Situation {
            wide,
            placement,
            sidebar_shown,
            can_back,
            can_forward,
        } = situation;
        match (wide, placement) {
            _ if sidebar_shown => None,
            // The rack is the window's top-left corner, which is the main position's: a details
            // pane beside its list has no use for a second one.
            (true, Placement::Details) => None,
            // Back and forward stay, disabled, when there is nowhere to go, so the rack keeps
            // its shape.
            (true, Placement::Main) => Some(Self {
                toggle: true,
                back: Some(can_back),
                forward: Some(can_forward),
            }),
            // Forward is the sidebar's footer's on a compact host (ADR 058 §2.3).
            (false, Placement::Main) => Some(Self {
                toggle: true,
                back: can_back.then_some(true),
                forward: None,
            }),
            // A details page does not offer the sidebar: back leaves it for its list first.
            (false, Placement::Details) => Some(Self {
                toggle: false,
                back: Some(true),
                forward: None,
            }),
        }
    }
}

/// The rack's presentation: [`Buttons`] for `situation`, reporting presses.
#[component]
pub(super) fn RackButtons(
    situation: Situation,
    on_toggle: EventHandler<()>,
    on_back: EventHandler<()>,
    on_forward: EventHandler<()>,
) -> Element {
    let Some(mut buttons) = Buttons::of(situation) else {
        return rsx! {};
    };
    if crate::history::browser_controls() {
        if !buttons.toggle {
            return rsx! {};
        }
        buttons.back = None;
        buttons.forward = None;
    }
    let controls = rsx! {
        if buttons.toggle {
            NavButton { kind: NavButtonKind::Sidebar, onclick: on_toggle }
        }
        if let Some(enabled) = buttons.back {
            NavButton { kind: NavButtonKind::Back, disabled: !enabled, onclick: on_back }
        }
        if let Some(enabled) = buttons.forward {
            NavButton { kind: NavButtonKind::Forward, disabled: !enabled, onclick: on_forward }
        }
    };
    if try_consume_context::<clay_mdk::host::LightDomStylesheets>().is_some() {
        return rsx! { NavRack { {controls} } };
    }
    // The panel still mounts the published navigation presentation where it wants.
    // The group places a cluster; it does not interpret any of the shell's actions.
    static CLUSTER: std::sync::LazyLock<MountTemplate> = std::sync::LazyLock::new(|| {
        MountTemplate::new(micro_shell_manifest::ID, "rack-cluster", &[])
    });
    CLUSTER.clone().render(
        None,
        rsx! {
            NavRack { slot {} }
            span { slot: "", display: "contents", {controls} }
        },
    )
}

/// The navigation rack (ADR 058): separate buttons for the sidebar, back and forward, which ones
/// depending on the width class and the position it is mounted in (see [`Buttons::of`]), acting
/// on the shell's state.
#[component]
pub(super) fn Rack(shell: Shell) -> Element {
    let host = use_context::<HostInputs>();
    let state = use_state(&shell);
    let wide = WidthClass::from_px(*host.width.read()).fits_side_by_side();
    // Outside a frame's mount (a rack mounted somewhere the shell did not place) it belongs to
    // the main position.
    let placement = try_use_context::<Placement>().unwrap_or(Placement::Main);
    let situation = Situation {
        wide,
        placement,
        sidebar_shown: if wide {
            !state.sidebar_hidden
        } else {
            matches!(state.navigation.frame().overlay, Some(Overlay::Sidebar))
        },
        can_back: state.navigation.can_back(),
        can_forward: state.navigation.can_forward(),
    };
    rsx! {
        RackButtons {
            situation,
            on_toggle: {
                let shell = shell.clone();
                let width = host.width;
                move |()| {
                    // The host's width is read when pressed, not captured: the window may have
                    // been resized since this rendered.
                    let wide = WidthClass::from_px(*width.peek()).fits_side_by_side();
                    shell.edit(|state| {
                        if wide {
                            state.sidebar_hidden = false;
                        } else {
                            state.navigation.push(Entry::Sidebar);
                        }
                        true
                    });
                }
            },
            on_back: {
                let shell = shell.clone();
                move |()| {
                    shell.back();
                }
            },
            on_forward: move |()| {
                shell.forward();
            },
        }
    }
}
