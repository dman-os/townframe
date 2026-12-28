use super::*;

const SIDEBAR: &str = "Open sidebar";
const BACK: &str = "Back";
const FORWARD: &str = "Forward";

// Blitz cannot distribute light children through a slot. At both widths the adapter
// must produce exactly the layout of passing the supplier elements to the kit directly,
// including the compact covered-list state and the wide separator. Compare rendered nodes,
// not just text: a sibling of an inert <slot> would still contribute the same text.
#[test]
fn light_dom_panes_match_the_direct_kit_layout() {
    fn app((projected, width): (bool, f64)) -> Element {
        use_context_provider(|| clay_mdk::host::LightDomStylesheets);
        let split = Split::new(vec![1.0, 2.0], width).renderer(Renderer::Blitz);
        let width = WidthClass::from_px(width);
        let list = rsx! { button { "Open row" } };
        let details = Some(rsx! { article { "Row contents" } });
        if projected {
            rsx! { PaneFrame { width, list_name: "List", list, details_name: "Details", details,
            current: None, split, on_resize: |_| {}, on_open: |_| {}, on_back: |_| {} } }
        } else {
            rsx! { clay_dioxus_kit::ListDetails { width, list_name: "List", list, details_name: "Details", details,
            current: None, split, on_resize: |_| {}, on_open: |_| {}, on_back: |_| {} } }
        }
    }
    for width in [420.0, 1280.0] {
        let render = |projected| {
            let mut dom = VirtualDom::new_with_props(app, (projected, width));
            dom.rebuild_in_place();
            dioxus_ssr::render(&dom)
        };
        assert_eq!(render(true), render(false));
    }
}

/// The rack's buttons as the page renders them, in order: each button's accessible name,
/// with a `!` after it when it is disabled. `None` when no rack is drawn at all.
fn rack(situation: Situation) -> Option<Vec<String>> {
    fn app(situation: Situation) -> Element {
        rsx! {
            RackButtons {
                situation,
                on_toggle: |()| {},
                on_back: |()| {},
                on_forward: |()| {},
            }
        }
    }
    let mut dom = VirtualDom::new_with_props(app, situation);
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    if !html.contains("ct-nav-rack") {
        assert_eq!(html, "", "no rack means nothing at all");
        return None;
    }
    let mut names = vec![];
    for button in html.split("<button").skip(1) {
        let tag = &button[..button.find('>').unwrap()];
        let name = tag
            .split("aria-label=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .unwrap();
        let disabled = tag.contains("data-disabled");
        names.push(format!("{name}{}", if disabled { "!" } else { "" }));
    }
    Some(names)
}

fn situation(
    wide: bool,
    placement: Placement,
    sidebar_shown: bool,
    can_back: bool,
    can_forward: bool,
) -> Situation {
    Situation {
        wide,
        placement,
        sidebar_shown,
        can_back,
        can_forward,
    }
}

#[test]
fn a_wide_rack_with_the_sidebar_hidden_holds_the_toggle_back_and_forward() {
    assert_eq!(
        rack(situation(true, Placement::Main, false, true, true)),
        Some(vec![SIDEBAR.into(), BACK.into(), FORWARD.into()])
    );
}

#[test]
fn a_wide_rack_disables_back_and_forward_instead_of_hiding_them() {
    assert_eq!(
        rack(situation(true, Placement::Main, false, false, false)),
        Some(vec![SIDEBAR.into(), "Back!".into(), "Forward!".into()])
    );
    assert_eq!(
        rack(situation(true, Placement::Main, false, true, false)),
        Some(vec![SIDEBAR.into(), BACK.into(), "Forward!".into()])
    );
    assert_eq!(
        rack(situation(true, Placement::Main, false, false, true)),
        Some(vec![SIDEBAR.into(), "Back!".into(), FORWARD.into()])
    );
}

#[test]
fn a_wide_details_position_has_no_rack_of_its_own() {
    // The window's top-left corner is the main position's.
    assert_eq!(
        rack(situation(true, Placement::Details, false, true, true)),
        None
    );
}

#[test]
fn every_rack_hides_while_the_sidebar_is_shown() {
    for wide in [true, false] {
        for placement in [Placement::Main, Placement::Details] {
            for (can_back, can_forward) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                assert_eq!(
                    rack(situation(wide, placement, true, can_back, can_forward)),
                    None,
                    "{wide} {placement:?} {can_back} {can_forward}"
                );
            }
        }
    }
}

#[test]
fn a_compact_main_rack_holds_the_toggle_and_back_when_there_is_somewhere_to_go_back_to() {
    assert_eq!(
        rack(situation(false, Placement::Main, false, false, false)),
        Some(vec![SIDEBAR.into()])
    );
    assert_eq!(
        rack(situation(false, Placement::Main, false, true, false)),
        Some(vec![SIDEBAR.into(), BACK.into()])
    );
}

#[test]
fn a_compact_rack_never_holds_forward() {
    for placement in [Placement::Main, Placement::Details] {
        let names = rack(situation(false, placement, false, true, true)).unwrap();
        assert!(!names.iter().any(|name| name.starts_with(FORWARD)));
    }
}

#[test]
fn a_compact_details_rack_is_back_only() {
    assert_eq!(
        rack(situation(false, Placement::Details, false, true, false)),
        Some(vec![BACK.into()])
    );
}

#[test]
fn dragging_the_sidebar_handle_keeps_the_list_to_details_ratio() {
    let config = ShellConfig {
        sidebar: 1.0,
        list: 2.0,
        details: 3.0,
    };
    let next = with_outer_weights(config, &[2.0, 10.0]);
    assert_eq!(next.sidebar, 2.0);
    assert_eq!(next.list / next.details, 2.0 / 3.0);
    assert_eq!(next.list + next.details, 10.0);
}

#[test]
fn dragging_the_details_handle_leaves_the_sidebar_alone() {
    let config = ShellConfig::default();
    let next = with_inner_weights(config, &[4.0, 1.0]);
    assert_eq!((next.sidebar, next.list, next.details), (1.0, 4.0, 1.0));
}

#[test]
fn weights_a_split_cannot_lay_out_read_as_the_defaults() {
    let present = |config| FacetSnapshot {
        state: FacetState::Present(config),
        refreshing: false,
        revision: 0,
        pending: 0,
    };
    let broken = ShellConfig {
        sidebar: 0.0,
        ..ShellConfig::default()
    };
    assert_eq!(arrangement(&present(broken)), ShellConfig::default());
    let fine = ShellConfig {
        sidebar: 2.0,
        list: 1.0,
        details: 1.0,
    };
    assert_eq!(arrangement(&present(fine)), fine);
}

/// The header's buttons as the page renders them, in order, `!` after a disabled one.
fn header(wide: bool, can_back: bool, can_forward: bool) -> Vec<String> {
    fn app(props: (bool, bool, bool)) -> Element {
        rsx! {
            SidebarHeader {
                wide: props.0,
                can_back: props.1,
                can_forward: props.2,
                on_hide: |()| {},
                on_back: |()| {},
                on_forward: |()| {},
            }
        }
    }
    let mut dom = VirtualDom::new_with_props(app, (wide, can_back, can_forward));
    dom.rebuild_in_place();
    let html = dioxus_ssr::render(&dom);
    assert!(
        html.contains("part=\"nav-button-mark\"") && html.contains(APP_MARK),
        "the hide button carries the mark: {html}"
    );
    html.split("<button")
        .skip(1)
        .map(|button| {
            let tag = &button[..button.find('>').unwrap()];
            let name = tag
                .split("aria-label=\"")
                .nth(1)
                .and_then(|rest| rest.split('"').next())
                .unwrap();
            format!(
                "{name}{}",
                if tag.contains("data-disabled") {
                    "!"
                } else {
                    ""
                }
            )
        })
        .collect()
}

#[test]
fn the_docked_header_holds_the_racks_three_and_the_drawers_only_hide() {
    assert_eq!(
        header(true, true, false),
        ["Hide sidebar", BACK, "Forward!"]
    );
    assert_eq!(
        header(true, false, false),
        ["Hide sidebar", "Back!", "Forward!"]
    );
    assert_eq!(header(false, true, true), ["Hide sidebar"]);
}
