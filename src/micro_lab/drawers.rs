//! Read-only listing for the Lab micro's host-bound drawer scope on Keyline drawers.
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Status;
use clay_mdk::ClientError;
use dioxus::prelude::*;

#[cfg(any(test, target_os = "wasi"))]
mod wire {
    use big_cabinet_core::drawer::service::ListDrawers;
    use clay_mdk::method_core::Method;
    use clay_mdk::method_core::XrpcMethod;

    // The host binds the service-side capability. An empty braced struct encodes no GET
    // parameters; the guest never holds the credential or supplies a drawer filter.
    #[derive(serde::Serialize, serde::Deserialize)]
    pub(super) struct List {}

    impl Method for List {
        type Output = <ListDrawers as Method>::Output;
        type Error = <ListDrawers as Method>::Error;
        const XRPC: XrpcMethod = ListDrawers::XRPC;
    }
}

/// Only these display strings reach the panel. A transport or domain error can carry an
/// untrusted reply body, so neither its Display nor its Debug form is suitable for the view.
#[derive(Clone, Copy)]
struct Notice {
    title: &'static str,
    message: &'static str,
}

impl From<ClientError<DrawersError>> for Notice {
    fn from(error: ClientError<DrawersError>) -> Self {
        match error {
            ClientError::Method(DrawersError::Denied) => Self {
                title: "Access denied",
                message: "Lab does not have permission to list drawers in this scope.",
            },
            ClientError::Transport { .. } => Self {
                title: "Drawers unavailable",
                message: "This host cannot connect Lab to a node.",
            },
            ClientError::Method(_) => Self {
                title: "Drawers unavailable",
                message: "The node could not list drawers. Refresh to try again.",
            },
        }
    }
}

type Listing = Result<DrawerViews, Notice>;

fn standing_label(standing: Standing) -> &'static str {
    match standing {
        Standing::Owner => "Owner",
        Standing::Member {
            level: MemberLevel::Edit,
        } => "Member (Edit)",
        Standing::Member {
            level: MemberLevel::Read,
        } => "Member (Read)",
        Standing::Lapsed { .. } => "Lapsed",
    }
}

#[component]
pub(super) fn Drawers(close: Callback<()>) -> Element {
    #[cfg(target_os = "wasi")]
    let mut listing = {
        let context = use_context::<clay_mdk::Context>();
        use_resource(move || {
            let context = context.clone();
            async move { context.call(wire::List {}).await.map_err(Notice::from) }
        })
    };
    // This build links the in-process MDK, whose node transport is unimplemented. Do not
    // attempt a call here; this is not an empty result or a decision about drawer grants.
    #[cfg(not(target_os = "wasi"))]
    let mut listing = use_resource(|| async {
        Err(Notice {
            title: "Drawers unavailable",
            message: "This version of Lab has no node connection.",
        })
    });

    let (loading, body) = listing.with(|value| (value.is_none(), contents(value.as_ref())));
    rsx! {
        PanelPage { app_bar: rsx! {
            AppBar {
                title: "Drawers",
                leading: rsx! { Button { variant: ButtonVariant::Ghost, onclick: close, "Back" } },
                trailing: rsx! {
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Refresh drawers",
                        disabled: loading,
                        onclick: move |()| {
                            // Do not keep showing old scope data while the fresh query runs.
                            listing.clear();
                            listing.restart();
                        },
                        "Refresh"
                    }
                },
            }
        },
            div { class: "p-4", {body} }
        }
    }
}

fn contents(listing: Option<&Listing>) -> Element {
    match listing {
        None => rsx! { p { role: "status", "Loading drawers…" } },
        Some(Err(notice)) => rsx! {
            Alert { status: Status::Warning, title: notice.title, "{notice.message}" }
        },
        Some(Ok(list)) if list.drawers.is_empty() => rsx! {
            p { role: "status", "No drawers in this scope." }
        },
        Some(Ok(list)) => rsx! {
            ul { class: "flex flex-col gap-2 list-none", "aria-label": "Drawers in this scope",
                for view in &list.drawers {
                    li { key: "{view.drawer.drawer}",
                        Card { CardContent {
                            h3 { class: "break-all", "{view.drawer.drawer}" }
                            p { "Standing: {standing_label(view.standing)}" }
                            p { class: "break-all", "Descriptor: {view.drawer.descriptor}" }
                        } }
                    }
                }
            }
        },
    }
}

#[cfg(all(test, not(target_os = "wasi")))]
mod tests {
    use super::*;
    use big_cabinet_core::DocId;
    use big_cabinet_core::drawer::GroupKey;
    use big_cabinet_core::drawer::node::DrawerId;
    use big_cabinet_core::drawer::node::DrawerRef;
    use big_cabinet_core::drawer::views::DrawerView;
    use clay_mdk::method_core::HttpMethod;
    use clay_mdk::method_core::Method;

    #[test]
    fn the_guest_sends_a_parameterless_drawer_get() {
        assert_eq!(wire::List::XRPC.method, HttpMethod::Get);
        assert_eq!(
            wire::List::XRPC.nsid,
            "org.example.daybook.drawers.listDrawers"
        );
        assert_eq!(serde_urlencoded::to_string(wire::List {}).unwrap(), "");
    }

    fn html(answer: Option<Listing>) -> String {
        let mut dom =
            VirtualDom::new_with_props(|answer: Option<Listing>| contents(answer.as_ref()), answer);
        dom.rebuild_in_place();
        dioxus_ssr::render(&dom)
    }

    #[test]
    fn loading_and_empty_are_not_denials_or_failures() {
        assert!(html(None).contains("Loading drawers"));
        assert!(
            html(Some(Ok(DrawerViews { drawers: vec![] }))).contains("No drawers in this scope.")
        );
        for (error, message) in [
            (ClientError::Method(DrawersError::Denied), "Access denied"),
            (
                ClientError::transport("PRIVATE reply body: Denied", false),
                "This host cannot connect Lab to a node.",
            ),
            (
                ClientError::Method(DrawersError::Failed("PRIVATE path".into())),
                "The node could not list drawers",
            ),
        ] {
            let page = html(Some(Err(error.into())));
            assert!(page.contains("role=\"alert\""), "{page}");
            assert!(page.contains(message), "{page}");
            assert!(
                !page.contains("No drawers") && !page.contains("PRIVATE"),
                "{page}"
            );
        }
    }

    #[test]
    fn the_listing_shows_the_returned_drawer_id_descriptor_and_standing() {
        let drawer_id = DrawerId::new(GroupKey([7; 32]));
        let descriptor = DocId::new([9; 32]);
        let id = drawer_id.to_string();
        let descriptor_id = descriptor.to_string();
        let page = html(Some(Ok(DrawerViews {
            drawers: vec![DrawerView {
                drawer: DrawerRef {
                    drawer: drawer_id,
                    descriptor,
                },
                standing: Standing::Member {
                    level: MemberLevel::Read,
                },
                realm_default: false,
                docs: vec![],
            }],
        })));
        for detail in [
            id.as_str(),
            "Standing: Member (Read)",
            descriptor_id.as_str(),
        ] {
            assert!(page.contains(detail), "{detail} missing: {page}");
        }
        assert!(!page.contains("No drawers"));
    }

    #[test]
    fn in_process_scoped_drawers_reports_unavailable_without_a_node_transport() {
        fn open() -> Element {
            let experiment = crate::EXPERIMENTS
                .iter()
                .find(|entry| entry.title == "Drawers")
                .expect("the Lab offers Drawers");
            (experiment.open)(Callback::new(|()| {}))
        }
        let mut dom = VirtualDom::new(open);
        dom.rebuild_in_place();
        dom.render_immediate(&mut dioxus_core::NoOpMutations);
        let page = dioxus_ssr::render(&dom);
        assert!(
            page.contains("This version of Lab has no node connection."),
            "{page}"
        );
        assert!(!page.contains("No drawers"));
    }
}
