use super::*;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_mdk::hooks::Stylesheet;

#[component]
pub(super) fn Library(address: String, drawer: DrawerRef, theme: AppliedTheme) -> Element {
    let session = use_context::<CompositionRuntime>().navigation.unwrap();
    let mut allowed = use_signal(|| false);
    let mut name = use_signal(String::new);
    let mut busy = use_signal(|| false);
    let mut message = use_signal(|| None::<Result<String, String>>);
    let mut revision = use_signal(|| 0u64);
    let mut result = use_signal(|| None);
    use_resource({
        let drawer = drawer.clone();
        let session = session.clone();
        move || {
            let session = session.clone();
            let drawer = drawer.clone();
            let location = Location::from_fragment(&address).unwrap();
            async move {
                if !allowed() {
                    return;
                }
                let generation = revision();
                let snapshot = session.themes(&drawer, &location).await;
                let readable = snapshot.is_ok();
                result.set(Some((generation, snapshot)));
                if readable {
                    let error = session.access_loss(&drawer).await;
                    result.set(Some((generation, Err(error))));
                }
            }
        }
    });
    let save = {
        let theme = theme.clone();
        let drawer = drawer.clone();
        move |()| {
            if busy() {
                return;
            }
            busy.set(true);
            let css = theme.current();
            let title = name();
            let drawer = drawer.clone();
            let session = session.clone();
            spawn(async move {
                let saved = async {
                    session
                        .save_theme(&drawer, title, css?, &fresh_command("theme"))
                        .await
                        .map_err(|e| e.to_string())?;
                    name.set(String::new());
                    revision += 1;
                    Ok("Theme saved.".to_owned())
                }
                .await;
                message.set(Some(saved));
                busy.set(false);
            });
        }
    };
    rsx! {
        div { class: "ct-drawers",
            Stylesheet { css: include_str!("../styles.css") }
            section { "part": "drawers-body", "aria-label": "Theme library",
                p { "Drawer {drawer.drawer}" }
                if !allowed() {
                    p { "Read this view and its themes from the named drawer? This will not change your profile or appearance." }
                    Button { onclick: move |()| allowed.set(true), "Read themes" }
                } else {
                    if let Some(status) = message() {
                        match status {
                            Ok(text) => rsx! { p { role: "status", "{text}" } },
                            Err(text) => rsx! { p { role: "alert", "{text}" } },
                        }
                    }
                    match &*result.read() {
                        Some((generation, Ok(themes))) if *generation == revision() => rsx! {
                            p { "Saving shares the current stylesheet with this drawer’s readers. Light and Dark mode stay local." }
                            label { "Theme name"
                                input { "part": "people-input", value: "{name}", disabled: busy(), oninput: move |event| name.set(event.value()) }
                            }
                            div { "part": "drawers-actions",
                                Button { disabled: busy() || name().trim().is_empty(), onclick: save, "Save current theme" }
                                Button { variant: ButtonVariant::Ghost, disabled: busy(), onclick: move |()| revision += 1, "Refresh themes" }
                            }
                            if themes.is_empty() { p { "No themes in this drawer yet." } }
                            for item in themes {
                                h2 { "{item.title}" }
                                if item.css.is_empty() { p { "Default appearance · no custom CSS" } }
                                else { pre { style: "white-space:pre-wrap;overflow-wrap:anywhere", "{item.css}" } }
                                div { "part": "drawers-actions",
                                    Button { variant: ButtonVariant::Outline, disabled: busy(),
                                        label: format!("Apply {}", item.title),
                                        onclick: {
                                            let theme = theme.clone();
                                            let css = item.css.clone();
                                            move |()| {
                                                if busy() { return; }
                                                busy.set(true);
                                                let theme = theme.clone();
                                                let css = css.clone();
                                                spawn(async move {
                                                    message.set(Some(theme.apply(css).await.map(|()| "Theme applied.".into())));
                                                    busy.set(false);
                                                });
                                            }
                                        }, "Apply"
                                    }
                                }
                            }
                        },
                        Some((_, Err(error))) => rsx! {
                            p { role: "alert", "{error}" }
                            Button { onclick: move |()| revision += 1, "Retry" }
                        },
                        _ => rsx! { p { role: "status", "Reading themes…" } },
                    }
                }
            }
        }
    }
}
