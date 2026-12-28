//! The micro lifecycle controls, as a Settings section.
//!
//! Enabling, disabling and retrying micros, and the installation errors, are the composition's
//! own business: the supervisor and the install documents are not reachable from a micro's
//! `Context`. So the composition links one more built-in micro, [`micro`], whose only job is to
//! contribute a Settings section (a manifest-declared row, so it is listed while the micro is
//! stopped) and publish the presentation that section attaches. That presentation is mounted
//! in-process by the shell's details position, so it reads the [`CompositionRuntime`] from the
//! Dioxus context [`Application`](crate::Application) provides, the same way the shell reads
//! its `HostInputs`.
use std::collections::BTreeSet;
use std::rc::Rc;

use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_host::MicroId as SupervisorId;
use clay_host::MicroState;
use clay_mdk::Access;
use clay_mdk::BindingResolution;
use clay_mdk::ComponentDecl;
use clay_mdk::ContributionDeclaration;
use clay_mdk::Endpoint;
use clay_mdk::Entrypoints;
use clay_mdk::LexRef;
use clay_mdk::LinkDeclaration;
use clay_mdk::MicroId;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::Request;
use clay_mdk::Sidecar;
use clay_mdk::host::factory;
use dioxus::prelude::*;

use crate::CompositionRuntime;
use crate::InstalledMicro;

pub const ID: &str = "dayframe.lifecycle";
const AUTHORITY: &str = "org.example.dayframe.lifecycle";
/// The one endpoint: the view the Settings section links.
const VIEW: &str = "view";

/// The lifecycle controls' one presentation, published as [`VIEW`].
struct LifecycleView;

impl ComponentDecl for LifecycleView {
    const NAME: &'static str = VIEW;
}
const SECTIONS_BINDING: &str = "sections";

fn manifest() -> MicroManifest {
    MicroManifest {
        entrypoints: Entrypoints::micro_client(),
        endpoints: [(
            VIEW.into(),
            Endpoint::View {
                props: None,
                implements: None,
                parts: vec![],
            },
        )]
        .into(),
        requires: vec![],
        configuration_requests: vec![],
        schemas: vec![],
        schema_requests: vec![],
        collection_contracts: vec![],
        collection_requests: vec![Request {
            binding: SECTIONS_BINDING.into(),
            contract: LexRef::literal(micro_settings_manifest::SECTIONS),
            access: Some(Access::Write),
            necessity: Necessity::Required,
            resolution: BindingResolution::Configured,
            min_revision: None,
        }],
        contributions: vec![ContributionDeclaration {
            id: "section".into(),
            binding: SECTIONS_BINDING.into(),
            key: ID.into(),
            value: serde_json::json!({
                "title": "Micro lifecycle",
                "detail": clay_mdk::Link::at(0),
            }),
            links: vec![LinkDeclaration {
                index: 0,
                endpoint: VIEW.into(),
            }],
        }],
        extra: Default::default(),
    }
}

/// The lifecycle controls as a catalog entry. Locked: the controls cannot disable themselves
/// away, and they have no install datum.
pub fn micro() -> InstalledMicro {
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(ID),
            Sidecar::new(ID, 1, manifest()).with_authority(AUTHORITY),
            |id, resources, bindings| {
                factory(resources, id, manifest(), bindings, |context| async move {
                    context.publish::<LifecycleView>(|| rsx! { LifecyclePanel {} })?;
                    Ok(())
                })
            },
        )
    }
}

/// Every micro's state with enable/disable/retry controls, and the installation errors.
#[component]
fn LifecyclePanel() -> Element {
    let shell = use_context::<CompositionRuntime>();
    // The lifecycle shows the supervisor's states: re-render when any of them changes.
    let mut states = use_signal(|| 0_u64);
    use_future({
        let supervisor = Rc::clone(&shell.supervisor);
        move || {
            let mut changes = supervisor.changes();
            async move {
                while changes.changed().await.is_ok() {
                    states += 1;
                }
            }
        }
    });
    let _: u64 = states();
    let mut failure = use_signal(|| None::<String>);
    // Micros whose toggle is being written; the button is inert until the datum is stored.
    let mut toggling = use_signal(BTreeSet::<MicroId>::new);
    use_future({
        let failures = shell.lifecycle_failures();
        move || {
            let mut failures = failures.clone();
            async move {
                while failures.changed().await.is_ok() {
                    failure.set(failures.borrow_and_update().clone());
                }
            }
        }
    });

    rsx! {
        div { class: "flex flex-col gap-4",
            p { "What is on here, and how it is set up, is kept on this device and not shared with your others." }
            for error in shell.installation_errors.clone() {
                p { key: "install-{error}", role: "status", "Package installation failed: {error}" }
            }
            if let Some(problem) = failure() {
                p { role: "alert", "{problem}" }
            }
            ul { class: "list-none flex flex-col gap-1 -mr-2",
                for micro in shell.micros().to_vec() {
                    {
                        let state = shell.state(&micro);
                        let runtime = shell.clone();
                        let toggle = micro.clone();
                        // The button follows what the user asked for, not the supervisor's state,
                        // which lags it while a close is in flight.
                        let wanted = shell.is_enabled(&micro);
                        let locked = shell.is_locked(&micro);
                        // Labels show the plug name, never the namespace DID.
                        let name = micro.name().to_owned();
                        let verb = if wanted { "Disable" } else { "Enable" };
                        let busy = toggling.read().contains(&micro);
                        let retry = matches!(state, MicroState::Faulted(_)).then(|| {
                            (Rc::clone(&shell.supervisor), SupervisorId::from(&micro))
                        });
                        rsx! {
                            li { key: "{micro}", class: "flex items-baseline gap-4",
                                div { class: "min-w-0 flex-1",
                                    "{plain_name(&name)} "
                                    small { class: "break-words text-foreground-muted",
                                        "{name} · "
                                        span { role: "status", "aria-label": "{name} runtime", "{state_text(&state)}" }
                                    }
                                }
                                if locked {
                                    small { class: "px-2 text-foreground-muted", "always on" }
                                } else {
                                    if let Some((supervisor, micro)) = retry {
                                        Button {
                                            variant: ButtonVariant::Ghost,
                                            label: format!("Retry {name} micro"),
                                            onclick: move |()| supervisor.retry(&micro),
                                            "Retry"
                                        }
                                    }
                                    Button {
                                        variant: ButtonVariant::Ghost,
                                        label: format!("{verb} {name} micro"),
                                        disabled: busy,
                                        onclick: move |()| {
                                            let runtime = runtime.clone();
                                            let micro = toggle.clone();
                                            toggling.write().insert(micro.clone());
                                            spawn(async move {
                                                runtime.set_enabled(&micro, !wanted).await;
                                                toggling.write().remove(&micro);
                                            });
                                        },
                                        "{verb}"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// A micro's name as a person says it: `dayframe.theme-lab` is Theme lab. The whole of it stands
/// beside it wherever two micros could be mistaken for each other.
pub fn plain_name(micro: &str) -> String {
    let last = micro.rsplit('.').next().unwrap_or(micro);
    let words = last.replace(['-', '_'], " ");
    let mut letters = words.chars();
    letters.next().map_or_else(String::new, |first| {
        first.to_uppercase().chain(letters).collect()
    })
}

fn state_text(state: &MicroState) -> String {
    match state {
        MicroState::Disabled => "off".into(),
        MicroState::Idle => "ready".into(),
        MicroState::Blocked(on) => format!("waiting for {}", on.join(", ")),
        MicroState::Unconfigured(missing) => format!("needs configuration: {}", missing.join(", ")),
        MicroState::Initializing => "starting".into(),
        MicroState::Active => "running".into(),
        MicroState::Closing => "stopping".into(),
        MicroState::Faulted(problem) => format!("failed: {problem}"),
    }
}
