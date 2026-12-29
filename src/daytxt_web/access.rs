//! Node access, as a Settings section: what each cartridge micro declares it needs of this
//! device's node, and the operator's consent to it.
//!
//! Consent is the operator's alone. Every read and every change here goes through the
//! operator's port to the node ([`clay_node::Operator`]), which only this shell holds: a micro
//! is never handed it, and reaches the node only through its own egress, whose handles the node
//! re-mints as the grants here change. So this is one more native built-in, like the lifecycle
//! controls: it contributes a Settings section and publishes the panel that section opens.
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::EntryAccess;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cartridges_core::Permbind;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::protocol::SetCartridgeGrant;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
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
use clay_node::CartridgeAccess;
use clay_node::Operator;
use daytxt_core::InstalledMicro;
use daytxt_core::lifecycle::plain_name;
use dioxus::prelude::*;

const ID: &str = "dayframe.access";
const AUTHORITY: &str = "org.example.dayframe.access";
/// The one endpoint: the view the Settings section links.
const VIEW: &str = "view";
const SECTIONS_BINDING: &str = "sections";

/// The consent panel, published as [`VIEW`].
struct AccessView;

impl ComponentDecl for AccessView {
    const NAME: &'static str = VIEW;
}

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
                "title": "Node access",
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

/// The consent panel as a catalog entry, over the operator's port of the node this page holds.
/// Locked: consent cannot be disabled away, and it has no install datum.
pub(crate) fn micro(operator: Operator) -> InstalledMicro {
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(ID),
            Sidecar::new(ID, 1, manifest()).with_authority(AUTHORITY),
            move |id, resources, bindings| {
                factory(resources, id, manifest(), bindings, move |context| {
                    let operator = operator.clone();
                    async move {
                        context.publish::<AccessView>(move || {
                            // The panel is mounted in-process by the shell's details position,
                            // so the port stays on the host's side of every guest boundary.
                            use_context_provider(|| operator.clone());
                            rsx! { AccessPanel {} }
                        })?;
                        Ok(())
                    }
                })
            },
        )
    }
}

/// What the panel shows: every cartridge micro with what it declares and holds, and the node's
/// drawers, which a cartridge that declares drawer access can be granted one at a time.
struct Listed {
    cartridges: Vec<CartridgeAccess>,
    drawers: Vec<DrawerView>,
}

async fn list(operator: &Operator) -> Result<Listed, String> {
    let cartridges = operator
        .access()
        .await
        .map_err(|error| format!("reading what the cartridges are granted: {error:#}"))?;
    let drawers = operator
        .call(ListDrawers { capability: None })
        .await
        .map_err(|error| format!("listing this node's drawers: {error}"))?
        .drawers;
    Ok(Listed {
        cartridges,
        drawers,
    })
}

/// One thing the operator can grant a cartridge or withdraw from it.
struct Consent {
    /// What it is, in full: the name of its control.
    title: String,
    /// The same as a person compares it at a glance.
    shown: String,
    detail: String,
    grant: GrantKey,
    /// What granting writes.
    value: GrantBody,
    granted: bool,
}

/// The grants `access` declares a need for, one per declared permbind that is granted as a
/// whole, and one per drawer of the node for its declared drawer access.
fn consents(access: &CartridgeAccess, drawers: &[DrawerView]) -> Vec<Consent> {
    let granted = |key: &GrantKey| access.grants.iter().any(|record| &record.grant == key);
    let consent = |title: String, detail: String, grant: GrantKey, value: GrantBody| Consent {
        shown: title.clone(),
        title,
        detail,
        granted: granted(&grant),
        grant,
        value,
    };
    let mut consents = Vec::new();
    for permbind in access.permbinds.values() {
        match permbind {
            Permbind::UnstableDrawerSteward(steward) => consents.push(consent(
                "Every drawer".into(),
                steward.description.clone(),
                GrantKey::UnstableDrawerSteward,
                GrantBody::present(),
            )),
            Permbind::Method(method) => consents.push(consent(
                method.description.clone(),
                method.nsid.to_string(),
                GrantKey::Method(method.nsid.to_string()),
                GrantBody::present(),
            )),
            Permbind::Drawers(declared) => {
                // A drawer is granted at the most the cartridge declares it uses.
                let level = if declared.write.is_some() {
                    EntryAccess::Write
                } else {
                    EntryAccess::Read
                };
                // A cartridge that could edit the node's own documents could grant itself the rest.
                for view in drawers
                    .iter()
                    .filter(|view| view.realm_default || !view.system)
                {
                    // A drawer grant names the drawer by its node key as a document id.
                    let drawer = DocId::new(view.drawer.node().0);
                    let whole = view.drawer.to_string();
                    consents.push(Consent {
                        shown: if view.realm_default {
                            "Default drawer".into()
                        } else {
                            format!("Drawer {}", whole.chars().take(8).collect::<String>())
                        },
                        ..consent(
                            format!("Drawer {whole}"),
                            declared.description.clone(),
                            GrantKey::Drawer(drawer),
                            GrantBody::access(level.clone()),
                        )
                    });
                }
            }
            Permbind::Net(net) => {
                // Admission validated the host and port, so the target it names is the grant key.
                let target = net
                    .target()
                    .expect("an installed cartridge's network permbind names a valid target");
                consents.push(consent(
                    format!("Network {target}"),
                    net.description.clone(),
                    GrantKey::Net(target),
                    GrantBody::present(),
                ));
            }
            // The datum kinds a cartridge reads and writes narrow what a granted drawer
            // gives it; they are not granted on their own. An unknown need has no consent this
            // panel can give.
            Permbind::Datum(_) | Permbind::Unknown(_) => {}
        }
    }
    consents
}

#[component]
fn AccessPanel() -> Element {
    let operator = use_context::<Operator>();
    let mut listed = use_resource({
        let operator = operator.clone();
        move || {
            let operator = operator.clone();
            async move { list(&operator).await }
        }
    });
    let mut failure = use_signal(|| None::<String>);
    // A change is being written. The node re-mints a micro's handles after each grant, so the
    // controls are inert until the changes are in and the grants are read again.
    let mut changing = use_signal(|| false);
    let change = use_callback(move |changes: Vec<SetCartridgeGrant>| {
        let operator = operator.clone();
        changing.set(true);
        failure.set(None);
        spawn(async move {
            if let Err(error) = crate::shell::set_cartridge_grants(&operator, changes).await {
                failure.set(Some(format!("The grant was not changed: {error}")));
            }
            changing.set(false);
            listed.restart();
        });
    });

    let busy = changing();
    let body = match &*listed.read() {
        None => rsx! { p { role: "status", "Reading this node's grants…" } },
        Some(Err(error)) => rsx! { p { role: "alert", "{error}" } },
        Some(Ok(listed)) if listed.cartridges.is_empty() => rsx! {
            p { role: "status", "No micro on this node asks for access to it." }
        },
        Some(Ok(listed)) => rsx! {
            for access in &listed.cartridges {
                {cartridge(access, &listed.drawers, busy, change)}
            }
        },
    };
    rsx! {
        div { class: "flex flex-col gap-4",
            p { "A micro reaches this device's node only as far as you grant it here. Granting is yours alone: a micro can ask and cannot grant itself anything." }
            if let Some(problem) = failure() {
                p { role: "alert", "{problem}" }
            }
            {body}
        }
    }
}

/// One cartridge: what it holds, and a control for each thing it can be granted.
fn cartridge(
    access: &CartridgeAccess,
    drawers: &[DrawerView],
    busy: bool,
    change: Callback<Vec<SetCartridgeGrant>>,
) -> Element {
    let name = access.cartridge_id.name.clone();
    let consents = consents(access, drawers);
    let set = |consent: &Consent, value: Option<GrantBody>| SetCartridgeGrant {
        cartridge_id: access.cartridge_id.clone(),
        grant: consent.grant.clone(),
        value,
    };
    // Everything the cartridge declares as a whole. A drawer is granted by name, one at a time.
    // The drawer steward goes last so the follower's document handle appears only once the whole
    // batch is granted.
    let mut everything: Vec<_> = consents
        .iter()
        .filter(|consent| !consent.granted && !matches!(consent.grant, GrantKey::Drawer(_)))
        .map(|consent| set(consent, Some(consent.value.clone())))
        .collect();
    everything.sort_by_key(|change| change.grant == GrantKey::UnstableDrawerSteward);
    rsx! {
        section { key: "{access.cartridge_id}", class: "flex flex-col gap-1 -mr-2", "aria-label": "Node access of {name}",
            div { class: "flex items-baseline gap-4",
                h3 { class: "min-w-0 flex-1 text-lg", "{plain_name(&name)} "
                    small { class: "break-words text-foreground-muted", "{name}" }
                }
                if !everything.is_empty() {
                    Button {
                        variant: ButtonVariant::Ghost,
                        label: format!("Grant {name} everything it declares"),
                        disabled: busy,
                        onclick: move |()| change.call(everything.clone()),
                        "Grant all"
                    }
                }
            }
            ul { class: "flex flex-col gap-1 list-none",
                for consent in consents {
                    li { key: "{consent.grant:?}", class: "flex items-baseline gap-4",
                        {
                            let label = if consent.granted {
                                format!("Withdraw from {name}: {}", consent.title)
                            } else {
                                format!("Grant {name}: {}", consent.title)
                            };
                            // Withdrawing writes no value.
                            let toggle = set(&consent, (!consent.granted).then(|| consent.value.clone()));
                            rsx! {
                                div { class: "min-w-0 flex-1",
                                    "{consent.shown} "
                                    small { class: "break-words text-foreground-muted",
                                        "{consent.detail}"
                                        if consent.granted { " · granted" }
                                    }
                                }
                                Button {
                                    variant: ButtonVariant::Ghost,
                                    label,
                                    disabled: busy,
                                    onclick: move |()| change.call(vec![toggle.clone()]),
                                    if consent.granted { "Withdraw" } else { "Grant" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
