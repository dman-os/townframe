//! The browser's read-only Node section. Only the in-process presentation holds the operator
//! port. Its Settings row contains a title and a view link, never a snapshot of the node.
use std::collections::BTreeMap;
use std::time::Duration;

use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::Standing;
use big_dispatch_core::node::GetNodeInfo;
use big_dispatch_core::node::ListAnchorships;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_mdk::ComponentDecl;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroId;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use clay_mdk::hooks::Stylesheet;
use clay_mdk::host::factory;
use clay_node::Operator;
use data_encoding::HEXLOWER;
use daytxt_core::InstalledMicro;
use dioxus::prelude::*;
use micro_settings_manifest::Section;
use micro_settings_manifest::SettingsSections;

struct Node;

impl PackageDecl for Node {
    const ID: &'static str = "dayframe.node";
    const VERSION: u32 = 1;
    const AUTHORITY: &'static str = "org.example.dayframe.node";
}

struct NodeView;

impl ComponentDecl for NodeView {
    const NAME: &'static str = "view";
    const PARTS: &'static [&'static str] = &["node-settings", "node-row", "node-group"];
}

pub(crate) fn micro(operator: Operator) -> InstalledMicro {
    let manifest = ManifestBuilder::new()
        .view::<NodeView>()
        .writes::<SettingsSections>("sections", Necessity::Required)
        .contributes::<SettingsSections>("section", Node::ID, |at| Section {
            title: "Node".into(),
            detail: at.own::<NodeView>(),
        })
        .build();
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(Node::ID),
            Sidecar::of::<Node>(manifest.clone()),
            move |id, resources, bindings| {
                let operator = operator.clone();
                factory(resources, id, manifest.clone(), bindings, move |context| {
                    let operator = operator.clone();
                    async move {
                        context.publish::<NodeView>(move || {
                            use_context_provider(|| operator.clone());
                            rsx! { NodePanel {} }
                        })?;
                        Ok(())
                    }
                })
            },
        )
    }
}

// Keep only display values across refreshes. In particular, the operator replies contain node
// tickets, device cards, private agreement references and realm IDs that are not UI state.
#[derive(PartialEq)]
struct Snapshot {
    device: String,
    mother: Option<Mother>,
    transport: &'static str,
    relays: Vec<String>,
    agreements: Vec<(String, &'static str)>,
    connections: Vec<(String, String)>,
}

#[derive(PartialEq)]
struct Mother {
    id: String,
    connected: bool,
    auto_anchor: bool,
    connect_on_boot: bool,
}

fn short(id: &str) -> String {
    // Node and device IDs are 32 bytes in lowercase hex.
    format!("{}…{}", &id[..8], &id[id.len() - 6..])
}

fn drawer_name(id: DrawerId) -> String {
    // Use the same label as Drawers, without looking at any of its documents.
    format!("Drawer {:.8}", id.to_string())
}

async fn snapshot(operator: &Operator) -> Result<Snapshot, ()> {
    let info = operator.call(GetNodeInfo {}).await.map_err(|_| ())?;
    let mut view = Snapshot {
        device: short(&info.node_id),
        mother: None,
        transport: "No network configured",
        relays: Vec::new(),
        agreements: Vec::new(),
        connections: Vec::new(),
    };
    let Some(peers) = info.peers else {
        return Ok(view);
    };
    view.transport = if peers.online { "Online" } else { "Offline" };
    // Never display userinfo, a query string or a fragment from a configured URL.
    view.relays = peers
        .relays
        .iter()
        .map(|url| {
            web_sys::Url::new(url)
                .expect("the worker parsed the relay URL")
                .origin()
        })
        .collect();
    let Some(mother) = info.default_mother else {
        return Ok(view);
    };
    let is_node = |c: &big_dispatch_core::node::PeerConnectionInfo| {
        c.scope == "node" && c.local == info.node_id && c.peer == mother.node_id
    };
    view.mother = Some(Mother {
        id: short(&mother.node_id),
        connected: peers.connections.iter().any(is_node),
        auto_anchor: mother.auto_anchor,
        connect_on_boot: mother.connect_on_boot,
    });
    let host = HEXLOWER
        .decode(mother.node_id.as_bytes())
        .expect("node id is hexadecimal");
    let mut hosted = std::collections::BTreeSet::new();
    let records = operator.call(ListAnchorships {}).await.map_err(|_| ())?;
    if !records.anchorships.is_empty() {
        let visible: BTreeMap<_, _> = operator
            .call(ListDrawers { capability: None })
            .await
            .map_err(|_| ())?
            .drawers
            .into_iter()
            .filter(|d| !d.realm_default && d.standing == Standing::Owner)
            .map(|d| (d.drawer.drawer, d.drawer))
            .collect();
        for entry in records.anchorships {
            let a = entry.anchorship;
            let Some(drawer) = visible.get(&a.drawer.drawer) else {
                continue;
            };
            if a.counterparty.0 != host.as_slice() {
                continue;
            }
            if let Some(status) = daytxt_core::browser::request_status(&a, drawer, None) {
                // Several requests can name one drawer: an old ended agreement must
                // not hide a newer active one, or count a connection twice.
                hosted.insert(a.drawer.drawer);
                view.agreements.push((drawer_name(a.drawer.drawer), status));
            }
        }
    }
    for c in peers.connections {
        let scope = if is_node(&c) {
            "Mother node".to_owned()
        } else if let Some(drawer) = c
            .drawer
            .filter(|d| c.scope == "realm" && hosted.contains(d))
        {
            drawer_name(drawer)
        } else {
            continue;
        };
        let direction = match c.direction.as_str() {
            "incoming" => "Incoming",
            "outgoing" => "Outgoing",
            _ => "Unknown",
        };
        view.connections
            .push((scope, format!("{direction} · {}", short(&c.peer))));
    }
    view.agreements.sort_unstable();
    Ok(view)
}

#[component]
fn NodePanel() -> Element {
    let operator = use_context::<Operator>();
    let mut state = use_signal(|| None);
    // Dioxus cancels the task (and the host timer) when the section unmounts. Never overlap
    // reads or leave a stale Connected indication when a refresh fails.
    use_future(move || {
        let operator = operator.clone();
        async move {
            loop {
                let next = Some(snapshot(&operator).await);
                let changed = *state.peek() != next;
                if changed {
                    state.set(next);
                }
                crate::shell::web_sleep(Duration::from_secs(3)).await;
            }
        }
    });
    let current = state.read();
    match &*current {
        None => rsx! { p { role: "status", "Reading node status…" } },
        Some(Err(())) => rsx! { p { role: "alert", "Node status is unavailable. Trying again…" } },
        Some(Ok(view)) => render(view),
    }
}

fn row(name: &str, value: &str) -> Element {
    rsx! {
        div { "part": "node-row",
            dt { "{name}" }
            dd { "{value}" }
        }
    }
}

fn group(title: &str, rows: Element) -> Element {
    rsx! {
        section { "part": "node-group", "aria-label": "{title}",
            h3 { "{title}" }
            Card { CardContent { dl { {rows} } } }
        }
    }
}

fn render(view: &Snapshot) -> Element {
    let on = |flag| if flag { "On" } else { "Off" };
    let active = view
        .agreements
        .iter()
        .filter(|(_, s)| *s == "Active")
        .count();
    let requested = view
        .agreements
        .iter()
        .filter(|(_, s)| *s == "Requested")
        .count();
    rsx! {
        section { "part": "node-settings", "aria-label": "This node",
            Stylesheet { css: include_str!("node.css") }
            {group("This device", rsx! {
                {row("Node ID", &view.device)}
                {row("Browser storage", "Persistent")}
            })}
            {group("Default mother", rsx! {
                if let Some(mother) = &view.mother {
                    {row(&mother.id, if mother.connected { "Connected" } else { "Disconnected" })}
                    {row("Connect on startup", on(mother.connect_on_boot))}
                    {row("Automatic hosting", on(mother.auto_anchor))}
                } else {
                    {row("Hosting", "No default mother")}
                }
            })}
            {group("Transport", rsx! {
                {row("Iroh network", view.transport)}
                for relay in &view.relays {
                    {row("Relay", relay)}
                }
            })}
            if view.mother.is_some() {
                {group("Drawer hosting", rsx! {
                    if view.agreements.is_empty() {
                        {row("Agreements", "None yet")}
                    } else {
                        {row("Agreements", &format!("{active} active · {requested} requested"))}
                        for (drawer, status) in &view.agreements {
                            {row(drawer, status)}
                        }
                    }
                })}
                {group("Connections", rsx! {
                    if view.connections.is_empty() {
                        {row("Live sessions", "None")}
                    }
                    for (name, peer) in &view.connections {
                        {row(name, peer)}
                    }
                })}
                p { "An active agreement means the mother accepted hosting. It does not confirm delivery of an edit." }
            }
        }
    }
}
