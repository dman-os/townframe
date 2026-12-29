//! Every order of presses, typing and resizing, with the node answering out of order.
//!
//! The port here answers from memory and in virtual time. It stands in for the node only so that
//! thousands of orders can be run: what the node really answers is `screen`'s and
//! `browser::tests`' to show.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DatumListing;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::doc::ObservedDatum;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::ListedDoc;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::profile::VerificationStatus;
use clay_mdk::hooks::PresentationSlot;
use dioxus::prelude::*;
use futures::future::BoxFuture;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;

use crate::CompositionRuntime;
use crate::HostInputs;
use crate::Insets;
use crate::Renderer;
use crate::browser::document::main_note;
use crate::browser::micro::ID;
use crate::tests::shell_micro;

/// Notes in memory: a drawer the reader may write to and one they may not, over the same documents.
#[derive(Clone)]
struct Port(Arc<Mutex<Held>>);

struct Held {
    /// Each document's one note and its version.
    notes: BTreeMap<DocId, (u64, String)>,
    calls: BTreeMap<String, u64>,
}

fn drawer(name: u8) -> DrawerId {
    DrawerId::new(GroupKey([name; 32]))
}

fn version(clock: u64) -> DatumVersion {
    DatumVersion {
        heads: vec![ChangeHash([clock as u8; 32])],
        clock,
    }
}

impl Port {
    fn new() -> Self {
        let notes = (1..=3)
            .map(|name| (DocId::new([name; 32]), (1, format!("note {name}"))))
            .collect();
        Self(Arc::new(Mutex::new(Held {
            notes,
            calls: BTreeMap::new(),
        })))
    }

    fn calls(&self, method: &str) -> u64 {
        let held = self.0.lock().unwrap();
        held.calls.get(method).copied().unwrap_or_default()
    }
}

impl Held {
    fn listing(&self) -> DrawerViews {
        let docs: Vec<_> = self
            .notes
            .keys()
            .map(|doc| ListedDoc {
                doc: doc.clone(),
                kind: EntryKind::Owned,
                state: EntryState::Listed,
            })
            .collect();
        let view = |name, standing| DrawerView {
            drawer: drawer(name),
            title: None,
            standing,
            permitted: Default::default(),
            realm_default: name == 1,
            system: false,
            docs: docs.clone(),
        };
        DrawerViews {
            drawers: vec![
                view(1, Standing::Owner),
                view(
                    2,
                    Standing::Member {
                        level: MemberLevel::Read,
                    },
                ),
                view(3, Standing::Lapsed),
            ],
        }
    }

    fn page(&self) -> DatumPage {
        DatumPage {
            events: self
                .notes
                .iter()
                .map(|(doc, (clock, _))| DatumEvent::Datum {
                    revision: 1,
                    doc_id: doc.clone(),
                    datum_key: main_note(),
                    datum: ObservedDatum::Present {
                        doc_heads: version(*clock).heads,
                        version: version(*clock),
                    },
                })
                .collect(),
            through: 1,
            caught_up: true,
        }
    }

    /// The answer to `method`, or `None` where the node refuses.
    fn answer(&mut self, method: &str, body: &Value) -> Option<Value> {
        let count = self.calls.entry(method.to_owned()).or_default();
        *count += 1;
        let count = *count;
        let doc = || serde_json::from_value::<DocId>(body["docId"].clone()).unwrap();
        let answer = match method {
            "listDrawers" => serde_json::to_value(self.listing()),
            "mintDocCapability" | "mintHostCapability" => {
                return Some(json!({
                    "capabilityId": big_cabinet_core::authority::CapId::new_random(),
                    "object": "storm",
                    "rights": body["rights"],
                    "issuerId": "00000000-0000-7000-8000-000000000000",
                    "subject": null,
                }));
            }
            "createDrawer" => {
                serde_json::to_value(big_cabinet_core::drawer::service::DrawerHandle {
                    drawer: drawer(1),
                })
            }
            "pollDatums" => serde_json::to_value(self.page()),
            // One read in seven fails, so the pages of a failure are stormed too.
            "listDatums" if count.is_multiple_of(7) => return None,
            "listDatums" => {
                let (clock, _) = self.notes[&doc()];
                serde_json::to_value(DatumListing {
                    heads: version(clock).heads,
                    datums: [(main_note(), version(clock))].into(),
                    authors: BTreeMap::new(),
                })
            }
            "readDatums" => {
                let (clock, text) = &self.notes[&doc()];
                let read = DatumRead::Accepted {
                    value: crate::browser::document::note_value(text, None),
                    version: version(*clock),
                    authors: Vec::new(),
                };
                serde_json::to_value(DatumsRead {
                    heads: version(*clock).heads,
                    datums: [(main_note(), read)].into(),
                })
            }
            "createDoc" => serde_json::to_value(WriteReceipt {
                // Written below: until then it holds an empty note.
                doc_id: {
                    let name = u8::try_from(self.notes.len() + 1).unwrap();
                    let doc = DocId::new([name; 32]);
                    self.notes.insert(doc.clone(), (0, String::new()));
                    doc
                },
                heads: version(0).heads,
            }),
            "writeDatums" if count.is_multiple_of(3) => return None,
            "writeDatums" => {
                let set: BTreeMap<DatumKey, Value> =
                    serde_json::from_value(body["set"].clone()).unwrap();
                let note = self.notes.get_mut(&doc()).unwrap();
                note.0 += 1;
                note.1 = set[&main_note()]["value"].as_str().unwrap().to_owned();
                return Some(json!({}));
            }
            "listMembers" => {
                serde_json::to_value(big_cabinet_core::drawer::service::DrawerMembers {
                    drawer: drawer(1),
                    you: GroupKey([1; 32]),
                    members: vec![big_cabinet_core::drawer::service::MemberEntry {
                        proxy: GroupKey([1; 32]),
                        role: big_cabinet_core::anchoring::MemberRole::Owner,
                        standing: big_cabinet_core::drawer::service::MemberStanding::Owner,
                        removed_at: None,
                        profile_ref: None,
                        display_name: Some("Storm Owner".to_owned()),
                        verification: VerificationStatus::NotPresented,
                        identity_ref: None,
                        identity_did: None,
                    }],
                })
            }
            "listInvites" => {
                serde_json::to_value(big_cabinet_core::drawer::service::DrawerInvites {
                    invites: Vec::new(),
                })
            }
            "issueInvite" => {
                serde_json::to_value(big_cabinet_core::drawer::service::IssuedInvite {
                    invite_drawer: drawer(9),
                    invite_doc: DocId::new([9; 32]),
                    invite_link: "u-storm-link".to_owned(),
                    invite_url: Some("daytxt-unstable://invite#u-storm-link".to_owned()),
                })
            }
            // sometimes a node that has made none yet
            "describeProfile" => {
                serde_json::to_value(big_cabinet_core::drawer::service::DescribedProfile {
                    profile: (!count.is_multiple_of(2)).then(|| {
                        big_cabinet_core::drawer::service::OwnProfile {
                            did: "did:key:z6MkStorm".to_owned(),
                            doc: DocId::new([8; 32]),
                            display_name: Some("Storm Owner".to_owned()),
                            description: None,
                        }
                    }),
                })
            }
            "openInvite" | "submitInviteBid" => return None,
            "manageInvite" | "changeMembers" | "dismissDrawer" => return Some(json!({})),
            other => panic!("the browser called {other}"),
        };
        Some(answer.unwrap())
    }
}

impl RemoteXrpc for Port {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        let method = request
            .path
            .split('?')
            .next()
            .unwrap()
            .rsplit(['.', '/'])
            .next()
            .unwrap()
            .to_owned();
        let body = match &request.body {
            XrpcBody::Json(body) if !body.is_empty() => serde_json::from_slice(body).unwrap(),
            _ => Value::Null,
        };
        Box::pin(async move {
            // A caught-up poll waits for a change, and nothing here makes one.
            if method == "pollDatums" && body["after"].as_u64() == Some(1) {
                std::future::pending::<()>().await;
            }
            // Successive calls take 0 to 80 ms in no order, so a later one often answers first.
            let turn = self.0.lock().unwrap().calls.values().sum::<u64>();
            tokio::time::sleep(Duration::from_millis(turn * 37 % 81)).await;
            let answer = self.0.lock().unwrap().answer(&method, &body);
            let (status, body) = match answer {
                Some(answer) => (200_u16, answer),
                None => (500, json!({ "error": "storm" })),
            };
            Ok(XrpcResponse {
                status: status.try_into().unwrap(),
                headers: Default::default(),
                body: XrpcBody::Json(serde_json::to_vec(&body).unwrap()),
            })
        })
    }
}

/// The whole shell with the browser open, in a window the storm also resizes and closes over
/// itself. The composition runs in a `LocalSet` of its own, so a handler that started a task
/// itself would panic here as it does in a browser tab.
fn app(port: Port) -> Element {
    let mut ready = use_signal(|| None);
    let mut width = use_signal(|| 1280.0_f64);
    use_future(move || {
        let port = port.clone();
        async move {
            tokio::task::LocalSet::new()
                .run_until(async move {
                    let node = clay_node::RemoteComposition::open(port.clone(), port);
                    let mut host = crate::browser::BrowserHost::new(
                        Arc::new(|task| {
                            tokio::spawn(task);
                        }),
                        Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
                    );
                    host.invite_base_url = Some("daytxt-unstable://invite".to_owned());
                    let browser = crate::browser::micro(node.operator(), host);
                    let runtime = CompositionRuntime::new(
                        Arc::new(clay_store::MemoryStore::new()),
                        vec![shell_micro(), browser],
                    )
                    .await
                    .unwrap();
                    let mount = async {
                        let mut roots = runtime.roots.clone();
                        while runtime.roots.rows().unwrap().is_empty() {
                            roots.changed().await.unwrap();
                        }
                        let rows = runtime.roots.rows().unwrap();
                        let root = &rows[0];
                        ready.set(Some((
                            runtime.components.clone(),
                            root.links[root.value.content.index()].clone(),
                        )));
                        std::future::pending::<()>().await;
                    };
                    tokio::select! {
                        () = runtime.serve() => unreachable!("nothing stops the composition"),
                        () = mount => unreachable!("the mount waits for the test to end"),
                    }
                })
                .await;
        }
    });
    rsx! {
        button { onclick: move |_| width.set(390.0), "narrow" }
        button { onclick: move |_| width.set(1280.0), "wide" }
        if let Some((components, reference)) = ready() {
            Window { components, reference, width }
        }
    }
}

#[component]
fn Window(
    components: clay_dioxus::NativeComponents,
    reference: clay_mdk::Capability,
    width: Signal<f64>,
) -> Element {
    use_context_provider(|| components);
    use_context_provider(|| clay_mdk::host::LightDomStylesheets);
    let height = use_signal(|| 800.0).into();
    let insets = use_signal(Insets::default).into();
    let platform_back = use_signal(|| 0_u64);
    let can_back = use_signal(|| false);
    use_context_provider(|| HostInputs {
        width: width.into(),
        height,
        insets,
        platform_back,
        can_back,
        renderer: Renderer::Blitz,
        start: Some(ID.to_owned()),
    });
    rsx! { PresentationSlot { reference } }
}

#[test]
fn the_browser_survives_any_order_of_events_and_answers() {
    let port = Port::new();
    // The whole shell renders on every step, so a seed is short and there are many of them.
    dioxus_storm::Storm::with_props(app, port.clone())
        .steps(100)
        .run_seeds(0..64);
    // A storm that never got as far as a note proves nothing about one.
    for method in ["createDrawer", "readDatums", "writeDatums"] {
        assert!(port.calls(method) > 0, "the storm never called {method}");
    }
}
