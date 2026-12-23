use super::*;
use crate::Access;
use crate::BindingResolution;
use crate::CollectionDecl;
use crate::ComponentDecl;
use crate::Endpoint;
use crate::Entrypoints;
use crate::Link;
use crate::Necessity;
use crate::Registration;
use crate::Request;
use crate::RootRow;
use crate::SHELL_ROOTS;
use crate::Sidecar;
use clay_collection::LexRef;
use clay_collection::ReplicaId;
use clay_guest_session::capabilities::Contract;
use clay_guest_session::capabilities::PublicationEndpoint;
use clay_guest_session::collections::bytes_registrations;
use clay_host::CollectionContract;
use clay_host::ConfiguredMicro;
use clay_host::MicroState;
use clay_host::Requirement;
use clay_host::StartError;
use clay_host::Supervisor;
use dioxus_core::Element;
use dioxus_core::VNode;
use std::cell::Cell;
use std::num::NonZeroUsize;

const ROWS: &str = "org.example.clay.test#rows";
const INCREMENT: &str = "org.example.clay.test.calls.increment";

/// The test collection as a declaration.
struct Rows;

impl CollectionDecl for Rows {
    const NSID: &'static str = ROWS;
    type Key = String;
    type Value = String;
}

struct ViewPub;

impl ComponentDecl for ViewPub {
    const NAME: &'static str = "view";
}

struct DetailPub;

impl ComponentDecl for DetailPub {
    const NAME: &'static str = "detail";
}

struct UndeclaredPub;

impl ComponentDecl for UndeclaredPub {
    const NAME: &'static str = "undeclared";
}

fn rows() -> LexRef {
    LexRef::literal(ROWS)
}

fn blank() -> Element {
    VNode::empty()
}

/// One test micro's manifest-side declaration; `Rig::micro` pairs it with an `activate`.
/// The supervisor-side id of the built-in micro named `name`, the one its factory is given.
fn host_id(name: &str) -> clay_host::MicroId {
    clay_host::MicroId::new(crate::MicroId::local(name).as_str())
}

#[derive(Default)]
struct Spec {
    schema_requests: Vec<LexRef>,
    endpoints: BTreeMap<String, Endpoint>,
    requests: Vec<Request>,
    requires: Vec<Request>,
    bindings: CollectionBindings,
    eager: bool,
    requirements: BTreeMap<String, Requirement>,
}

#[test]
fn view_props_value_schema_admission_is_atomic() {
    let mut schemas = super::ValueSchemas::default();
    let valid = crate::ValueSchema::main(
        "org.example.cards.title",
        serde_json::json!({"type":"string"}),
        [],
    );
    let missing_contract = crate::ValueSchema::main(
        "org.example.cards.input",
        serde_json::json!({
            "type":"object", "required":["action"],"properties":{"action":{"type":"unknown"}}
        }),
        [],
    );
    assert!(schemas.admit(&[valid.clone(), missing_contract]).is_err());
    assert!(!schemas.contains(&valid.id));
    schemas.admit(std::slice::from_ref(&valid)).unwrap();
    let conflicting =
        crate::ValueSchema::main(valid.id.as_str(), serde_json::json!({"type":"boolean"}), []);
    assert!(schemas.admit(&[conflicting]).is_err());
}

#[test]
fn view_props_value_requires_real_tags_at_declared_paths() {
    use clay_guest_session::capabilities::PublicationEndpoint;
    use clay_guest_session::capabilities::RowAttachment;
    use clay_guest_session::values::ValueValidator;
    let schemas = super::ValueSchemas::default();
    let root = LexRef::literal("org.example.clay.shell#root");
    let links = [RowAttachment::Endpoint(PublicationEndpoint {
        micro: clay_host::MicroId::new("root"),
        publication: "presentation".into(),
        contract: Contract::Presentation,
    })];
    let record = |value| {
        ciborium::Value::Map(vec![
            ("title".into(), "Root".into()),
            ("content".into(), value),
        ])
    };
    let tag = ciborium::Value::Tag(43000, Box::new(0.into()));
    schemas
        .validate(&root, &record(tag.clone()), &links)
        .unwrap();
    let fake = ciborium::Value::Map(vec![
        ("$type".into(), crate::manifest::LINK_TYPE.into()),
        ("index".into(), 0.into()),
    ]);
    assert!(schemas.validate(&root, &record(fake), &links).is_err());
    let mut extra = record(tag.clone());
    extra.as_map_mut().unwrap().push(("other".into(), tag));
    assert!(schemas.validate(&root, &extra, &links).is_err());
    assert!(
        schemas
            .validate(&LexRef::literal("org.example.missing"), &0.into(), &[])
            .is_err()
    );
}

struct Rig {
    host: Host,
    resources: Resources,
}

impl Rig {
    fn new() -> Self {
        let host = Host::new();
        let resources = Resources::new(
            NativeComponents::new(&host),
            DocumentService::new(16),
            CollectionRegistry::new(ReplicaId::from_bytes([1; ReplicaId::LEN])),
            super::ValueSchemas::test_rows(false),
            [],
        );
        resources
            .collections
            .declare(
                CollectionContract {
                    id: rows(),
                    key_schema: LexRef::literal("org.example.clay.test#rowKey"),
                    value_schema: LexRef::literal("org.example.clay.test#rowValue"),
                },
                bytes_registrations(NonZeroUsize::new(64).unwrap(), [0, 0]),
            )
            .unwrap();
        Self { host, resources }
    }

    fn micro<Fut: Future<Output = Result<(), Error>> + 'static>(
        &self,
        id: &str,
        spec: Spec,
        activate: impl Fn(Context) -> Fut + 'static,
    ) -> ConfiguredMicro<CapabilityPublication> {
        let manifest = MicroManifest {
            entrypoints: Entrypoints::micro_client(),
            endpoints: spec.endpoints,
            requires: spec.requires,
            configuration_requests: vec![],
            schemas: vec![],
            schema_requests: spec.schema_requests,
            collection_contracts: vec![],
            collection_requests: spec.requests,
            contributions: vec![],
            extra: BTreeMap::new(),
        };
        manifest.validate().unwrap();
        ConfiguredMicro {
            identity: host_id(id),
            eager: spec.eager,
            enabled: true,
            requirements: spec.requirements,
            unresolved_bindings: Vec::new(),
            factory: factory(
                self.resources.clone(),
                crate::MicroId::local(id),
                manifest,
                spec.bindings,
                activate,
            ),
        }
    }
}

fn view(name: &str) -> (String, Endpoint) {
    (
        name.into(),
        Endpoint::View {
            props: None,
            implements: None,
            parts: vec![],
        },
    )
}

fn method(name: &str) -> (String, Endpoint) {
    (
        name.into(),
        Endpoint::Method {
            nsid: Nsid::literal(INCREMENT),
        },
    )
}

/// The binding name the test micros use for the `ROWS` collection.
const ROWS_BINDING: &str = "rows";

fn rows_request(access: Access, necessity: Necessity) -> Request {
    Request {
        binding: ROWS_BINDING.into(),
        contract: rows(),
        access: Some(access),
        necessity,
        resolution: BindingResolution::Configured,
        min_revision: None,
    }
}

fn writes_rows() -> Spec {
    Spec {
        eager: true,
        requests: vec![rows_request(Access::Write, Necessity::Required)],
        bindings: CollectionBindings::new([(
            ROWS_BINDING.to_owned(),
            BoundCollection::write(clay_collection::CollectionId::minted_for(&rows())),
        )]),
        ..Spec::default()
    }
}

fn reads_rows() -> Spec {
    Spec {
        requests: vec![rows_request(Access::Read, Necessity::Required)],
        bindings: CollectionBindings::new([(
            ROWS_BINDING.to_owned(),
            BoundCollection::read(clay_collection::CollectionId::minted_for(&rows())),
        )]),
        ..Spec::default()
    }
}

async fn in_local_set<T>(future: impl Future<Output = T>) -> T {
    tokio::task::LocalSet::new().run_until(future).await
}

fn titles(collection: &Collection<String, String>) -> Vec<(String, String)> {
    collection
        .rows()
        .unwrap()
        .iter()
        .map(|row| (row.key.clone(), row.value.clone()))
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn declared_presentations_are_published_by_name_and_leased() {
    in_local_set(async {
        let rig = Rig::new();
        let micro = rig.micro(
            "native.shelf",
            Spec {
                endpoints: [
                    view("view"),
                    (
                        "detail".into(),
                        Endpoint::View {
                            props: None,
                            implements: None,
                            parts: vec!["title".into()],
                        },
                    ),
                ]
                .into(),
                ..Spec::default()
            },
            |context| async move {
                context.publish::<ViewPub>(blank)?;
                context.publish::<DetailPub>(blank)?;
                Ok(())
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [micro]);
        let id = host_id("native.shelf");
        let view = supervisor.acquire(&id, "view").await.unwrap();
        let detail = supervisor.acquire(&id, "detail").await.unwrap();
        assert_eq!(view.name(), "view");
        assert_eq!(detail.name(), "detail");
        assert_eq!(
            view.kind(),
            clay_guest_session::capabilities::PublicationKind::Presentation
        );
        assert!(matches!(
            supervisor.acquire(&id, "other").await.err(),
            Some(StartError::Unpublished { .. })
        ));
        // Styling follows the admitted endpoint, not the owner's other publications or
        // the Rust declaration type. These are the actual mutations a native renderer gets.
        let viewer = rig.host.start("viewer");
        for (publication, exposes_title) in [(&view, false), (&detail, true)] {
            use dioxus_core::ComponentFunctionExt;
            let reference = publication.component().unwrap();
            let owner = viewer.clone();
            let components = rig.resources.components.clone();
            let mut dom = dioxus_core::VirtualDom::new_with_props(
                move |()| {
                    Ok(clay_dioxus::ComponentMount
                        .builder()
                        .owner(owner.clone())
                        .reference(reference)
                        .components(components.clone())
                        .build()
                        .into_vnode())
                },
                (),
            );
            let mutations = dom.rebuild_to_vec();
            let exports = mutations
                .edits
                .iter()
                .find_map(|edit| match edit {
                    dioxus_core::Mutation::SetAttribute {
                        name,
                        value: dioxus_core::AttributeValue::Text(text),
                        ..
                    } if name == "exportparts" => Some(text),
                    _ => None,
                })
                .expect("native presentation has a forwarding map");
            assert_eq!(
                exports.split(',').any(|p| p == "title:detail-title"),
                exposes_title
            );
        }
        drop((view, detail));
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn publishing_an_undeclared_name_fails_initialization() {
    in_local_set(async {
        let rig = Rig::new();
        let ran = Rc::new(Cell::new(false));
        let micro = rig.micro(
            "native.rogue",
            Spec {
                endpoints: [view("view")].into(),
                ..reads_rows()
            },
            {
                let ran = Rc::clone(&ran);
                move |context| {
                    let ran = Rc::clone(&ran);
                    async move {
                        // A mirror task is registered before the rejected publication.
                        context.collection::<Rows>().unwrap();
                        context.publish::<UndeclaredPub>(blank)?;
                        ran.set(true);
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [micro]);
        let id = host_id("native.rogue");
        let error = supervisor.acquire(&id, "view").await.err().unwrap();
        assert!(
            matches!(&error, StartError::Faulted(message) if message.contains("undeclared")),
            "{error:?}"
        );
        assert!(ran.get());
        assert!(matches!(supervisor.state(&id), MicroState::Faulted(_)));
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn registration_rows_reach_a_reader_and_are_retracted_when_the_writer_closes() {
    in_local_set(async {
        let rig = Rig::new();
        let watched = Rc::new(RefCell::new(None::<Collection<String, String>>));
        let reader = rig.micro(
            "native.reader",
            Spec {
                eager: true,
                ..reads_rows()
            },
            {
                let watched = Rc::clone(&watched);
                move |context| {
                    let watched = Rc::clone(&watched);
                    async move {
                        *watched.borrow_mut() = context.collection::<Rows>();
                        Ok(())
                    }
                }
            },
        );
        let writer = rig.micro("native.writer", writes_rows(), |context| async move {
            let registration = context.registration::<Rows>().unwrap();
            registration
                .put(&"counter".to_owned(), &"Counter".to_owned(), vec![])
                .await?;
            Ok(())
        });
        let supervisor = Supervisor::new(rig.host.clone(), [reader, writer]);
        assert!(supervisor.reconcile().await.is_empty());
        let mut watch = watched.borrow().clone().unwrap();
        while titles(&watch) != [("counter".to_owned(), "Counter".to_owned())] {
            watch.changed().await.unwrap();
        }
        supervisor.disable(&host_id("native.writer")).await.unwrap();
        while !titles(&watch).is_empty() {
            watch.changed().await.unwrap();
        }
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rows_are_decoded_once_per_revision_and_rewritten_over_what_the_mirror_saw() {
    in_local_set(async {
        let rig = Rig::new();
        let written = Rc::new(RefCell::new(None::<Registration<String, String>>));
        let writer = rig.micro("native.writer", writes_rows(), {
            let written = Rc::clone(&written);
            move |context| {
                let written = Rc::clone(&written);
                async move {
                    *written.borrow_mut() = context.registration::<Rows>();
                    Ok(())
                }
            }
        });
        let supervisor = Supervisor::new(rig.host.clone(), [writer]);
        assert!(supervisor.reconcile().await.is_empty());
        let registration = written.borrow().clone().unwrap();
        let mut watch = registration.collection().clone();
        let key = "k".to_owned();
        registration
            .put(&key, &"one".to_owned(), vec![])
            .await
            .unwrap();
        while titles(&watch) != [(key.clone(), "one".to_owned())] {
            watch.changed().await.unwrap();
        }
        let first = watch.rows().unwrap();
        assert!(Rc::ptr_eq(&first, &watch.rows().unwrap()));
        // The default basis is the mirror's stamp for the key, so this supersedes "one".
        registration
            .put(&key, &"two".to_owned(), vec![])
            .await
            .unwrap();
        while titles(&watch) != [(key.clone(), "two".to_owned())] {
            watch.changed().await.unwrap();
        }
        assert!(!Rc::ptr_eq(&first, &watch.rows().unwrap()));
        registration.delete(&key).await.unwrap();
        while !titles(&watch).is_empty() {
            watch.changed().await.unwrap();
        }
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn optional_requests_configuration_left_unbound_are_none() {
    in_local_set(async {
        let rig = Rig::new();
        let unbound = Rc::new(Cell::new(false));
        let micro = rig.micro(
            "native.unbound",
            Spec {
                eager: true,
                requests: vec![rows_request(Access::Write, Necessity::Optional)],
                ..Spec::default()
            },
            {
                let unbound = Rc::clone(&unbound);
                move |context| {
                    let unbound = Rc::clone(&unbound);
                    async move {
                        unbound.set(
                            context.collection::<Rows>().is_none()
                                && context.registration::<Rows>().is_none(),
                        );
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [micro]);
        assert!(supervisor.reconcile().await.is_empty());
        assert!(unbound.get());
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn each_incarnation_sees_the_binding_resolution_current_when_it_started() {
    in_local_set(async {
        let rig = Rig::new();
        let spec = Spec {
            requests: vec![rows_request(Access::Read, Necessity::Optional)],
            ..reads_rows()
        };
        let bindings = spec.bindings.clone();
        let seen = Rc::new(RefCell::new(Vec::new()));
        let micro = rig.micro("native.rebound", spec, {
            let seen = Rc::clone(&seen);
            move |context| {
                let seen = Rc::clone(&seen);
                async move {
                    seen.borrow_mut()
                        .push(context.collection::<Rows>().is_some());
                    Ok(())
                }
            }
        });
        let supervisor = Supervisor::new(rig.host.clone(), [micro]);
        let id = host_id("native.rebound");
        supervisor.reconfigure(&id, vec![]).await.unwrap();
        supervisor.acquire(&id, "none").await.err().unwrap();
        // The binding changes while the incarnation runs: it keeps what it started with,
        // and only the restart reads the new resolution.
        bindings.replace(BTreeMap::new());
        assert_eq!(*seen.borrow(), [true]);
        supervisor.reconfigure(&id, vec![]).await.unwrap();
        supervisor.acquire(&id, "none").await.err().unwrap();
        assert_eq!(*seen.borrow(), [true, false]);
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_requirement_resolves_to_a_live_reference_to_its_provider() {
    in_local_set(async {
        let rig = Rig::new();
        let provider = rig.micro(
            "native.provider",
            Spec {
                endpoints: [view("view")].into(),
                ..Spec::default()
            },
            |context| async move {
                context.publish::<ViewPub>(blank)?;
                Ok(())
            },
        );
        let status = Rc::new(RefCell::new(None));
        let consumer = rig.micro(
            "native.consumer",
            Spec {
                eager: true,
                requires: vec![
                    required("host", Necessity::Required),
                    required("absent", Necessity::Optional),
                ],
                requirements: BTreeMap::from([(
                    "host".to_owned(),
                    provides("native.provider", "view"),
                )]),
                ..Spec::default()
            },
            {
                let status = Rc::clone(&status);
                move |context| {
                    let status = Rc::clone(&status);
                    async move {
                        *status.borrow_mut() =
                            Some(context.require("host").map(Capability::status));
                        assert!(context.require("absent").is_none());
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [provider, consumer]);
        assert!(supervisor.reconcile().await.is_empty());
        assert_eq!(*status.borrow(), Some(Some(crate::RefStatus::Live)));
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

fn required(binding: &str, necessity: Necessity) -> Request {
    Request {
        binding: binding.into(),
        contract: LexRef::literal(INCREMENT),
        access: None,
        necessity,
        resolution: BindingResolution::Configured,
        min_revision: None,
    }
}

fn provides(provider: &str, publication: &str) -> Requirement {
    Requirement {
        provider: Some(host_id(provider)),
        publication: publication.into(),
        necessity: clay_host::Necessity::Required,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_published_call_serves_typed_requests_and_reports_handler_rejections() {
    in_local_set(async {
        let rig = Rig::new();
        let provider = rig.micro(
            "native.provider",
            Spec {
                endpoints: [method("increment")].into(),
                ..Spec::default()
            },
            |context| async move {
                context.publish_call("increment", |value: u32| async move {
                    // The await point proves handlers run as tasks, not inline in the queue.
                    tokio::task::yield_now().await;
                    if value == 0 {
                        return Err(Error::Rejected("zero".into()));
                    }
                    Ok(value + 1)
                })?;
                Ok(())
            },
        );
        let capability = Rc::new(RefCell::new(None::<Capability>));
        let consumer = rig.micro(
            "native.consumer",
            Spec {
                eager: true,
                requires: vec![required("increment", Necessity::Required)],
                requirements: BTreeMap::from([(
                    "increment".to_owned(),
                    provides("native.provider", "increment"),
                )]),
                ..Spec::default()
            },
            {
                let capability = Rc::clone(&capability);
                move |context| {
                    let capability = Rc::clone(&capability);
                    async move {
                        *capability.borrow_mut() = context.require("increment").cloned();
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [provider, consumer]);
        assert!(supervisor.reconcile().await.is_empty());
        let increment = capability.borrow().clone().unwrap();
        assert_eq!(increment.call::<u32, u32>(&41).await, Ok(42));
        assert_eq!(
            increment.call::<u32, u32>(&0).await,
            Err(Error::Rejected("rejected: zero".into()))
        );
        // A request the handler cannot decode is the provider's rejection, not a crash.
        assert!(matches!(
            increment.call::<String, u32>(&"nope".to_owned()).await,
            Err(Error::Rejected(message)) if message.contains("does not decode")
        ));
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

/// A row may link one of its writer's own declared endpoints at any time: the host stores
/// the endpoint, so no handle from `activate` is needed and a reader redeems the row's
/// reference like a manifest row's. A name the manifest does not declare fails the write.
#[tokio::test(flavor = "current_thread")]
async fn a_row_written_after_activate_links_the_writers_own_declared_endpoint() {
    in_local_set(async {
        struct LinkedRows;
        impl CollectionDecl for LinkedRows {
            const NSID: &'static str = ROWS;
            type Key = String;
            type Value = crate::host::RootRow;
        }
        let mut rig = Rig::new();
        let inputs = std::sync::Arc::get_mut(&mut rig.resources.inputs).unwrap();
        inputs.validator = super::ValueSchemas::test_rows(true);
        inputs.endpoints.insert(
            clay_host::MicroId::from(&crate::MicroId::local("native.late")),
            declared_endpoints(&crate::ManifestBuilder::new().view::<DetailPub>().build()),
        );
        let writer = rig.micro(
            "native.late",
            Spec {
                endpoints: [view("detail"), method("attach")].into(),
                ..writes_rows()
            },
            |context| async move {
                let rows = context.registration::<LinkedRows>().unwrap();
                context.publish::<DetailPub>(blank)?;
                // The handler runs long after `activate` returned and its staged handles moved.
                context.publish_call("attach", move |publication: String| {
                    let rows = rows.clone();
                    async move {
                        rows.put(
                            &"late".to_owned(),
                            &crate::host::RootRow {
                                title: "Late".into(),
                                content: crate::Link::at(0),
                            },
                            vec![crate::RowLink::by_name(publication)],
                        )
                        .await?;
                        Ok(())
                    }
                })?;
                Ok(())
            },
        );
        let watched = Rc::new(RefCell::new(
            None::<Collection<String, crate::host::RootRow>>,
        ));
        let attach = Rc::new(RefCell::new(None::<Capability>));
        let reader = rig.micro(
            "native.reader",
            Spec {
                eager: true,
                requires: vec![required("attach", Necessity::Required)],
                requirements: BTreeMap::from([(
                    "attach".to_owned(),
                    provides("native.late", "attach"),
                )]),
                ..reads_rows()
            },
            {
                let watched = Rc::clone(&watched);
                let attach = Rc::clone(&attach);
                move |context| {
                    let watched = Rc::clone(&watched);
                    let attach = Rc::clone(&attach);
                    async move {
                        *watched.borrow_mut() = context.collection::<LinkedRows>();
                        *attach.borrow_mut() = context.require("attach").cloned();
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Rc::new(Supervisor::new(rig.host.clone(), [writer, reader]));
        // Redeeming a reference is served by the supervisor's driver.
        let driver = tokio::task::spawn_local({
            let supervisor = Rc::clone(&supervisor);
            async move { supervisor.drive().await }
        });
        assert!(supervisor.reconcile().await.is_empty());
        let attach = attach.borrow().clone().unwrap();
        assert_eq!(
            attach.call::<String, ()>(&"detail".to_owned()).await,
            Ok(())
        );
        let mut watch = watched.borrow().clone().unwrap();
        while watch.rows().unwrap().is_empty() {
            watch.changed().await.unwrap();
        }
        let rows = watch.rows().unwrap();
        let detail = rows[0].links[0].redeem_presentation(None).await.unwrap();
        assert!(detail.component().is_ok());
        drop(detail);
        // Neither an undeclared name nor a declared call links as a presentation row. The host's
        // rejection keeps the WIT's word, `attachment`, until the 0.5.0 bump.
        assert!(matches!(
            attach.call::<String, ()>(&"nope".to_owned()).await,
            Err(Error::Rejected(message)) if message.contains("attachment")
        ));
        drop((attach, rows, watch));
        driver.abort();
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

/// ADR 030 §6 for a view: the render closure of a published component is dropped by the
/// incarnation's close, while the incarnation is still `Closing` and not yet torn down, and
/// not later with whatever registry holds it.
#[tokio::test(flavor = "current_thread")]
async fn a_value_captured_by_a_view_is_dropped_inside_the_close() {
    struct Probe {
        host: Host,
        instance: Rc<RefCell<Option<clay_host::Instance>>>,
        seen: Rc<RefCell<Vec<clay_host::Lifecycle>>>,
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            let instance = self.instance.borrow().clone().unwrap();
            self.seen.borrow_mut().push(self.host.lifecycle(&instance));
        }
    }
    in_local_set(async {
        let rig = Rig::new();
        let instance = Rc::new(RefCell::new(None));
        let seen = Rc::new(RefCell::new(Vec::new()));
        let micro = rig.micro(
            "native.viewer",
            Spec {
                eager: true,
                endpoints: [view("view")].into(),
                ..Spec::default()
            },
            {
                let (host, instance, seen) = (
                    rig.host.clone(),
                    std::rc::Rc::clone(&instance),
                    std::rc::Rc::clone(&seen),
                );
                move |context| {
                    let probe = Probe {
                        host: host.clone(),
                        instance: std::rc::Rc::clone(&instance),
                        seen: std::rc::Rc::clone(&seen),
                    };
                    async move {
                        context.publish::<ViewPub>(move || {
                            let _probe = &probe;
                            blank()
                        })?;
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [micro]);
        let id = host_id("native.viewer");
        assert!(supervisor.reconcile().await.is_empty());
        *instance.borrow_mut() = supervisor.instance(&id);
        assert!(seen.borrow().is_empty(), "a live view keeps its captures");
        supervisor.disable(&id).await.unwrap();
        assert_eq!(*seen.borrow(), [clay_host::Lifecycle::Closing]);
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}

#[test]
fn declared_endpoints_keep_the_manifest_contract_and_skip_unknown_members() {
    let manifest = MicroManifest {
        entrypoints: Entrypoints::micro_client(),
        endpoints: [
            view("view"),
            (
                "echo".into(),
                Endpoint::Method {
                    nsid: Nsid::literal("org.example.clay.test.lifecycle.echoV2"),
                },
            ),
            ("future".into(), Endpoint::Other(Default::default())),
        ]
        .into(),
        requires: vec![],
        configuration_requests: vec![],
        schemas: vec![],
        schema_requests: vec![],
        collection_contracts: vec![],
        collection_requests: vec![],
        contributions: vec![],
        extra: BTreeMap::new(),
    };
    let declared = declared_endpoints(&manifest);
    assert_eq!(declared.len(), 2, "an unknown member is not served");
    assert_eq!(
        declared["echo"].contract,
        Contract::Call(Nsid::literal("org.example.clay.test.lifecycle.echoV2"))
    );
    assert_eq!(declared["view"].contract, Contract::Presentation);
}

#[test]
fn declared_rows_store_endpoints_and_tag_link_slots() {
    use crate::ContributionDeclaration;
    use crate::LinkDeclaration;

    let mut sidecar = Sidecar::new(
        "native.declares",
        1,
        MicroManifest {
            entrypoints: Entrypoints::micro_client(),
            endpoints: [view("view")].into(),
            requires: vec![],
            configuration_requests: vec![],
            schemas: vec![],
            schema_requests: vec![],
            collection_contracts: vec![],
            collection_requests: vec![Request {
                binding: "roots".into(),
                contract: LexRef::literal(SHELL_ROOTS),
                access: Some(Access::Write),
                necessity: Necessity::Required,
                resolution: BindingResolution::Configured,
                min_revision: None,
            }],
            contributions: vec![ContributionDeclaration {
                id: "root".into(),
                binding: "roots".into(),
                key: "native.declares".into(),
                value: serde_json::json!({"title": "Declared", "content": Link::at(0)}),
                links: vec![LinkDeclaration {
                    index: 0,
                    endpoint: "view".into(),
                }],
            }],
            extra: BTreeMap::new(),
        },
    );
    let micro = crate::MicroId::local("native.declares");
    let rows = declared_rows(&micro, &sidecar).unwrap();
    let mut key = Vec::new();
    ciborium::into_writer("native.declares", &mut key).unwrap();
    let value = rows["roots"][&key].clone().unwrap();
    let row: RootRow = ciborium::from_reader(value.body.as_slice()).unwrap();
    assert_eq!(
        row,
        RootRow {
            title: "Declared".into(),
            content: Link::at(0),
        }
    );
    assert_eq!(
        value.attachments,
        [clay_guest_session::capabilities::RowAttachment::Endpoint(
            PublicationEndpoint {
                micro: host_id(micro.name()),
                publication: "view".into(),
                contract: Contract::Presentation,
            }
        )]
    );
    assert_ne!(
        manifest_scope(&host_id(micro.name())),
        runtime_scope(&host_id(micro.name()))
    );

    // A link index that the contribution does not declare is refused.
    sidecar.manifest.contributions[0].links[0].index = 3;
    assert!(
        declared_rows(&micro, &sidecar)
            .unwrap_err()
            .contains("index 3")
    );
}
#[test]
fn view_props_equality_keeps_recipient_authority() {
    let host = Host::new();
    let instance = host.start("parent");
    let bank =
        || CapabilitySession::new(host.clone(), instance.clone(), CapabilityLimits::default());
    let local = bank();
    let other = bank();
    let published = local.publish_presentation("card", None).unwrap();
    let capability = |session: &CapabilitySession| {
        Capability::in_process(session.mint(&published.publication()).unwrap())
    };
    assert!(capability(&local) == capability(&local));
    assert!(capability(&local) != capability(&other));
    host.close();
}

#[tokio::test(flavor = "current_thread")]
async fn view_props_callback_first_bind_outside_the_owner_executor() {
    let rig = Rig::new();
    let active = Rc::new(RefCell::new(None));
    let parent = rig.micro(
        "native.parent",
        Spec {
            eager: true,
            ..Default::default()
        },
        {
            let active = Rc::clone(&active);
            move |context| {
                active.replace(Some(context));
                async { Ok(()) }
            }
        },
    );
    let supervisor = Supervisor::new(rig.host.clone(), [parent]);
    let owner = tokio::task::LocalSet::new();
    assert!(owner.run_until(supervisor.reconcile()).await.is_empty());
    let context = active.take().unwrap();
    // Dioxus renders outside the LocalSet that drives the supervisor.
    let guard = context
        .bind_callback(Nsid::literal(INCREMENT), |n: u32| async move { Ok(n + 1) })
        .unwrap();
    let action = guard.capability().unwrap();
    assert_eq!(owner.run_until(action.call::<_, u32>(&1u32)).await, Ok(2));
    owner.run_until(supervisor.shutdown()).await.unwrap();
    assert_eq!(action.call::<_, u32>(&1u32).await, Err(Error::Revoked));
    rig.host.close();
}

#[tokio::test(flavor = "current_thread")]
async fn view_props_callback_can_retire_without_retargeting_pending_calls() {
    in_local_set(async {
        let rig = Rig::new();
        let active = Rc::new(RefCell::new(None));
        let parent = rig.micro(
            "native.parent",
            Spec {
                eager: true,
                endpoints: [method("increment")].into(),
                ..Default::default()
            },
            {
                let active = Rc::clone(&active);
                move |context| {
                    let active = Rc::clone(&active);
                    async move {
                        let declared =
                            context.publish_call("increment", |n: u32| async move { Ok(n + 1) })?;
                        active.replace(Some((context, declared)));
                        Ok(())
                    }
                }
            },
        );
        let supervisor = Supervisor::new(rig.host.clone(), [parent]);
        assert!(supervisor.reconcile().await.is_empty());
        let (context, declared) = active.take().unwrap();
        assert_eq!(declared.call::<_, u32>(&8u32).await, Ok(9));
        let count = Rc::new(Cell::new(0u32));
        let bind = || {
            let count = Rc::clone(&count);
            context
                .bind_callback(Nsid::literal(INCREMENT), move |by: u32| {
                    count.set(count.get() + by);
                    let now = count.get();
                    async move { Ok(now) }
                })
                .unwrap()
        };
        let guard = bind();
        let handle = guard.capability().unwrap();
        drop(handle.call::<_, u32>(&99u32));
        assert_eq!(handle.call::<_, u32>(&2u32).await, Ok(2));
        let mut queued = std::pin::pin!(handle.call::<_, u32>(&3u32));
        assert!(futures::poll!(&mut queued).is_pending());
        drop(guard);
        let replacement = bind();
        assert_eq!(queued.await, Err(Error::Revoked));
        assert_eq!(handle.call::<_, u32>(&1u32).await, Err(Error::Revoked));
        assert_eq!(count.get(), 2);
        for _ in 0..=CapabilityLimits::default().publications {
            drop(bind());
        }
        let current = replacement.capability().unwrap();
        assert_eq!(current.call::<_, u32>(&4u32).await, Ok(6));
        supervisor.disable(&host_id("native.parent")).await.unwrap();
        assert_eq!(current.call::<_, u32>(&5u32).await, Err(Error::Revoked));
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}
#[cfg(feature = "view")]
#[tokio::test(flavor = "current_thread")]
async fn view_props_slot_coalesces_activation_and_keeps_last_valid_render() {
    use crate::PropValue;
    use crate::hooks::PresentationSlot;
    use crate::hooks::use_view_props;
    use dioxus::prelude::*;
    struct Card;
    impl ComponentDecl for Card {
        const NAME: &'static str = "view";
        const PROPS_SCHEMA: Option<&'static str> = Some("org.example.clay.test#rowValue");
    }
    impl crate::ParameterizedView for Card {
        type Props = String;
    }
    in_local_set(async {
        let mut rig = Rig::new();
        let mut manifest = crate::ManifestBuilder::new()
            .requests_schema(Card::PROPS_SCHEMA.unwrap())
            .view::<Card>()
            .build();
        manifest.endpoints.insert("old".into(),manifest.endpoints["view"].clone());
        let id = host_id("native.cards");
        Arc::get_mut(&mut rig.resources.inputs)
            .unwrap()
            .endpoints
            .insert(id.clone(), declared_endpoints(&manifest));
        let endpoints = manifest.endpoints;
        let renders = Rc::new(RefCell::new(Vec::new()));
        // Replacing the pending reference can leave a gap with no demand. The
        // supervisor may then close the old incarnation and start another. Once
        // released, the gate must stay open for all subsequent activations.
        let (release, gate) = tokio::sync::watch::channel(false);
        let started = Rc::new(tokio::sync::Notify::new());
        let provider = rig.micro(
            "native.cards",
            Spec {
                endpoints,
                schema_requests: vec![LexRef::literal(Card::PROPS_SCHEMA.unwrap())],
                ..Spec::default()
            },
            {
                let renders = Rc::clone(&renders);
                let gate = gate.clone();
                let started = Rc::clone(&started);
                move |context| {
                    let renders = Rc::clone(&renders);
                    let mut gate = gate.clone();
                    let started = Rc::clone(&started);
                    async move {
                        started.notify_one();
                        gate.wait_for(|open| *open).await.unwrap();
                        struct Old;
                        impl ComponentDecl for Old {
                            const NAME: &'static str = "old";
                            const PROPS_SCHEMA: Option<&'static str> = Card::PROPS_SCHEMA;
                        }
                        impl crate::ParameterizedView for Old { type Props = String; }
                        context.publish_view::<Old>(|| panic!("replaced pending slot rendered"))?;
                        context.publish_view::<Card>(move || {
                            let value = use_view_props::<String>();
                            let local = use_hook(|| Rc::new(Cell::new(0)));
                            local.set(local.get() + 1);
                            renders
                                .borrow_mut()
                                .push((value.value.to_string(), local.get()));
                            VNode::empty()
                        })
                    }
                }
            },
        );
        let supervisor = Rc::new(Supervisor::new(rig.host.clone(), [provider]));
        let driver = tokio::task::spawn_local({
            let supervisor = Rc::clone(&supervisor);
            async move { supervisor.drive().await }
        });
        let session = CapabilitySession::new(
            rig.host.clone(),
            rig.host.start("parent"),
            CapabilityLimits::default(),
        );
        session.attach_inputs(Arc::clone(&rig.resources.inputs));
        session.attach_activator(supervisor.activator());
        let reference = |name: &str| Capability::in_process(
            session
                .mint_lazy(&PublicationEndpoint {
                    micro: id.clone(),
                    publication: name.into(),
                    contract: Contract::Presentation,
                })
                .unwrap(),
        );
        let input = |text: &str| PropValue::encode(&text, vec![]).unwrap();
        let invalid = || PropValue::encode(&42u32, vec![]).unwrap();
        let requested = Rc::new(RefCell::new(invalid()));
        let target = Rc::new(RefCell::new(reference("old")));
        let mut dom = VirtualDom::new_with_props(
            {
                let requested = Rc::clone(&requested);
                let target = Rc::clone(&target);
                move |()| {
                    let props = requested.borrow().clone();
                    let reference = target.borrow().clone();
                    rsx! { PresentationSlot { reference, props } }
                }
            },
            (),
        );
        dom.provide_root_context(rig.resources.components.clone());
        dom.rebuild_in_place();
        dom.render_immediate_to_vec();
        assert_eq!(supervisor.state(&id), MicroState::Idle);
        let change = |dom: &mut VirtualDom, next| {
            requested.replace(next);
            dom.mark_dirty(ScopeId::APP);
            dom.render_immediate_to_vec().edits
        };
        change(&mut dom, input("old"));
        loop {
            tokio::select! {
                () = started.notified() => break,
                () = dom.wait_for_work() => { dom.render_immediate_to_vec(); }
            }
        }
        target.replace(reference("view"));
        change(&mut dom, input("A1"));
        change(&mut dom, input("A2"));
        release.send_replace(true);
        while renders.borrow().is_empty() {
            dom.wait_for_work().await;
            dom.render_immediate_to_vec();
        }
        assert_eq!(&*renders.borrow(), &[("A2".to_owned(), 1)]);
        let refusal = change(&mut dom, invalid());
        assert!(refusal.iter().any(|edit| matches!(edit,
            dioxus_core::Mutation::SetAttribute { name, value: dioxus_core::AttributeValue::Text(role), .. }
            if name == "role" && role == "alert")));
        assert_eq!(renders.borrow().len(), 1);
        change(&mut dom, input("A2"));
        assert!(change(&mut dom, input("A2")).is_empty());
        change(&mut dom, input("A3"));
        while renders.borrow().len() < 2 {
            dom.wait_for_work().await;
            dom.render_immediate_to_vec();
        }
        assert_eq!(
            &*renders.borrow(),
            &[("A2".to_owned(), 1), ("A3".to_owned(), 2)]
        );
        change(&mut dom, invalid());
        supervisor.disable(&id).await.unwrap();
        loop {
            let edits = dom.render_immediate_to_vec().edits;
            if edits.iter().any(|edit| matches!(edit,
                dioxus_core::Mutation::SetText { value, .. } | dioxus_core::Mutation::CreateText { value, .. }
                if value.contains("disabled"))) {
                break;
            }
            dom.wait_for_work().await;
        }
        supervisor.enable(&id);
        while renders.borrow().len() < 3 {
            dom.wait_for_work().await;
            let edits = dom.render_immediate_to_vec().edits;
            assert!(!edits.iter().any(|edit| matches!(edit,
                dioxus_core::Mutation::SetText { value, .. } if value.contains("Section unavailable"))));
        }
        assert_eq!(renders.borrow()[2], ("A3".to_owned(), 1));
        drop(dom);
        driver.abort();
        supervisor.shutdown().await.unwrap();
        rig.host.close();
    })
    .await;
}
