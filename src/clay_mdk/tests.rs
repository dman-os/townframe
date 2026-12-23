//! Recording renderer probe: exercises the actual component ABI, not the Blitz renderer.
//!
//! The host replays each typed batch into a Rust `WriteMutations`. That is the same path the
//! Blitz-backed native-dom writer takes, so what this test proves about ordering and content holds
//! for the real renderer; only tree semantics differ.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
// Wasmtime reaches this test rig only through wash-runtime's re-export, so the
// host and the runtime can never resolve to two wasmtime copies. The
// `wasmtime_crate` option below points the generated bindings at the same path.
use wash_runtime::wasmtime;
use wasmtime::Engine;
use wasmtime::Store;
use wasmtime::component::Accessor;
use wasmtime::component::Component;
use wasmtime::component::HasSelf;
use wasmtime::component::Linker;
use wasmtime::component::Resource;
use wasmtime::component::ResourceTable;
use wasmtime_wasi::WasiCtx;
use wasmtime_wasi::WasiCtxView;
use wasmtime_wasi::WasiView;

/// An engine whose store admits component-model async, which WASI p3's `wait-for` import forces.
fn engine() -> wasmtime::Result<Engine> {
    let mut config = wasmtime::Config::new();
    config.wasm_component_model_async(true);
    Engine::new(&config)
}

fn counter_component() -> Vec<u8> {
    let variable = "DAYTXT_COUNTER_COMPONENT";
    let path = std::env::var_os(variable).unwrap_or_else(|| {
        panic!("{variable} must name a prepared counter component; run deno run --allow-all x/check-daytxt.ts --prepare-only and export the printed path")
    });
    std::fs::read(&path).unwrap_or_else(|error| {
        panic!("cannot read {variable}: {error}; run deno run --allow-all x/check-daytxt.ts --prepare-only")
    })
}

mod host_bindings {
    wash_runtime::wasmtime::component::bindgen!({
        path: "../clay_guest_session/wit",
        world: "micro-client",
        wasmtime_crate: wash_runtime::wasmtime,
        imports: { default: trappable },
        exports: { default: async },
        with: {
            "townframe:dayframe/presentation.surface": super::Surface,
            "townframe:dayframe/presentation.mount-point": super::Placement,
            "townframe:dayframe/presentation.component-ref": super::ComponentRef,
            "townframe:dayframe/capability-bank.published-capability": super::TestPublished,
            "townframe:dayframe/capability-bank.capability-ref": super::TestReference,
        },
    });
}

use blitz_dom::BaseDocument;
use blitz_dom::DocumentConfig;
use blitz_dom::LocalName;
use blitz_dom::NodeId;
use blitz_dom::QualName;
use blitz_dom::ns;
use clay_surface::AttributeValue;
use clay_surface::Mutation;
use dioxus_core::BorrowedAttributeValue;
use dioxus_core::ElementId;
use dioxus_core::WriteMutations;
use dioxus_native_dom::DioxusState;
use host_bindings::exports::townframe::dayframe::presentation_events::Event;
use host_bindings::townframe::dayframe::capability_bank;
use host_bindings::townframe::dayframe::collection_registration;
use host_bindings::townframe::dayframe::collections;
use host_bindings::townframe::dayframe::documents;
use host_bindings::townframe::dayframe::presentation::*;
use host_bindings::townframe::dayframe::presentation::{self};

/// Replays one wire batch into any host `WriteMutations`, in order.
fn replay(batch: &[presentation::Mutation], to: &mut impl WriteMutations) {
    use presentation::AttributeValue;
    use presentation::Mutation;
    let element = |id: u32| ElementId::from_raw(id as usize);
    for mutation in batch {
        match mutation {
            Mutation::PushId(id) => to.push_id(element(*id)),
            Mutation::SetId(id) => to.set_id(element(*id)),
            Mutation::Child(index) => to.child(*index as usize),
            Mutation::Pop => to.pop(),
            Mutation::CreateElement((tag, ns)) => to.create_element(tag, ns.as_deref()),
            Mutation::CreateText(value) => to.create_text(value),
            Mutation::MountComponent(_) => unreachable!("counter fixture has no component grants"),
            // The counter's own stylesheet (`document::Style`) is a mount-level sheet, not a node
            // of the tree: these replays assert tree structure, which it does not touch.
            Mutation::SetStyleSheet(_) => {}
            Mutation::CloneNode => to.clone(),
            Mutation::AppendChildren(m) => to.append_children(*m as usize),
            Mutation::ReplaceWith(m) => to.replace_with(*m as usize),
            Mutation::InsertAfter(m) => to.insert_after(*m as usize),
            Mutation::InsertBefore(m) => to.insert_before(*m as usize),
            Mutation::SetAttribute((name, ns, value)) => {
                let value = match value {
                    AttributeValue::Text(text) => BorrowedAttributeValue::Text(text),
                    AttributeValue::Float(float) => BorrowedAttributeValue::Float(*float),
                    AttributeValue::Int(int) => BorrowedAttributeValue::Int(*int),
                    AttributeValue::Boolean(bool) => BorrowedAttributeValue::Bool(*bool),
                    AttributeValue::None => BorrowedAttributeValue::None,
                };
                to.set_attribute(name, ns.as_deref(), value);
            }
            Mutation::SetText(value) => to.set_text(value),
            Mutation::AddEventListener(name) => to.add_event_listener(name),
            Mutation::RemoveEventListener(name) => to.remove_event_listener(name),
            Mutation::Remove => to.remove(),
        }
    }
}

/// A host writer that records the replayed operations as host-side `Mutation`s. The surface's
/// view of the tree is exactly what the replay saw, independent of how the guest encoded it.
#[derive(Default)]
struct RecordingWriter(Vec<Mutation>);

impl WriteMutations for RecordingWriter {
    fn push_id(&mut self, id: ElementId) {
        self.0.push(Mutation::PushId(id.raw() as u32));
    }
    fn set_id(&mut self, id: ElementId) {
        self.0.push(Mutation::SetId(id.raw() as u32));
    }
    fn child(&mut self, index: usize) {
        self.0.push(Mutation::Child(index as u32));
    }
    fn pop(&mut self) {
        self.0.push(Mutation::Pop);
    }
    fn create_element(&mut self, tag: &str, ns: Option<&str>) {
        self.0
            .push(Mutation::CreateElement((tag.into(), ns.map(Into::into))));
    }
    fn create_text(&mut self, value: &str) {
        self.0.push(Mutation::CreateText(value.into()));
    }
    fn clone(&mut self) {
        self.0.push(Mutation::CloneNode);
    }
    fn append_children(&mut self, m: usize) {
        self.0.push(Mutation::AppendChildren(m as u32));
    }
    fn replace_with(&mut self, m: usize) {
        self.0.push(Mutation::ReplaceWith(m as u32));
    }
    fn insert_after(&mut self, m: usize) {
        self.0.push(Mutation::InsertAfter(m as u32));
    }
    fn insert_before(&mut self, m: usize) {
        self.0.push(Mutation::InsertBefore(m as u32));
    }
    fn set_attribute(&mut self, name: &str, ns: Option<&str>, value: BorrowedAttributeValue<'_>) {
        let value = match value {
            BorrowedAttributeValue::Text(text) => AttributeValue::Text(text.into()),
            BorrowedAttributeValue::Float(float) => AttributeValue::Float(float),
            BorrowedAttributeValue::Int(int) => AttributeValue::Int(int),
            BorrowedAttributeValue::Bool(bool) => AttributeValue::Boolean(bool),
            BorrowedAttributeValue::None => AttributeValue::None,
            BorrowedAttributeValue::Any(_) => unreachable!("`Any` never crosses the wire"),
        };
        self.0.push(Mutation::SetAttribute((
            name.into(),
            ns.map(Into::into),
            value,
        )));
    }
    fn set_text(&mut self, value: &str) {
        self.0.push(Mutation::SetText(value.into()));
    }
    fn add_event_listener(&mut self, name: &str) {
        self.0.push(Mutation::AddEventListener(name.into()));
    }
    fn remove_event_listener(&mut self, name: &str) {
        self.0.push(Mutation::RemoveEventListener(name.into()));
    }
    fn remove(&mut self) {
        self.0.push(Mutation::Remove);
    }
}

/// Where a surface's edits land. One host, two backends: the recording backend keeps wire batches
/// for assertions, the Blitz backend replays them into a real retained tree through native-dom's
/// writer. A webview backend would replay the same batches into a real DOM; the batch format is the
/// contract, so a backend is a `WriteMutations` implementation plus event translation.
enum Backend {
    Recording(Vec<Vec<Mutation>>),
    /// Committed revisions. The Blitz tree state lives in [`BLITZ`]: a `DioxusState` holds `Rc`
    /// attribute values and `BaseDocument` is `!Send`, so neither can live in `TestHost` (which
    /// must be `Send` for `instantiate_async`) or in Wasmtime's resource table.
    Blitz {
        revisions: u64,
    },
}

#[derive(Clone)]
pub struct Surface {
    alive: Arc<AtomicBool>,
    backend: Arc<Mutex<Backend>>,
    identity: u64,
}

impl Surface {
    fn batches(&self) -> Vec<Vec<Mutation>> {
        match &*self.backend.lock().unwrap() {
            Backend::Recording(batches) => batches.clone(),
            Backend::Blitz { .. } => {
                panic!("a Blitz surface commits into a real tree; it records nothing")
            }
        }
    }
}

/// A granted placement. `root` is the real document node the surface renders into; a placement
/// without one is synthetic and its surface records batches instead.
pub struct Placement {
    alive: Arc<AtomicBool>,
    root: Option<NodeId>,
}

impl Placement {
    fn synthetic(alive: Arc<AtomicBool>) -> Self {
        Self { alive, root: None }
    }
}

/// The Blitz document and per-surface `DioxusState`s. Both are `!Send`, so they live off the
/// wasmtime store: nextest runs one test per process, cargo-test runs each test on its own worker
/// thread, and every Blitz-backed host is used from the thread that constructed it. Recording-only
/// tests never touch this.
#[derive(Default)]
struct BlitzTree {
    doc: Option<BaseDocument>,
    states: BTreeMap<u64, DioxusState>,
}

thread_local! {
    static BLITZ: RefCell<BlitzTree> = RefCell::new(BlitzTree::default());
}

/// Host state for the presentation/documents WIT world plus WASI p3. Deliberately free of Blitz
/// types so `instantiate_async` can require `Send`.
struct TestHost {
    table: ResourceTable,
    wasi: WasiCtx,
    routes: BTreeMap<u64, Vec<u32>>,
    next_surface: u64,
}

impl WasiView for TestHost {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl TestHost {
    fn new() -> Self {
        BLITZ.with(|blitz| *blitz.borrow_mut() = BlitzTree::default());
        let mut wasi = WasiCtx::builder();
        wasi.inherit_stderr();
        Self {
            table: ResourceTable::new(),
            wasi: wasi.build(),
            routes: BTreeMap::new(),
            next_surface: 0,
        }
    }

    async fn start(
        store: &mut Store<Self>,
        component: &Component,
        linker: &Linker<Self>,
    ) -> wasmtime::Result<host_bindings::MicroClient> {
        let guest =
            host_bindings::MicroClient::instantiate_async(&mut *store, component, linker).await?;
        let lifecycle = guest.townframe_dayframe_micro_lifecycle();
        let context =
            host_bindings::exports::townframe::dayframe::micro_lifecycle::InitialContext {
                arguments: Vec::new(),
                configs: Vec::new(),
                collections: Vec::new(),
                registrations: Vec::new(),
                requirements: Vec::new(),
            };
        // The root is left in the store: these hosts never close an incarnation, they drop it.
        store
            .run_concurrent(async |accessor| lifecycle.call_initialize(accessor, context).await)
            .await??
            .map_err(|failure| wasmtime::Error::msg(format!("{failure:?}")))?;
        Ok(guest)
    }

    /// Grants a placement rooted at a real node in the thread-local document, creating the document
    /// on first use so recording-only hosts never pay for one.
    fn grant_blitz_placement(&mut self) -> Resource<Placement> {
        let root = BLITZ.with(|blitz| {
            let mut blitz = blitz.borrow_mut();
            let doc = blitz
                .doc
                .get_or_insert_with(|| BaseDocument::new(DocumentConfig::default()));
            let mut mutator = doc.mutate();
            let root = mutator.create_element(
                QualName {
                    prefix: None,
                    ns: ns!(html),
                    local: LocalName::from("div"),
                },
                vec![],
            );
            let document_root = mutator.doc.root_node().id;
            mutator.append_children(document_root, &[root]);
            root
        });
        self.table
            .push(Placement {
                alive: Arc::new(AtomicBool::new(true)),
                root: Some(root),
            })
            .expect("resource table is unbounded")
    }

    /// The ids of the counter's buttons in a granted placement's real subtree.
    fn buttons(&self, placement: &Resource<Placement>) -> Vec<NodeId> {
        let root = self
            .table
            .get(placement)
            .expect("placement is live")
            .root
            .expect("placement is Blitz-backed");
        BLITZ.with(|blitz| {
            let blitz = blitz.borrow();
            let doc = blitz
                .doc
                .as_ref()
                .expect("a Blitz placement implies a document");
            doc.query_selector_all_in(root, "button")
                .expect("selector is valid")
                .into_vec()
        })
    }

    /// The counter's visible text, read structurally out of the real document rather than parsed
    /// back out of serialized HTML.
    fn counter_text(&self, placement: &Resource<Placement>) -> String {
        let buttons = self.buttons(placement);
        assert_eq!(buttons.len(), 1, "the counter renders exactly one button");
        BLITZ.with(|blitz| {
            let blitz = blitz.borrow();
            let doc = blitz.doc.as_ref().expect("document exists");
            doc.get_node(buttons[0])
                .expect("button is in the document")
                .text_content()
        })
    }

    /// Whether the counter's button carries a registered click listener. Blitz records listeners
    /// as attributes, so this proves `add-event-listener` reached the real tree.
    fn has_click_listener(&self, placement: &Resource<Placement>) -> bool {
        let buttons = self.buttons(placement);
        assert_eq!(buttons.len(), 1, "the counter renders exactly one button");
        BLITZ.with(|blitz| {
            let blitz = blitz.borrow();
            blitz
                .doc
                .as_ref()
                .expect("document exists")
                .get_node(buttons[0])
                .expect("button is in the document")
                .attr(LocalName::from("click"))
                .is_some()
        })
    }

    /// Resolves a click targeting `target` in the Blitz document to `(surface_rep, Event)` by
    /// walking ancestors for `data-dioxus-id` and matching the surface whose `DioxusState` owns
    /// that `NodeId`. Releases all borrows of `BaseDocument` before returning so the caller can
    /// invoke the guest (which re-entrantly calls `surface.apply` and mutates `BaseDocument`).
    fn resolve_click(&self, target: NodeId) -> Option<(u32, Event)> {
        use dioxus_html::EventData;
        use dioxus_html::Modifiers;
        use dioxus_html::SerializedMouseData;
        use dioxus_html::geometry::ClientPoint;
        use dioxus_html::geometry::Coordinates;
        use dioxus_html::geometry::ElementPoint;
        use dioxus_html::geometry::PagePoint;
        use dioxus_html::geometry::ScreenPoint;
        use dioxus_html::input_data::MouseButton;
        use dioxus_html::input_data::decode_mouse_button_set;

        BLITZ.with(|blitz| {
            let blitz = blitz.borrow();
            let doc = blitz.doc.as_ref()?;
            let mut current = Some(target);
            let (rep, node_id, element_id) = loop {
                let node_id = current?;
                let node = doc.get_node(node_id)?;
                if let Some(raw_id) = node
                    .attr(LocalName::from("data-dioxus-id"))
                    .and_then(|value| value.parse::<usize>().ok())
                {
                    let element_id = ElementId::from_raw(raw_id);
                    if let Some((&rep, _)) = blitz.states.iter().find(|(_, state)| {
                        state.try_element_to_node_id(element_id) == Some(node_id)
                    }) {
                        break (rep, node_id, element_id);
                    }
                }
                current = node.parent;
            };

            let rep = *self.routes.get(&rep)?.first()?;
            let surface = self.table.get(&Resource::<Surface>::new_borrow(rep)).ok()?;
            let revision = match &*surface.backend.lock().unwrap() {
                Backend::Blitz { revisions } => *revisions,
                Backend::Recording(_) => return None,
            };
            let node = doc.get_node(node_id)?;
            let blitz_click = node.synthetic_click_event_data(Modifiers::empty());
            let mouse = SerializedMouseData::new(
                Some(MouseButton::Primary),
                decode_mouse_button_set(blitz_click.buttons.bits() as u16),
                Coordinates::new(
                    ScreenPoint::new(blitz_click.screen_x() as f64, blitz_click.screen_y() as f64),
                    ClientPoint::new(blitz_click.client_x() as f64, blitz_click.client_y() as f64),
                    ElementPoint::new(
                        blitz_click.element_x() as f64,
                        blitz_click.element_y() as f64,
                    ),
                    PagePoint::new(blitz_click.page_x() as f64, blitz_click.page_y() as f64),
                ),
                blitz_click.mods,
            );
            let data_json = serde_json::to_string(&EventData::Mouse(mouse)).unwrap();
            Some((
                rep,
                Event {
                    revision,
                    element: element_id.raw().try_into().unwrap(),
                    name: "click".into(),
                    bubbles: true,
                    data_json,
                },
            ))
        })
    }
}

impl collections::Host for TestHost {}

impl collections::HostCollectionReader for TestHost {
    fn drop(&mut self, reader: Resource<collections::CollectionReader>) -> wasmtime::Result<()> {
        self.table.delete(reader)?;
        Ok(())
    }
}

impl<T: 'static> collections::HostCollectionReaderWithStore<T> for HasSelf<TestHost> {
    async fn acquire(
        _accessor: &Accessor<T, Self>,
        _reader: Resource<collections::CollectionReader>,
        _selector: Vec<u8>,
        _resume: Option<Vec<u8>>,
    ) -> wasmtime::Result<Result<Resource<collections::ProjectionLease>, collections::AcquireError>>
    {
        wasmtime::bail!("test host grants no collection readers")
    }
}

impl collections::HostProjectionLease for TestHost {
    fn drop(&mut self, lease: Resource<collections::ProjectionLease>) -> wasmtime::Result<()> {
        self.table.delete(lease)?;
        Ok(())
    }
}

impl<T: 'static> collections::HostProjectionLeaseWithStore<T> for HasSelf<TestHost> {
    async fn read(
        _accessor: &Accessor<T, Self>,
        _lease: Resource<collections::ProjectionLease>,
        _committed: Option<Vec<u8>>,
        _limits: collections::ReadLimits,
    ) -> wasmtime::Result<Result<collections::Page, collections::ReadError>> {
        wasmtime::bail!("test host grants no projection leases")
    }
}

impl collection_registration::Host for TestHost {}

impl collection_registration::HostRegistrationWriter for TestHost {
    fn drop(
        &mut self,
        writer: Resource<collection_registration::RegistrationWriter>,
    ) -> wasmtime::Result<()> {
        self.table.delete(writer)?;
        Ok(())
    }
}

impl<T: 'static> collection_registration::HostRegistrationWriterWithStore<T> for HasSelf<TestHost> {
    async fn put(
        _accessor: &Accessor<T, Self>,
        _writer: Resource<collection_registration::RegistrationWriter>,
        _key: Vec<u8>,
        _basis: collection_registration::WriteBasis,
        _value: collection_registration::WrittenValue,
    ) -> wasmtime::Result<Result<collections::Stamp, collection_registration::MutationError>> {
        wasmtime::bail!("test host grants no registration writers")
    }

    async fn delete(
        _accessor: &Accessor<T, Self>,
        _writer: Resource<collection_registration::RegistrationWriter>,
        _key: Vec<u8>,
        _basis: collection_registration::WriteBasis,
    ) -> wasmtime::Result<Result<collections::Stamp, collection_registration::MutationError>> {
        wasmtime::bail!("test host grants no registration writers")
    }
}

impl documents::Host for TestHost {}

impl documents::HostDocumentAccess for TestHost {
    fn watch(
        &mut self,
        _access: Resource<documents::DocumentAccess>,
        _selection: documents::WatchSelection,
    ) -> wasmtime::Result<Result<Resource<documents::DocumentWatch>, documents::DocumentError>>
    {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn mutate(
        &mut self,
        _access: Resource<documents::DocumentAccess>,
        _route: documents::FacetRoute,
        _mutation: documents::FacetMutation,
    ) -> wasmtime::Result<Result<Resource<documents::Operation>, documents::DocumentError>> {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn drop(&mut self, access: Resource<documents::DocumentAccess>) -> wasmtime::Result<()> {
        self.table.delete(access)?;
        Ok(())
    }
}

impl documents::HostDocumentWatch for TestHost {
    fn current(
        &mut self,
        _watch: Resource<documents::DocumentWatch>,
    ) -> wasmtime::Result<Result<documents::DocumentSnapshot, documents::DocumentError>> {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn select(
        &mut self,
        _watch: Resource<documents::DocumentWatch>,
        _selection: documents::WatchSelection,
    ) -> wasmtime::Result<Result<(), documents::DocumentError>> {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn refresh(
        &mut self,
        _watch: Resource<documents::DocumentWatch>,
    ) -> wasmtime::Result<Result<(), documents::DocumentError>> {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn drop(&mut self, watch: Resource<documents::DocumentWatch>) -> wasmtime::Result<()> {
        self.table.delete(watch)?;
        Ok(())
    }
}

impl documents::HostOperation for TestHost {
    fn current(
        &mut self,
        _operation: Resource<documents::Operation>,
    ) -> wasmtime::Result<Result<documents::OperationReceipt, documents::DocumentError>> {
        Ok(Err(documents::DocumentError::Denied))
    }

    fn drop(&mut self, operation: Resource<documents::Operation>) -> wasmtime::Result<()> {
        self.table.delete(operation)?;
        Ok(())
    }
}

impl capability_bank::Host for TestHost {
    fn publish_presentation(
        &mut self,
        _name: String,
        _props_schema: Option<String>,
    ) -> wasmtime::Result<
        Result<Resource<capability_bank::PublishedCapability>, capability_bank::CapabilityError>,
    > {
        // The rig has no capability bank; the guest only needs a lease to hand back.
        Ok(Ok(self.table.push(TestPublished)?))
    }

    fn publish_call(
        &mut self,
        _name: String,
        _contract: String,
    ) -> wasmtime::Result<
        Result<Resource<capability_bank::PublishedCapability>, capability_bank::CapabilityError>,
    > {
        // Like presentations: the rig serves no calls, the guest only needs a lease to hand back.
        Ok(Ok(self.table.push(TestPublished)?))
    }
}

impl capability_bank::HostCapabilityRef for TestHost {
    fn status(
        &mut self,
        _reference: Resource<capability_bank::CapabilityRef>,
    ) -> wasmtime::Result<capability_bank::RefStatus> {
        Ok(capability_bank::RefStatus::Revoked)
    }

    fn drop(
        &mut self,
        reference: Resource<capability_bank::CapabilityRef>,
    ) -> wasmtime::Result<()> {
        self.table.delete(reference)?;
        Ok(())
    }
}

impl<T: 'static> capability_bank::HostCapabilityRefWithStore<T> for HasSelf<TestHost> {
    async fn call(
        _accessor: &Accessor<T, Self>,
        _reference: Resource<capability_bank::CapabilityRef>,
        _request: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, capability_bank::CallError>> {
        Ok(Err(capability_bank::CallError::Capability(
            capability_bank::CapabilityError::LimitExceeded,
        )))
    }

    async fn retain_call(
        _accessor: &Accessor<T, Self>,
        _reference: Resource<capability_bank::CapabilityRef>,
    ) -> wasmtime::Result<
        Result<Resource<capability_bank::CallBinding>, capability_bank::CapabilityError>,
    > {
        Ok(Err(capability_bank::CapabilityError::LimitExceeded))
    }

    async fn redeem_presentation(
        _accessor: &Accessor<T, Self>,
        _reference: Resource<capability_bank::CapabilityRef>,
        _props: Option<capability_bank::PropInput>,
    ) -> wasmtime::Result<
        Result<Resource<capability_bank::PresentationComponent>, capability_bank::CapabilityError>,
    > {
        Ok(Err(capability_bank::CapabilityError::LimitExceeded))
    }

    async fn status_changed(
        _accessor: &Accessor<T, Self>,
        _reference: Resource<capability_bank::CapabilityRef>,
        _seen: capability_bank::RefStatus,
    ) -> wasmtime::Result<()> {
        unreachable!("the counter fixture follows no provider");
    }
}

impl capability_bank::HostCallBinding for TestHost {
    fn drop(&mut self, binding: Resource<capability_bank::CallBinding>) -> wasmtime::Result<()> {
        self.table.delete(binding)?;
        Ok(())
    }
}

impl<T: 'static> capability_bank::HostCallBindingWithStore<T> for HasSelf<TestHost> {
    async fn call(
        _accessor: &Accessor<T, Self>,
        _binding: Resource<capability_bank::CallBinding>,
        _request: Vec<u8>,
    ) -> wasmtime::Result<Result<Vec<u8>, capability_bank::CallError>> {
        Ok(Err(capability_bank::CallError::Capability(
            capability_bank::CapabilityError::LimitExceeded,
        )))
    }
}

impl capability_bank::HostPresentationComponent for TestHost {
    fn set_props(
        &mut self,
        _proxy: Resource<capability_bank::PresentationComponent>,
        _props: capability_bank::PropInput,
    ) -> wasmtime::Result<Result<(), capability_bank::CapabilityError>> {
        Ok(Err(capability_bank::CapabilityError::Revoked))
    }

    fn component(
        &mut self,
        _proxy: Resource<capability_bank::PresentationComponent>,
    ) -> wasmtime::Result<Result<Resource<ComponentRef>, capability_bank::CapabilityError>> {
        Ok(Err(capability_bank::CapabilityError::LimitExceeded))
    }

    fn drop(
        &mut self,
        proxy: Resource<capability_bank::PresentationComponent>,
    ) -> wasmtime::Result<()> {
        self.table.delete(proxy)?;
        Ok(())
    }
}

impl<T: 'static> capability_bank::HostPresentationComponentWithStore<T> for HasSelf<TestHost> {
    async fn revoked(
        _accessor: &Accessor<T, Self>,
        _proxy: Resource<capability_bank::PresentationComponent>,
    ) -> wasmtime::Result<()> {
        unreachable!("the counter fixture follows no provider");
    }
}

impl capability_bank::HostPublishedCapability for TestHost {
    fn reference(
        &mut self,
        _published: Resource<capability_bank::PublishedCapability>,
    ) -> wasmtime::Result<
        Result<Resource<capability_bank::CapabilityRef>, capability_bank::CapabilityError>,
    > {
        Ok(Ok(self.table.push(TestReference)?))
    }

    fn drop(
        &mut self,
        published: Resource<capability_bank::PublishedCapability>,
    ) -> wasmtime::Result<()> {
        self.table.delete(published)?;
        Ok(())
    }
}

pub struct ComponentRef;

/// A stand-in publication lease: the rig's guests publish a presentation and never redeem it.
pub struct TestPublished;
pub struct TestReference;

impl presentation::Host for TestHost {}

impl presentation::HostComponentRef for TestHost {
    fn drop(&mut self, component: Resource<ComponentRef>) -> wasmtime::Result<()> {
        self.table.delete(component)?;
        Ok(())
    }
}
impl presentation::HostMountPoint for TestHost {
    fn open(
        &mut self,
        placement: Resource<Placement>,
    ) -> wasmtime::Result<Result<Resource<Surface>, PresentationError>> {
        let granted = self.table.get(&placement)?;
        if !granted.alive.load(Ordering::Acquire) {
            return Ok(Err(PresentationError::Revoked));
        }
        let alive = Arc::clone(&granted.alive);
        let root = granted.root;
        let backend = match root {
            Some(_) => Backend::Blitz { revisions: 0 },
            None => Backend::Recording(Vec::new()),
        };
        self.next_surface = self.next_surface.checked_add(1).unwrap();
        let identity = self.next_surface;
        let surface = self.table.push(Surface {
            alive,
            backend: Arc::new(Mutex::new(backend)),
            identity,
        })?;
        assert!(self.routes.insert(identity, vec![surface.rep()]).is_none());
        if let Some(root) = root {
            BLITZ.with(|blitz| {
                let previous = blitz
                    .borrow_mut()
                    .states
                    .insert(identity, DioxusState::create(root));
                assert!(
                    previous.is_none(),
                    "surface identity reused while still mounted"
                );
            });
        }
        Ok(Ok(surface))
    }
    fn drop(&mut self, placement: Resource<Placement>) -> wasmtime::Result<()> {
        self.table.delete(placement)?;
        Ok(())
    }
}
impl presentation::HostSurface for TestHost {
    fn apply(
        &mut self,
        surface: Resource<Surface>,
        edits: Vec<presentation::Mutation>,
    ) -> wasmtime::Result<Result<u64, PresentationError>> {
        let Self { table, .. } = self;
        let surface = table.get_mut(&surface)?;
        if !surface.alive.load(Ordering::Acquire) {
            return Ok(Err(PresentationError::Revoked));
        }
        match &mut *surface.backend.lock().unwrap() {
            Backend::Recording(batches) => {
                let mut writer = RecordingWriter::default();
                replay(&edits, &mut writer);
                batches.push(writer.0);
                Ok(Ok(batches.len().try_into().unwrap()))
            }
            Backend::Blitz { revisions } => {
                let applied = BLITZ.with(|blitz| {
                    let mut blitz = blitz.borrow_mut();
                    let BlitzTree { doc, states } = &mut *blitz;
                    let state = states
                        .get_mut(&surface.identity)
                        .expect("a Blitz surface always has tree state");
                    let doc = doc.as_mut().expect("a Blitz placement implies a document");
                    let mut writer = state.writer(doc);
                    replay(&edits, &mut writer);
                    *revisions += 1;
                    *revisions
                });
                Ok(Ok(applied))
            }
        }
    }
    fn element_command(
        &mut self,
        _surface: Resource<Surface>,
        _element: u32,
        _command: presentation::ElementCommand,
    ) -> wasmtime::Result<Result<(), PresentationError>> {
        Ok(Err(PresentationError::Unsupported(
            "element commands".into(),
        )))
    }

    fn retain(
        &mut self,
        surface: Resource<Surface>,
    ) -> wasmtime::Result<Result<Resource<Surface>, PresentationError>> {
        let surface = self.table.get(&surface)?;
        if !surface.alive.load(Ordering::Acquire) {
            return Ok(Err(PresentationError::Revoked));
        }
        let retained = surface.clone();
        let identity = surface.identity;
        let retained = self.table.push(retained)?;
        self.routes.get_mut(&identity).unwrap().push(retained.rep());
        Ok(Ok(retained))
    }

    fn identity(&mut self, surface: Resource<Surface>) -> wasmtime::Result<u64> {
        Ok(self.table.get(&surface)?.identity)
    }

    fn drop(&mut self, surface: Resource<Surface>) -> wasmtime::Result<()> {
        let rep = surface.rep();
        let surface = self.table.delete(surface)?;
        let routes = self.routes.get_mut(&surface.identity).unwrap();
        routes.retain(|routed| *routed != rep);
        if Arc::strong_count(&surface.backend) > 1 {
            return Ok(());
        }
        assert!(routes.is_empty());
        self.routes.remove(&surface.identity);
        BLITZ.with(|blitz| {
            let mut blitz = blitz.borrow_mut();
            if let Some(state) = blitz.states.remove(&surface.identity)
                && let Some(doc) = blitz.doc.as_mut()
            {
                let root = state.element_to_node_id(ElementId::ROOT);
                let mut mutator = doc.mutate();
                for child in mutator.child_ids(root) {
                    mutator.remove_and_drop_node(child);
                }
            }
        });
        Ok(())
    }
}

fn click_event(revision: u64, element: u32) -> Event {
    let html = dioxus_html::HtmlEvent {
        element: dioxus_core::ElementId::from_raw(element as usize),
        name: "click".into(),
        bubbles: true,
        data: dioxus_html::EventData::Mouse(dioxus_html::SerializedMouseData::default()),
    };
    Event {
        revision,
        element: html.element.raw().try_into().unwrap(),
        name: html.name,
        bubbles: html.bubbles,
        data_json: serde_json::to_string(&html.data).unwrap(),
    }
}

fn sdk_text_edits(dom: &mut crate::GuestDom, target: dioxus_core::RenderTargetId) -> Vec<String> {
    dom.edits
        .get_mut(&target)
        .unwrap()
        .take()
        .into_iter()
        .filter_map(|edit| match edit {
            crate::presentation::Mutation::CreateText(text)
            | crate::presentation::Mutation::SetText(text) => Some(text),
            _ => None,
        })
        .collect()
}

fn sdk_click(dom: &mut crate::GuestDom, target: dioxus_core::RenderTargetId) {
    let event = dioxus_core::Event::new(
        dioxus_html::EventData::Mouse(dioxus_html::SerializedMouseData::default()).into_any(),
        true,
    );
    dom.dom
        .runtime()
        .handle_event_for_target(target, "click", event, ElementId::from_raw(1));
    dom.render().unwrap();
}

#[test]
fn sdk_each_mount_runs_its_own_render_scope_and_mounting_one_does_not_rerun_another() {
    use dioxus::prelude::*;
    use std::cell::Cell;
    use std::rc::Rc;

    /// Runs once per render of a mount's scope, so it counts how often any mount re-rendered.
    fn counter(renders: Rc<Cell<usize>>) -> Element {
        renders.set(renders.get() + 1);
        let mut count = use_signal(|| 0_u64);
        rsx! { button { onclick: move |_| count += 1, "{count}" } }
    }

    let renders = Rc::new(Cell::new(0));
    let mut dom = crate::GuestDom::new_with_props(counter, Rc::clone(&renders));
    // No mount, no render: a presentation is rendered only for the surfaces that show it.
    assert_eq!(renders.get(), 0);
    let first = dom.mount_target(100, None);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, first), ["0"]);
    assert_eq!(renders.get(), 1);
    let second = dom.mount_target(101, None);
    dom.render().unwrap();
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(sdk_text_edits(&mut dom, second), ["0"]);
    assert_eq!(
        renders.get(),
        2,
        "mounting a surface renders only that surface"
    );

    // A hook in the render closure is the mount's own: a click moves only its mount.
    sdk_click(&mut dom, second);
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(sdk_text_edits(&mut dom, second), ["1"]);
    assert_eq!(renders.get(), 3);
    sdk_click(&mut dom, second);
    assert_eq!(sdk_text_edits(&mut dom, second), ["2"]);
    sdk_click(&mut dom, first);
    assert_eq!(sdk_text_edits(&mut dom, first), ["1"]);
    assert!(sdk_text_edits(&mut dom, second).is_empty());
    assert_eq!(renders.get(), 5);

    dom.unmount_target(101);
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(
        renders.get(),
        5,
        "unmounting a surface does not re-render its siblings"
    );
    assert!(!dom.edits.contains_key(&second));

    // A fresh mount starts from fresh hook state, not the state a sibling or a predecessor left.
    let third = dom.mount_target(102, None);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, third), ["0"]);
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(renders.get(), 6);

    dom.unmount_target(100);
    dom.unmount_target(102);
    assert!(dom.edits.is_empty());
    for identity in 103..111 {
        let target = dom.mount_target(identity, None);
        dom.render().unwrap();
        assert_eq!(sdk_text_edits(&mut dom, target), ["0"]);
        dom.unmount_target(identity);
        assert!(dom.edits.is_empty());
    }
}

#[test]
fn sdk_colliding_element_ids_dispatch_only_to_the_selected_target_scope() {
    use dioxus::prelude::*;

    #[component]
    fn LocalCounter() -> Element {
        let mut count = use_signal(|| 0_u64);
        rsx! { button { onclick: move |_| count += 1, "{count}" } }
    }

    fn app() -> Element {
        rsx! { LocalCounter {} }
    }

    let mut dom = crate::GuestDom::new(app);
    let first = dom.mount_target(1, None);
    let second = dom.mount_target(2, None);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, first), ["0"]);
    assert_eq!(sdk_text_edits(&mut dom, second), ["0"]);
    sdk_click(&mut dom, second);
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(sdk_text_edits(&mut dom, second), ["1"]);
    sdk_click(&mut dom, first);
    assert_eq!(sdk_text_edits(&mut dom, first), ["1"]);
    assert!(sdk_text_edits(&mut dom, second).is_empty());
    dom.unmount_target(1);
    sdk_click(&mut dom, second);
    assert_eq!(sdk_text_edits(&mut dom, second), ["2"]);
    dom.unmount_target(2);
}

#[test]
fn sdk_external_updates_render_into_live_mounts_and_later_mounts() {
    use dioxus::prelude::*;
    use std::cell::Cell;
    use std::rc::Rc;

    /// What the guest runtime provides at the root of a presentation, as its change tick.
    #[derive(Clone, Copy)]
    struct Shared(Signal<u64>);

    let external = Rc::new(Cell::new(None));
    let published = Rc::clone(&external);
    let mut dom = crate::GuestDom::with_setup(
        move || {
            let count = use_hook(|| {
                let count = Signal::new(0_u64);
                published.set(Some(count));
                count
            });
            use_context_provider(|| Shared(count));
        },
        Rc::new(|| {
            let count = use_context::<Shared>().0;
            rsx! { button { "{count}" } }
        }),
    );
    let mut count = external.get().unwrap();
    count.set(17);
    dom.render().unwrap();
    let first = dom.mount_target(10, None);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, first), ["17"]);
    let second = dom.mount_target(11, None);
    dom.render().unwrap();
    assert!(sdk_text_edits(&mut dom, first).is_empty());
    assert_eq!(sdk_text_edits(&mut dom, second), ["17"]);
    count.set(18);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, first), ["18"]);
    assert_eq!(sdk_text_edits(&mut dom, second), ["18"]);
    dom.unmount_target(10);
    count.set(19);
    dom.render().unwrap();
    assert_eq!(sdk_text_edits(&mut dom, second), ["19"]);
    assert!(!dom.edits.contains_key(&first));
    dom.unmount_target(11);
}

/// A read the host cannot answer comes back as an error reply, which the guest surfaces as the
/// standard Dioxus `MountedError`, and a value reply decodes. Drives the guest's reply plumbing
/// directly: a native test has no surface to send a command over.
#[tokio::test]
async fn sdk_element_replies_complete_reads_and_surface_errors_as_mounted_errors() {
    fn offset_x(value: &serde_json::Value) -> f64 {
        value["x"].as_f64().unwrap()
    }
    fn app() -> dioxus_core::Element {
        dioxus_core::VNode::empty()
    }
    let dom = crate::GuestDom::new(app);

    let (answered, wait) = dom.replies.begin();
    dom.complete_reply(&serde_json::json!({"request": answered, "value": {"x": 3.0, "y": 4.0}}));
    assert_eq!(crate::guest::settle(wait, offset_x).await.unwrap(), 3.0);

    let (refused, wait) = dom.replies.begin();
    assert_ne!(answered, refused);
    dom.complete_reply(&serde_json::json!({"request": refused, "error": "not measurable"}));
    let error = crate::guest::settle(wait, offset_x).await.unwrap_err();
    assert!(
        matches!(error, dioxus_html::MountedError::OperationFailed(ref cause) if cause.to_string() == "not measurable"),
        "{error:?}"
    );
}

#[test]
fn sdk_retained_surface_shares_identity_tree_and_revocation() -> wasmtime::Result<()> {
    use presentation::Mutation;
    let mut host = TestHost::new();
    let placement = host.grant_blitz_placement();
    let original =
        presentation::HostMountPoint::open(&mut host, Resource::new_borrow(placement.rep()))?
            .unwrap();
    let retained =
        presentation::HostSurface::retain(&mut host, Resource::new_borrow(original.rep()))?
            .unwrap();
    assert_ne!(original.rep(), retained.rep());
    let identity =
        presentation::HostSurface::identity(&mut host, Resource::new_borrow(original.rep()))?;
    assert_eq!(
        presentation::HostSurface::identity(&mut host, Resource::new_borrow(retained.rep()))?,
        identity,
    );
    presentation::HostSurface::drop(&mut host, original)?;
    presentation::HostSurface::apply(
        &mut host,
        Resource::new_borrow(retained.rep()),
        vec![
            Mutation::PushId(0),
            Mutation::CreateElement(("button".into(), None)),
            Mutation::SetId(1),
            Mutation::CreateText("kept".into()),
            Mutation::AppendChildren(1),
            Mutation::AppendChildren(1),
        ],
    )?
    .unwrap();
    assert_eq!(host.counter_text(&placement), "kept");
    host.table
        .get(&placement)?
        .alive
        .store(false, Ordering::Release);
    assert!(matches!(
        presentation::HostSurface::retain(&mut host, Resource::new_borrow(retained.rep()))?,
        Err(PresentationError::Revoked),
    ));
    assert!(matches!(
        presentation::HostSurface::apply(&mut host, Resource::new_borrow(retained.rep()), vec![])?,
        Err(PresentationError::Revoked),
    ));
    presentation::HostSurface::drop(&mut host, retained)?;
    assert!(host.buttons(&placement).is_empty());
    assert!(BLITZ.with(|blitz| blitz.borrow().states.is_empty()));
    assert!(host.routes.is_empty());
    let next_placement = host.grant_blitz_placement();
    let next =
        presentation::HostMountPoint::open(&mut host, Resource::new_borrow(next_placement.rep()))?
            .unwrap();
    assert_ne!(
        presentation::HostSurface::identity(&mut host, Resource::new_borrow(next.rep()))?,
        identity,
    );
    presentation::HostSurface::drop(&mut host, next)?;
    Ok(())
}

#[test]
fn event_envelope_roundtrips_through_dioxus_without_a_second_payload_schema() {
    let event = click_event(1, 7);
    let json = serde_json::json!({"element": event.element, "name": event.name,
        "bubbles": event.bubbles, "data": serde_json::from_str::<serde_json::Value>(&event.data_json).unwrap()});
    let html: dioxus_html::HtmlEvent = serde_json::from_value(json).unwrap();
    assert_eq!(
        html,
        dioxus_html::HtmlEvent {
            element: dioxus_core::ElementId::from_raw(7),
            name: "click".into(),
            bubbles: true,
            data: dioxus_html::EventData::Mouse(dioxus_html::SerializedMouseData::default()),
        }
    );
}

fn assert_batches(actual: &[Vec<Mutation>], expected: &[Vec<Mutation>]) {
    assert_eq!(actual, expected);
}

fn counter_click_element(batch: &[Mutation]) -> u32 {
    let mut tree = clay_surface::SurfaceTree::new();
    tree.apply(batch).unwrap();
    tree.listener_id("button", "click").unwrap().raw() as u32
}

/// The same counter rendered natively through a host `WriteMutations`. If the guest's batches
/// match this, the wire preserved Dioxus's edit stream exactly across the address space.
fn expected_counter_batches(event_count: u64) -> Vec<Vec<Mutation>> {
    use dioxus::prelude::*;
    use dioxus_core::RenderTargetId;
    use dioxus_core::VirtualDom;
    use dioxus_html::EventData;
    use dioxus_html::SerializedHtmlEventConverter;
    use dioxus_html::SerializedMouseData;

    fn counter() -> Element {
        let mut count = use_signal(|| Some(0_u64));
        let current = count();
        rsx! {
            div { class: "ct-counter",
                // The guest sets its stylesheet through `document::Style`; here there is no
                // document, so it renders nothing, as it does in the guest's tree.
                document::Style { "" }
                clay_dioxus_kit::Button {
                    variant: clay_dioxus_kit::ButtonVariant::Outline,
                    label: "Increment Wasm counter".to_owned(),
                    disabled: current.is_none(),
                    onclick: move |()| count.set(Some(count().unwrap() + 1)),
                    if let Some(count) = current { "{count}" } else { "Loading counter" }
                }
                {Option::<VNode>::None}
            }
        }
    }

    dioxus_html::set_event_converter(Box::new(SerializedHtmlEventConverter));
    let mut dom = VirtualDom::new(counter);
    let mut batches = Vec::with_capacity(event_count as usize + 1);
    let mut writer = RecordingWriter::default();
    dom.rebuild(&mut writer);
    batches.push(std::mem::take(&mut writer.0));
    let element = ElementId::from_raw(counter_click_element(&batches[0]) as usize);
    for _ in 0..event_count {
        let event = dioxus_core::Event::new(
            EventData::Mouse(SerializedMouseData::default()).into_any(),
            true,
        );
        dom.runtime()
            .handle_event_for_target(RenderTargetId::ROOT, "click", event, element);
        dom.render_immediate(&mut writer);
        batches.push(std::mem::take(&mut writer.0));
    }
    batches
}

#[test]
fn initial_batch_is_a_real_tree_not_an_opaque_blob() {
    let batches = expected_counter_batches(1);
    // The initial build creates a button carrying a click listener with a text child.
    assert!(
        batches[0]
            .iter()
            .any(|m| matches!(m, Mutation::CreateElement((tag, _)) if tag == "button"))
    );
    assert!(
        batches[0]
            .iter()
            .any(|m| matches!(m, Mutation::AddEventListener(name) if name == "click"))
    );
    assert!(
        batches[0]
            .iter()
            .any(|m| matches!(m, Mutation::CreateText(text) if text == "0"))
    );
    // A click only updates the text node; it does not rebuild the tree.
    assert_eq!(
        batches[1]
            .iter()
            .filter(|m| matches!(m, Mutation::CreateElement(_)))
            .count(),
        0
    );
    assert!(
        batches[1]
            .iter()
            .any(|m| matches!(m, Mutation::SetText(text) if text == "1"))
    );
}

#[tokio::test]
async fn shared_store_probe_pins_cross_incarnation_failure_after_guest_trap() -> wasmtime::Result<()>
{
    let engine = engine()?;
    let component = Component::new(&engine, counter_component())?;
    let mut linker = Linker::new(&engine);
    wasmtime_wasi::p3::add_to_linker(&mut linker)?;
    host_bindings::MicroClient::add_to_linker::<_, HasSelf<TestHost>>(&mut linker, |host| host)?;
    let mut store = Store::new(&engine, TestHost::new());
    let first = TestHost::start(&mut store, &component, &linker).await?;
    let events = first.townframe_dayframe_presentation_events();
    let denied = store
        .data_mut()
        .table
        .push(Placement::synthetic(Arc::new(AtomicBool::new(false))))?;
    assert!(matches!(
        events
            .call_mount(&mut store, "view", Resource::new_borrow(denied.rep()), None)
            .await?,
        Err(PresentationError::Revoked)
    ));
    let first_lifetime = Arc::new(AtomicBool::new(true));
    let placement = store
        .data_mut()
        .table
        .push(Placement::synthetic(Arc::clone(&first_lifetime)))?;
    let surface = events
        .call_mount(
            &mut store,
            "view",
            Resource::new_borrow(placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let expected_batches = expected_counter_batches(4);
    let element = counter_click_element(&expected_batches[0]);
    let click = |revision| click_event(revision, element);
    for revision in 1..=2 {
        let response = events
            .call_dispatch(
                &mut store,
                Resource::new_borrow(surface.rep()),
                &click(revision),
            )
            .await?;
        assert!(!response.prevent_default && !response.stop_propagation);
    }
    assert_batches(
        &store.data().table.get(&surface)?.batches(),
        &expected_batches[..3],
    );

    // A second instance of the same compiled component has a separate counter/address space.
    let second = TestHost::start(&mut store, &component, &linker).await?;
    let second_events = second.townframe_dayframe_presentation_events();
    let second_placement = store
        .data_mut()
        .table
        .push(Placement::synthetic(Arc::new(AtomicBool::new(true))))?;
    let second_surface = second_events
        .call_mount(
            &mut store,
            "view",
            Resource::new_borrow(second_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    second_events
        .call_dispatch(
            &mut store,
            Resource::new_borrow(second_surface.rep()),
            &click(1),
        )
        .await?;
    assert_batches(
        &store.data().table.get(&second_surface)?.batches(),
        &expected_batches[..2],
    );
    events
        .call_dispatch(&mut store, Resource::new_borrow(surface.rep()), &click(3))
        .await?;
    let expected = &expected_batches[..4];
    assert_batches(&store.data().table.get(&surface)?.batches(), expected);

    let mut malformed = click(4);
    malformed.data_json = "invalid JSON".into();
    let error = events
        .call_dispatch(&mut store, Resource::new_borrow(surface.rep()), &malformed)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<wasmtime::Trap>(),
        Some(&wasmtime::Trap::UnreachableCodeReached)
    );
    assert_batches(&store.data().table.get(&surface)?.batches(), expected);
    let error = second_events
        .call_dispatch(
            &mut store,
            Resource::new_borrow(second_surface.rep()),
            &click(2),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<wasmtime::Trap>(),
        Some(&wasmtime::Trap::CannotEnterComponent)
    );
    assert_batches(
        &store.data().table.get(&second_surface)?.batches(),
        &expected_batches[..2],
    );
    Ok(())
}

#[tokio::test]
async fn separate_stores_isolate_guest_traps() -> wasmtime::Result<()> {
    let engine = engine()?;
    let component = Component::new(&engine, counter_component())?;
    let mut linker = Linker::new(&engine);
    wasmtime_wasi::p3::add_to_linker(&mut linker)?;
    host_bindings::MicroClient::add_to_linker::<_, HasSelf<TestHost>>(&mut linker, |host| host)?;
    let create = || async {
        let mut store = Store::new(&engine, TestHost::new());
        let guest = TestHost::start(&mut store, &component, &linker).await?;
        let alive = Arc::new(AtomicBool::new(true));
        let placement = store
            .data_mut()
            .table
            .push(Placement::synthetic(Arc::clone(&alive)))?;
        let surface = guest
            .townframe_dayframe_presentation_events()
            .call_mount(
                &mut store,
                "view",
                Resource::new_borrow(placement.rep()),
                None,
            )
            .await?
            .unwrap();
        Ok::<_, wasmtime::Error>((store, guest, surface))
    };
    let (mut first_store, first_guest, first_surface) = create().await?;
    let (mut second_store, second_guest, second_surface) = create().await?;
    let expected_batches = expected_counter_batches(2);
    let element = counter_click_element(&expected_batches[0]);
    let click = |revision| click_event(revision, element);
    let first_events = first_guest.townframe_dayframe_presentation_events();
    let second_events = second_guest.townframe_dayframe_presentation_events();
    first_events
        .call_dispatch(
            &mut first_store,
            Resource::new_borrow(first_surface.rep()),
            &click(1),
        )
        .await?;
    second_events
        .call_dispatch(
            &mut second_store,
            Resource::new_borrow(second_surface.rep()),
            &click(1),
        )
        .await?;
    // No `?` inside this chain: an early return would hold the store borrow across the dispatch
    // calls that follow.
    let first_before_close = first_store
        .data()
        .table
        .get(&first_surface)
        .expect("surface is live")
        .batches()
        .to_vec();
    let second_after_first_click = second_store.data().table.get(&second_surface)?.batches();
    assert_batches(&first_before_close, &second_after_first_click);
    let mut malformed = click(2);
    malformed.data_json = "invalid JSON".into();
    let error = first_events
        .call_dispatch(
            &mut first_store,
            Resource::new_borrow(first_surface.rep()),
            &malformed,
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<wasmtime::Trap>(),
        Some(&wasmtime::Trap::UnreachableCodeReached)
    );
    second_events
        .call_dispatch(
            &mut second_store,
            Resource::new_borrow(second_surface.rep()),
            &click(2),
        )
        .await?;
    assert_batches(
        &first_store.data().table.get(&first_surface)?.batches(),
        &first_before_close,
    );
    assert_batches(
        &second_store.data().table.get(&second_surface)?.batches(),
        &expected_batches[..3],
    );
    Ok(())
}

/// A host wired to the real Blitz backend, with the counter component ready to instantiate.
struct BlitzRig {
    store: Store<TestHost>,
    component: Component,
    linker: Linker<TestHost>,
}

impl BlitzRig {
    fn new() -> wasmtime::Result<Self> {
        let engine = engine()?;
        let component = Component::new(&engine, counter_component())?;
        let mut linker = Linker::new(&engine);
        wasmtime_wasi::p3::add_to_linker(&mut linker)?;
        host_bindings::MicroClient::add_to_linker::<_, HasSelf<TestHost>>(&mut linker, |host| {
            host
        })?;
        Ok(Self {
            store: Store::new(&engine, TestHost::new()),
            component,
            linker,
        })
    }

    async fn spawn(&mut self) -> wasmtime::Result<host_bindings::MicroClient> {
        TestHost::start(&mut self.store, &self.component, &self.linker).await
    }

    fn grant(&mut self) -> Resource<Placement> {
        self.store.data_mut().grant_blitz_placement()
    }

    fn counter_text(&self, placement: &Resource<Placement>) -> String {
        self.store.data().counter_text(placement)
    }

    fn has_click_listener(&self, placement: &Resource<Placement>) -> bool {
        self.store.data().has_click_listener(placement)
    }

    fn buttons(&self, placement: &Resource<Placement>) -> Vec<NodeId> {
        self.store.data().buttons(placement)
    }

    /// Dispatches a click on `target` in the Blitz document by resolving the owning surface and
    /// `data-dioxus-id` element, releasing the document borrow, and invoking the guest's
    /// `presentation-events.dispatch` (which re-entrantly applies mutations into the document).
    async fn click(
        &mut self,
        guest: &host_bindings::MicroClient,
        target: NodeId,
    ) -> wasmtime::Result<
        host_bindings::exports::townframe::dayframe::presentation_events::EventResponse,
    > {
        let (rep, event) = self
            .store
            .data()
            .resolve_click(target)
            .expect("target node must belong to a mounted Blitz surface with a listener");
        guest
            .townframe_dayframe_presentation_events()
            .call_dispatch(&mut self.store, Resource::new_borrow(rep), &event)
            .await
    }
}

#[tokio::test]
async fn blitz_backend_renders_a_guest_component_into_a_real_tree() -> wasmtime::Result<()> {
    let mut rig = BlitzRig::new()?;
    let guest = rig.spawn().await?;
    let events = guest.townframe_dayframe_presentation_events();
    let placement = rig.grant();
    let _surface = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(placement.rep()),
            None,
        )
        .await?
        .unwrap();

    // The initial batch built a real retained subtree with a registered listener, not a blob.
    assert_eq!(rig.counter_text(&placement), "0");
    assert!(rig.has_click_listener(&placement));
    let button = rig.buttons(&placement)[0];

    // Real Blitz DOM clicks on the button node update that same node in place across re-entrant apply.
    for expected in ["1", "2"] {
        let response = rig.click(&guest, button).await?;
        assert!(!response.prevent_default && !response.stop_propagation);
        assert_eq!(rig.counter_text(&placement), expected);
        assert_eq!(rig.buttons(&placement), vec![button]);
    }
    Ok(())
}

#[tokio::test]
async fn two_surfaces_in_one_document_keep_independent_subtrees() -> wasmtime::Result<()> {
    let mut rig = BlitzRig::new()?;
    let first = rig.spawn().await?;
    let second = rig.spawn().await?;
    let first_events = first.townframe_dayframe_presentation_events();
    let second_events = second.townframe_dayframe_presentation_events();

    let first_placement = rig.grant();
    let second_placement = rig.grant();
    let _first_surface = first_events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let _second_surface = second_events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(second_placement.rep()),
            None,
        )
        .await?
        .unwrap();

    assert_eq!(rig.counter_text(&first_placement), "0");
    assert_eq!(rig.counter_text(&second_placement), "0");

    let first_button = rig.buttons(&first_placement)[0];
    let second_button = rig.buttons(&second_placement)[0];
    assert_ne!(first_button, second_button);

    // Both guests address their button as element 1 (`data-dioxus-id="1"`). Routing by Blitz NodeId
    // and per-surface `DioxusState` keeps them apart.
    for _ in 0..2 {
        rig.click(&first, first_button).await?;
    }
    rig.click(&second, second_button).await?;

    assert_eq!(rig.counter_text(&first_placement), "2");
    assert_eq!(rig.counter_text(&second_placement), "1");
    Ok(())
}

#[tokio::test]
async fn wasm_one_incarnation_shares_state_across_live_surfaces_and_remounts()
-> wasmtime::Result<()> {
    let mut rig = BlitzRig::new()?;
    let guest = rig.spawn().await?;
    let events = guest.townframe_dayframe_presentation_events();
    let first_placement = rig.grant();
    let second_placement = rig.grant();
    let first = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let second = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(second_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let first_identity = presentation::HostSurface::identity(
        rig.store.data_mut(),
        Resource::new_borrow(first.rep()),
    )?;
    let second_identity = presentation::HostSurface::identity(
        rig.store.data_mut(),
        Resource::new_borrow(second.rep()),
    )?;
    assert_ne!(first_identity, second_identity);
    assert_eq!(rig.store.data().routes[&first_identity].len(), 2);
    assert_eq!(rig.store.data().routes[&second_identity].len(), 2);
    let first_button = rig.buttons(&first_placement)[0];
    let second_button = rig.buttons(&second_placement)[0];
    // The standalone count is the micro's data and the counter's global signal notifies the
    // presentation, so a click in one mount re-renders the other with the new count.
    rig.click(&guest, first_button).await?;
    assert_eq!(rig.counter_text(&first_placement), "1");
    assert_eq!(rig.counter_text(&second_placement), "1");
    rig.click(&guest, second_button).await?;
    assert_eq!(rig.counter_text(&first_placement), "2");
    assert_eq!(rig.counter_text(&second_placement), "2");
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(first.rep()))
        .await?;
    assert_eq!(rig.store.data().routes[&first_identity].len(), 1);
    presentation::HostSurface::drop(rig.store.data_mut(), first)?;
    assert!(rig.buttons(&first_placement).is_empty());
    assert_eq!(BLITZ.with(|blitz| blitz.borrow().states.len()), 1);
    assert!(!rig.store.data().routes.contains_key(&first_identity));
    rig.click(&guest, second_button).await?;
    assert_eq!(rig.counter_text(&second_placement), "3");
    assert_eq!(rig.buttons(&second_placement), [second_button]);

    let remounted = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let remounted_identity = presentation::HostSurface::identity(
        rig.store.data_mut(),
        Resource::new_borrow(remounted.rep()),
    )?;
    assert_ne!(remounted_identity, first_identity);
    assert_ne!(remounted_identity, second_identity);
    assert_eq!(rig.counter_text(&first_placement), "3");
    let remounted_button = rig.buttons(&first_placement)[0];
    rig.click(&guest, remounted_button).await?;
    assert_eq!(rig.counter_text(&first_placement), "4");
    assert_eq!(rig.counter_text(&second_placement), "4");
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(second.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), second)?;
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(remounted.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), remounted)?;
    assert!(BLITZ.with(|blitz| blitz.borrow().states.is_empty()));
    assert!(rig.store.data().routes.is_empty());

    let last = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    assert_eq!(rig.counter_text(&first_placement), "4");
    let last_button = rig.buttons(&first_placement)[0];
    rig.click(&guest, last_button).await?;
    assert_eq!(rig.counter_text(&first_placement), "5");
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(last.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), last)?;
    assert!(BLITZ.with(|blitz| blitz.borrow().states.is_empty()));
    assert!(rig.store.data().routes.is_empty());
    Ok(())
}

#[tokio::test]
async fn wasm_revoked_target_does_not_trap_or_invalidate_live_siblings() -> wasmtime::Result<()> {
    let mut rig = BlitzRig::new()?;
    let guest = rig.spawn().await?;
    let events = guest.townframe_dayframe_presentation_events();
    let first_placement = rig.grant();
    let second_placement = rig.grant();
    let first = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let second = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(second_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let first_identity = presentation::HostSurface::identity(
        rig.store.data_mut(),
        Resource::new_borrow(first.rep()),
    )?;
    rig.store
        .data()
        .table
        .get(&first_placement)?
        .alive
        .store(false, Ordering::Release);
    let button = rig.buttons(&second_placement)[0];
    rig.click(&guest, button).await?;
    assert_eq!(rig.counter_text(&second_placement), "1");
    assert_eq!(rig.counter_text(&first_placement), "0");
    // The click re-renders every mount of the presentation, so the revoked surface is written
    // to, found revoked, and dropped without touching its live sibling.
    assert_eq!(rig.store.data().routes[&first_identity].len(), 1);
    rig.click(&guest, button).await?;
    assert_eq!(rig.counter_text(&second_placement), "2");
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(first.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), first)?;
    assert!(rig.buttons(&first_placement).is_empty());
    assert!(matches!(
        events
            .call_mount(
                &mut rig.store,
                "view",
                Resource::new_borrow(first_placement.rep()),
                None
            )
            .await?,
        Err(PresentationError::Revoked),
    ));
    let replacement_placement = rig.grant();
    let replacement = events
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(replacement_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    assert_eq!(rig.counter_text(&replacement_placement), "2");
    let replacement_button = rig.buttons(&replacement_placement)[0];
    rig.click(&guest, replacement_button).await?;
    assert_eq!(rig.counter_text(&replacement_placement), "3");
    assert_eq!(rig.counter_text(&second_placement), "3");
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(second.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), second)?;
    events
        .call_unmount(&mut rig.store, Resource::new_borrow(replacement.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), replacement)?;
    assert!(BLITZ.with(|blitz| blitz.borrow().states.is_empty()));
    assert!(rig.store.data().routes.is_empty());
    Ok(())
}

#[tokio::test]
async fn dropping_a_blitz_surface_withdraws_its_subtree_without_disturbing_siblings()
-> wasmtime::Result<()> {
    let mut rig = BlitzRig::new()?;
    let first = rig.spawn().await?;
    let second = rig.spawn().await?;

    let first_placement = rig.grant();
    let second_placement = rig.grant();
    let first_surface = first
        .townframe_dayframe_presentation_events()
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(first_placement.rep()),
            None,
        )
        .await?
        .unwrap();
    let _second_surface = second
        .townframe_dayframe_presentation_events()
        .call_mount(
            &mut rig.store,
            "view",
            Resource::new_borrow(second_placement.rep()),
            None,
        )
        .await?
        .unwrap();

    let first_button = rig.buttons(&first_placement)[0];
    let first_text_child = BLITZ.with(|blitz| {
        blitz
            .borrow()
            .doc
            .as_ref()
            .unwrap()
            .get_node(first_button)
            .unwrap()
            .children[0]
    });
    // Clicking the child text node inside the button bubbles up to the button's `data-dioxus-id`.
    rig.click(&first, first_text_child).await?;
    assert_eq!(rig.counter_text(&first_placement), "1");

    // Dropping the first surface removes its rendered nodes from the Blitz document while leaving
    // the sibling surface intact and interactive.
    first
        .townframe_dayframe_presentation_events()
        .call_unmount(&mut rig.store, Resource::new_borrow(first_surface.rep()))
        .await?;
    presentation::HostSurface::drop(rig.store.data_mut(), first_surface)?;
    assert!(rig.buttons(&first_placement).is_empty());
    assert_eq!(rig.counter_text(&second_placement), "0");

    let second_button = rig.buttons(&second_placement)[0];
    rig.click(&second, second_button).await?;
    assert_eq!(rig.counter_text(&second_placement), "1");
    Ok(())
}

/// Standard `document::Style` with inline text becomes the guest's stylesheet, the text a mount
/// is sent as `set-style-sheet`; `document::Stylesheet` (a `<link>`) is egress and the next
/// flush refuses it. A native test has no surface to send the mutation over, so this reads the
/// guest document where `GuestDom::render` takes it from.
#[test]
fn sdk_document_style_sets_the_stylesheet_and_stylesheet_links_are_refused() {
    use dioxus::document::Style;
    use dioxus::document::Stylesheet;
    use dioxus::prelude::*;

    fn styled() -> Element {
        rsx! {
            Style { ":host {{ display: block }}" }
            p { "content" }
        }
    }
    let mut dom = crate::GuestDom::new(styled);
    dom.mount_target(1, None);
    dom.render().unwrap();
    assert_eq!(
        dom.head.sheet.borrow().as_deref(),
        Some(":host { display: block }")
    );

    fn linked() -> Element {
        rsx! { Stylesheet { href: "https://example.invalid/a.css" } }
    }
    let mut dom = crate::GuestDom::new(linked);
    dom.mount_target(1, None);
    let error = dom.render().unwrap_err();
    assert!(
        matches!(&error, crate::presentation::PresentationError::InvalidBatch(reason) if reason.contains("<link>")),
        "{error:?}"
    );
    assert!(dom.head.sheet.borrow().is_none());
}

/// The hook a micro uses for its stylesheet: a changed sheet must replace the head state, which
/// `GuestDom::render` then sends to each mount. The theme lab's draft preview depends on it.
#[test]
fn a_changed_guest_stylesheet_replaces_the_head_sheet() {
    use dioxus::prelude::*;
    use std::cell::Cell;
    use std::rc::Rc;

    fn app() -> Element {
        let css = use_context::<Signal<&'static str>>();
        rsx! {
            crate::hooks::Stylesheet { css: css() }
            p { "content" }
        }
    }
    let sheet = Rc::new(Cell::new(None::<Signal<&'static str>>));
    let mut dom = crate::GuestDom::with_setup(
        {
            let sheet = Rc::clone(&sheet);
            move || {
                let signal = Signal::new("a { color: red }");
                sheet.set(Some(signal));
                provide_context(signal);
            }
        },
        Rc::new(app),
    );
    dom.mount_target(1, None);
    dom.render().unwrap();
    assert_eq!(dom.head.sheet.borrow().as_deref(), Some("a { color: red }"));
    dom.dom.in_runtime(|| {
        sheet
            .get()
            .expect("the root provided the signal")
            .set("a { color: blue }")
    });
    dom.render().unwrap();
    assert_eq!(
        dom.head.sheet.borrow().as_deref(),
        Some("a { color: blue }")
    );
}

/// `document::Style { media }` wraps the sheet in `@media`, a malformed query is refused, `title`
/// and `nonce` are ignored, and any other attribute refuses the flush.
#[test]
fn sdk_document_style_attributes_are_honoured_ignored_or_refused() {
    use dioxus::document::Style;
    use dioxus::prelude::*;

    fn flush(
        app: fn() -> Element,
    ) -> (
        crate::GuestDom,
        Result<(), crate::presentation::PresentationError>,
    ) {
        let mut dom = crate::GuestDom::new(app);
        dom.mount_target(1, None);
        let result = dom.render();
        (dom, result)
    }

    let (dom, result) =
        flush(|| rsx! { Style { media: "(min-width: 600px)", "a {{ color: red }}" } });
    result.unwrap();
    assert_eq!(
        dom.head.sheet.borrow().as_deref(),
        Some("@media (min-width: 600px) {\na { color: red }\n}")
    );

    let (dom, result) = flush(|| rsx! { Style { title: "t", nonce: "n", "a {{ color: red }}" } });
    result.unwrap();
    assert_eq!(dom.head.sheet.borrow().as_deref(), Some("a { color: red }"));

    for (label, app) in [
        (
            "malformed media",
            (|| rsx! { Style { media: "a }} @import x {{", "a {{ color: red }}" } })
                as fn() -> Element,
        ),
        (
            "empty media",
            || rsx! { Style { media: "  ", "a {{ color: red }}" } },
        ),
        (
            "unknown attribute",
            || rsx! { Style { class: "x", "a {{ color: red }}" } },
        ),
    ] {
        let (dom, result) = flush(app);
        assert!(
            matches!(
                &result,
                Err(crate::presentation::PresentationError::InvalidBatch(_))
            ),
            "{label}: {result:?}"
        );
        assert!(dom.head.sheet.borrow().is_none(), "{label}");
    }
}
