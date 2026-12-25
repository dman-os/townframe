//! The Dioxus guest adapter: one `VirtualDom` per published presentation, one render target and
//! one component instance per granted mount, typed `WriteMutations` batches through
//! `surface.apply`. Feature `dioxus`.
use crate::presentation;
use crate::presentation_events;
use crate::wire;

/// The component references the slots of one [`GuestDom`] mount, by slot id (each mount owns
/// its own table, so a mount's references are released with it). A slot element
/// names its component by id (see [`wire::SLOT_ATTRIBUTE`]) because a reference is a host
/// resource that no Dioxus attribute can carry; the flush that writes the element looks the
/// reference up here and sends it with `mount-component`.
#[derive(Default)]
pub(crate) struct Slots {
    next: std::cell::Cell<u64>,
    held: std::cell::RefCell<
        std::collections::BTreeMap<u64, std::rc::Rc<presentation::ComponentRef>>,
    >,
    /// Ids whose slot element is gone. Their reference is released after the flush rather than
    /// at once, because that flush may still carry the mutation that created the element
    /// (a slot created and dropped between two flushes).
    retired: std::cell::RefCell<Vec<u64>>,
}

impl Slots {
    /// Hold `component` for the slot element about to be created and return its id.
    pub(crate) fn hold(&self, component: std::rc::Rc<presentation::ComponentRef>) -> u64 {
        let id = self.next.get();
        self.next.set(id + 1);
        self.held.borrow_mut().insert(id, component);
        id
    }

    /// The slot element of `id` is gone; release its reference after the next flush.
    pub(crate) fn retire(&self, id: u64) {
        self.retired.borrow_mut().push(id);
    }
}

/// The guest end of the element-command channel of one [`GuestDom`]: the commands sent and
/// still waiting on their reply. The host answers every command with an `element-reply` event, which
/// [`GuestDom::dispatch`] completes here.
#[derive(Default)]
pub(crate) struct ElementReplies {
    next: std::cell::Cell<u64>,
    pending:
        std::cell::RefCell<std::collections::BTreeMap<u64, std::rc::Rc<std::cell::RefCell<Reply>>>>,
}

impl ElementReplies {
    /// Register a command: its request id and the future its `element-reply` completes.
    pub(crate) fn begin(&self) -> (u64, ReplyFuture) {
        let id = self.next.get() + 1;
        self.next.set(id);
        let slot = std::rc::Rc::new(std::cell::RefCell::new(Reply::default()));
        self.pending
            .borrow_mut()
            .insert(id, std::rc::Rc::clone(&slot));
        (id, ReplyFuture(slot))
    }
}

#[derive(Default)]
struct Reply {
    value: Option<Result<serde_json::Value, String>>,
    waker: Option<std::task::Waker>,
}

pub(crate) struct ReplyFuture(std::rc::Rc<std::cell::RefCell<Reply>>);

impl std::future::Future for ReplyFuture {
    type Output = Result<serde_json::Value, String>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let mut reply = self.0.borrow_mut();
        match reply.value.take() {
            Some(value) => std::task::Poll::Ready(value),
            None => {
                reply.waker = Some(cx.waker().clone());
                std::task::Poll::Pending
            }
        }
    }
}

/// What a guest `onmounted` handler gets in its `MountedData`: the imperative half of the
/// element, as element commands over the surface it is mounted on. The surface is held weakly,
/// so a handle kept past the unmount fails instead of keeping the surface alive.
#[derive(Clone)]
struct GuestElement {
    surface: std::rc::Weak<presentation::Surface>,
    element: presentation::NodeId,
    replies: std::rc::Rc<ElementReplies>,
}

type MountedFuture<T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = dioxus_html::MountedResult<T>>>>;

fn operation_failed<T: 'static>(message: String) -> MountedFuture<T> {
    Box::pin(async move {
        Err(dioxus_html::MountedError::OperationFailed(Box::new(
            std::io::Error::other(message),
        )))
    })
}

impl GuestElement {
    /// Send `action` over the surface right away, from inside whatever handler called it, and
    /// wait for its `element-reply`, decoded by `decode`. The host does not run the command
    /// there: it queues commands and runs them in the order they were sent, after the dispatch
    /// that is on the stack has returned and its mutations were applied, so a handler may scroll,
    /// read, and focus in sequence and see them applied in that order. Every command is
    /// answered, so the future resolves `Ok` or `Err` the way a plain Dioxus app's would.
    fn request<T: 'static>(
        &self,
        action: presentation::ElementAction,
        decode: fn(&serde_json::Value) -> T,
    ) -> MountedFuture<T> {
        let (request, wait) = self.replies.begin();
        let sent = match self.surface.upgrade() {
            Some(surface) => surface
                .element_command(
                    self.element,
                    presentation::ElementCommand { request, action },
                )
                .map_err(|error| format!("{error:?}")),
            None => Err("the element's surface is unmounted".to_owned()),
        };
        if let Err(message) = sent {
            self.replies.pending.borrow_mut().remove(&request);
            return operation_failed(message);
        }
        settle(wait, decode)
    }
}

/// Wait for a command's reply and decode it. An error reply (the host renderer cannot answer
/// the command, as Blitz cannot measure some geometry) is the standard Dioxus `MountedError`, which a
/// plain Dioxus app sees from the same call; it is not a panic.
pub(crate) fn settle<T: 'static>(
    wait: ReplyFuture,
    decode: fn(&serde_json::Value) -> T,
) -> MountedFuture<T> {
    Box::pin(async move {
        match wait.await {
            Ok(value) => Ok(decode(&value)),
            Err(message) => Err(dioxus_html::MountedError::OperationFailed(Box::new(
                std::io::Error::other(message),
            ))),
        }
    })
}

/// `SerializedHtmlEventConverter` for every event but `mounted`, whose serialized form is a
/// `null` payload with no element behind it: the guest builds the payload itself (a
/// [`GuestElement`]) and this converter turns it into the `MountedData` a handler receives.
struct GuestEventConverter {
    serialized: dioxus_html::SerializedHtmlEventConverter,
}

macro_rules! delegate_event_converters {
    (
        enum Event {
            $(
                #[convert = $converter:ident]
                #[events = [$($events:tt)*]]
                $(#[raw = [$($raw:ident),* $(,)?]])?
                $group:ident($data:ident),
            )*
        }
    ) => {
        impl dioxus_html::HtmlEventConverter for GuestEventConverter {
            $( delegate_event_converters!(@one $converter, $data); )*
        }
    };
    (@one convert_mounted_data, MountedData) => {
        fn convert_mounted_data(
            &self,
            event: &dioxus_html::PlatformEventData,
        ) -> dioxus_html::MountedData {
            dioxus_html::MountedData::new(
                event
                    .downcast::<GuestElement>()
                    .expect("a mounted payload is a GuestElement")
                    .clone(),
            )
        }
    };
    (@one $converter:ident, $data:ident) => {
        fn $converter(&self, event: &dioxus_html::PlatformEventData) -> dioxus_html::$data {
            self.serialized.$converter(event)
        }
    };
}

dioxus_html::with_html_event_groups!(delegate_event_converters);

fn number(value: &serde_json::Value, key: &str) -> f64 {
    value[key]
        .as_f64()
        .unwrap_or_else(|| panic!("element reply has no number `{key}`: {value}"))
}

fn scroll_behavior(behavior: dioxus_html::ScrollBehavior) -> presentation::ScrollBehavior {
    match behavior {
        dioxus_html::ScrollBehavior::Instant => presentation::ScrollBehavior::Instant,
        dioxus_html::ScrollBehavior::Smooth => presentation::ScrollBehavior::Smooth,
    }
}

fn scroll_offsets(
    coordinates: dioxus_html::geometry::PixelsVector2D,
    behavior: dioxus_html::ScrollBehavior,
) -> presentation::ScrollOffsets {
    presentation::ScrollOffsets {
        left: coordinates.x,
        top: coordinates.y,
        behavior: scroll_behavior(behavior),
    }
}

impl dioxus_html::RenderedElementBacking for GuestElement {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn get_scroll_offset(&self) -> MountedFuture<dioxus_html::geometry::PixelsVector2D> {
        self.request(
            presentation::ElementAction::Read(presentation::ElementRead::ScrollOffset),
            |value| {
                dioxus_html::geometry::PixelsVector2D::new(number(value, "x"), number(value, "y"))
            },
        )
    }

    fn get_scroll_size(&self) -> MountedFuture<dioxus_html::geometry::PixelsSize> {
        self.request(
            presentation::ElementAction::Read(presentation::ElementRead::ScrollSize),
            |value| {
                dioxus_html::geometry::PixelsSize::new(
                    number(value, "width"),
                    number(value, "height"),
                )
            },
        )
    }

    fn get_client_rect(&self) -> MountedFuture<dioxus_html::geometry::PixelsRect> {
        self.request(
            presentation::ElementAction::Read(presentation::ElementRead::ClientRect),
            |value| {
                dioxus_html::geometry::PixelsRect::new(
                    dioxus_html::geometry::euclid::Point2D::new(
                        number(value, "x"),
                        number(value, "y"),
                    ),
                    dioxus_html::geometry::euclid::Size2D::new(
                        number(value, "width"),
                        number(value, "height"),
                    ),
                )
            },
        )
    }

    fn scroll(
        &self,
        coordinates: dioxus_html::geometry::PixelsVector2D,
        behavior: dioxus_html::ScrollBehavior,
    ) -> MountedFuture<()> {
        self.request(
            presentation::ElementAction::Scroll(scroll_offsets(coordinates, behavior)),
            |_| (),
        )
    }

    fn scroll_to(&self, options: dioxus_html::ScrollToOptions) -> MountedFuture<()> {
        let align = |position: &dioxus_html::ScrollLogicalPosition| match position {
            dioxus_html::ScrollLogicalPosition::Start => presentation::ScrollAlign::Start,
            dioxus_html::ScrollLogicalPosition::Center => presentation::ScrollAlign::Center,
            dioxus_html::ScrollLogicalPosition::End => presentation::ScrollAlign::End,
            dioxus_html::ScrollLogicalPosition::Nearest => presentation::ScrollAlign::Nearest,
        };
        self.request(
            presentation::ElementAction::ScrollIntoView(presentation::ScrollIntoView {
                behavior: scroll_behavior(options.behavior),
                vertical: align(&options.vertical),
                horizontal: align(&options.horizontal),
            }),
            |_| (),
        )
    }

    fn set_focus(&self, focus: bool) -> MountedFuture<()> {
        self.request(presentation::ElementAction::SetFocus(focus), |_| ())
    }
}

/// What the guest's standard `document::*` head components have asked for. `document::Style`
/// with inline text sets the stylesheet that [`GuestDom::render`] sends each mount as
/// `set-style-sheet` (the latest one wins), and so does [`crate::hooks::Stylesheet`], which
/// writes the same head element on every render because `document::Style` creates it only once.
/// A `<link>` (which `document::Stylesheet` and
/// `document::Style { href }` create) and a `<script>` would make the host fetch or run
/// something, which is egress with no capability to grant it, so they are refused: the next
/// flush fails with `invalid-batch`. Other head elements (`<meta>`, the title) are inert and
/// ignored.
#[derive(Default)]
pub(crate) struct HeadState {
    pub(crate) sheet: std::cell::RefCell<Option<String>>,
    refused: std::cell::RefCell<Option<String>>,
}

impl dioxus::document::Document for HeadState {
    fn eval(&self, js: String) -> dioxus::document::Eval {
        dioxus::document::NoOpDocument.eval(js)
    }

    fn create_head_element(
        &self,
        name: &str,
        attributes: &[(&str, String)],
        contents: Option<String>,
    ) {
        match name {
            "style" => {
                let mut media = None;
                for (attribute, value) in attributes {
                    match *attribute {
                        "media" => media = Some(value),
                        // The title and CSP nonce of a `<style>` mean something only to a
                        // document head (alternate-stylesheet selection, script-src nonces).
                        // A mount's sheet is not in a head, so they have no effect to honour.
                        "title" | "nonce" => {}
                        other => {
                            *self.refused.borrow_mut() = Some(format!(
                                "document::Style attribute `{other}` has no meaning for a micro's stylesheet"
                            ));
                            return;
                        }
                    }
                }
                let sheet = match (media, contents) {
                    (Some(query), Some(text)) => {
                        match clay_surface::wrap_in_media_query(query, &text) {
                            Ok(wrapped) => Some(wrapped),
                            Err(reason) => {
                                *self.refused.borrow_mut() = Some(reason);
                                return;
                            }
                        }
                    }
                    (_, contents) => contents,
                };
                *self.sheet.borrow_mut() = sheet;
            }
            "link" | "script" => {
                *self.refused.borrow_mut() = Some(format!(
                    "a micro's <{name}> head element would fetch or run external content; only inline document::Style text is supported"
                ));
            }
            _ => {}
        }
    }
}

/// The guest owns its `VirtualDom` and event closures in linear memory; only typed `WriteMutations`
/// batches cross `surface.apply`.
pub struct GuestDom {
    pub(crate) dom: dioxus_core::VirtualDom,
    mounts: std::rc::Rc<std::cell::RefCell<Vec<MountEntry>>>,
    pub(crate) edits:
        std::collections::BTreeMap<dioxus_core::RenderTargetId, wire::WireMutations<'static>>,
    surfaces: std::collections::BTreeMap<
        u64,
        (
            dioxus_core::RenderTargetId,
            std::rc::Rc<presentation::Surface>,
        ),
    >,
    pub(crate) head: std::rc::Rc<HeadState>,
    /// The stylesheet each mount (by surface identity) was last sent.
    sheets_sent: std::collections::BTreeMap<u64, Option<String>>,
    pub(crate) replies: std::rc::Rc<ElementReplies>,
}

/// One live mount as the root renders it: where it renders and the slots its scope owns.
struct MountEntry {
    inputs: std::rc::Rc<MountInputs>,
    identity: u64,
    target: dioxus_core::RenderTargetId,
    slots: std::rc::Rc<Slots>,
}

#[derive(Default)]
pub(crate) struct MountInputs {
    initial: std::cell::RefCell<Option<crate::capability_bank::EncodedValue>>,
    pub(crate) current:
        std::cell::OnceCell<dioxus::prelude::Signal<std::rc::Rc<super::GuestValue>>>,
}

type RenderFn = std::rc::Rc<dyn Fn() -> dioxus_core::Element>;

/// What one mount's component instance renders from. Equal while the render function and slot
/// table are the same allocations, so re-rendering the root (another surface mounting or
/// unmounting) skips this mount's scope instead of re-running its render.
#[derive(dioxus::prelude::Props, Clone)]
struct MountProps {
    inputs: std::rc::Rc<MountInputs>,
    render: RenderFn,
    slots: std::rc::Rc<Slots>,
}

impl PartialEq for MountProps {
    fn eq(&self, other: &Self) -> bool {
        std::rc::Rc::ptr_eq(&self.render, &other.render)
            && std::rc::Rc::ptr_eq(&self.slots, &other.slots)
    }
}

/// The component instance a mount renders, like one instance of a custom element: the hooks
/// `render` calls live in this scope, so every mount has its own, while whatever `render` closes
/// over (the micro's collections, its store) is shared by all of them.
#[expect(non_snake_case, reason = "Dioxus component naming")]
fn MountRoot(props: MountProps) -> dioxus_core::Element {
    dioxus::prelude::use_context_provider(|| {
        if let Some(initial) = props.inputs.initial.take() {
            assert!(
                props
                    .inputs
                    .current
                    .set(dioxus::prelude::Signal::new(std::rc::Rc::new(
                        initial.into()
                    )))
                    .is_ok()
            );
        }
        std::rc::Rc::clone(&props.inputs)
    });
    dioxus::prelude::use_context_provider(|| std::rc::Rc::clone(&props.slots));
    (props.render)()
}

impl GuestDom {
    /// A presentation whose `render` runs once per mount, in that mount's own component scope.
    pub fn new(render: fn() -> dioxus_core::Element) -> Self {
        Self::with_setup(|| {}, std::rc::Rc::new(render))
    }

    pub fn new_with_props<P: Clone + 'static>(
        render: fn(P) -> dioxus_core::Element,
        props: P,
    ) -> Self {
        Self::with_setup(|| {}, std::rc::Rc::new(move || render(props.clone())))
    }

    /// `setup` runs in the root scope, once per presentation: the hooks and context providers
    /// every mount shares. `render` runs in a scope of its own for each mount, below the root, so
    /// it reads the root's context but its hooks are the mount's.
    pub fn with_setup(setup: impl Fn() + 'static, render: RenderFn) -> Self {
        use dioxus::prelude::*;

        dioxus_html::set_event_converter(Box::new(GuestEventConverter {
            serialized: dioxus_html::SerializedHtmlEventConverter,
        }));
        let mounts = std::rc::Rc::new(std::cell::RefCell::new(Vec::<MountEntry>::new()));
        let root_mounts = std::rc::Rc::clone(&mounts);
        let setup = std::rc::Rc::new(setup);
        let head = std::rc::Rc::new(HeadState::default());
        let root_head = std::rc::Rc::clone(&head);
        let mut dom = dioxus_core::VirtualDom::new_with_props(
            move |()| {
                use_context_provider(|| {
                    std::rc::Rc::clone(&root_head) as std::rc::Rc<dyn dioxus::document::Document>
                });
                (*setup)();
                let mounts = root_mounts.borrow();
                rsx! {
                    for mount in mounts.iter() {
                        Portal {
                            key: "{mount.identity}",
                            target: mount.target,
                            MountRoot { inputs: std::rc::Rc::clone(&mount.inputs), render: std::rc::Rc::clone(&render), slots: std::rc::Rc::clone(&mount.slots) }
                        }
                    }
                }
            },
            (),
        );
        let mut edits = std::collections::BTreeMap::new();
        dom.rebuild(&mut edits);
        Self {
            dom,
            mounts,
            edits,
            surfaces: std::collections::BTreeMap::new(),
            head,
            sheets_sent: std::collections::BTreeMap::new(),
            replies: std::rc::Rc::default(),
        }
    }

    pub(crate) fn mount_target(
        &mut self,
        identity: u64,
        initial: Option<crate::capability_bank::EncodedValue>,
    ) -> dioxus_core::RenderTargetId {
        let target = self.dom.runtime().create_render_target();
        assert!(
            self.edits
                .insert(target, wire::WireMutations::default())
                .is_none()
        );
        let mut mounts = self.mounts.borrow_mut();
        assert!(mounts.iter().all(|mounted| mounted.identity != identity));
        mounts.push(MountEntry {
            inputs: std::rc::Rc::new(MountInputs {
                initial: std::cell::RefCell::new(initial),
                ..Default::default()
            }),
            identity,
            target,
            slots: std::rc::Rc::default(),
        });
        self.dom.mark_dirty(dioxus_core::ScopeId::APP);
        target
    }

    pub(crate) fn unmount_target(&mut self, identity: u64) {
        let target = {
            let mut mounts = self.mounts.borrow_mut();
            let Some(index) = mounts
                .iter()
                .position(|mounted| mounted.identity == identity)
            else {
                return;
            };
            mounts.remove(index).target
        };
        self.dom.mark_dirty(dioxus_core::ScopeId::APP);
        self.dom.render_immediate(&mut self.edits);
        self.edits
            .remove(&target)
            .expect("mounted target must have a writer");
        assert!(self.dom.runtime().remove_render_target(target));
        self.surfaces.remove(&identity);
        self.sheets_sent.remove(&identity);
    }

    pub fn mount(
        &mut self,
        placement: &presentation::MountPoint,
        props: Option<crate::capability_bank::EncodedValue>,
    ) -> Result<presentation::Surface, presentation::PresentationError> {
        let surface = placement.open()?;
        let retained = surface.retain()?;
        let identity = surface.identity();
        let target = self.mount_target(identity, props);
        assert!(
            self.surfaces
                .insert(identity, (target, std::rc::Rc::new(retained)))
                .is_none()
        );
        if let Err(error) = self.render() {
            self.unmount_target(identity);
            return Err(error);
        }
        if !self.surfaces.contains_key(&identity) {
            return Err(presentation::PresentationError::Revoked);
        }
        Ok(surface)
    }

    pub(crate) fn update_props(
        &mut self,
        identity: u64,
        props: crate::capability_bank::EncodedValue,
    ) -> Result<(), presentation::PresentationError> {
        use dioxus::prelude::WritableExt;
        let mut signal = self
            .mounts
            .borrow()
            .iter()
            .find(|mount| mount.identity == identity)
            .and_then(|mount| mount.inputs.current.get().copied())
            .ok_or(presentation::PresentationError::Revoked)?;
        self.update(move || signal.set(std::rc::Rc::new(props.into())))
    }

    pub fn unmount(&mut self, surface: &presentation::Surface) {
        self.unmount_target(surface.identity());
        self.render().expect("guest presentation commit failed");
    }

    /// Applies a change that arrived outside event dispatch (a document callback, for example)
    /// inside this guest's Dioxus runtime, so signal writes schedule their subscribers, then
    /// flushes the resulting edits to every mounted surface.
    pub fn update(&mut self, change: impl FnOnce()) -> Result<(), presentation::PresentationError> {
        self.dom.in_runtime(change);
        self.render()
    }

    pub fn render(&mut self) -> Result<(), presentation::PresentationError> {
        loop {
            self.dom.render_immediate(&mut self.edits);
            if let Some(reason) = self.head.refused.take() {
                return Err(presentation::PresentationError::InvalidBatch(reason));
            }
            let mut revoked = Vec::new();
            let mounts = self.mounts.borrow();
            for (&identity, (target, surface)) in &self.surfaces {
                let edits = self
                    .edits
                    .get_mut(target)
                    .expect("mounted target must have a writer");
                let slots = &mounts
                    .iter()
                    .find(|mounted| mounted.identity == identity)
                    .expect("a surface's mount is registered until it unmounts")
                    .slots;
                let sheet = self.head.sheet.borrow().clone();
                let sheet_changed = self.sheets_sent.get(&identity) != Some(&sheet);
                if !edits.is_empty() || sheet_changed {
                    let held = slots.held.borrow();
                    let mut batch = edits.take_resolving(|id| {
                        held.get(&id)
                            .unwrap_or_else(|| panic!("slot {id} was written without a reference"))
                    });
                    if sheet_changed {
                        // A mount that has not been sent a sheet yet gets one only if the
                        // guest set one; an unset sheet is the host's default of none.
                        if sheet.is_some() || self.sheets_sent.contains_key(&identity) {
                            batch.insert(
                                0,
                                presentation::Mutation::SetStyleSheet(
                                    sheet.clone().unwrap_or_default(),
                                ),
                            );
                        }
                        self.sheets_sent.insert(identity, sheet);
                    }
                    if batch.is_empty() {
                        continue;
                    }
                    match surface.apply(&batch) {
                        Ok(_) => {}
                        Err(presentation::PresentationError::Revoked) => revoked.push(identity),
                        Err(error) => return Err(error),
                    }
                }
                // Released after the flush: it may still have carried the mutation that created
                // an element whose slot is already retired.
                let mut held = slots.held.borrow_mut();
                for id in slots.retired.take() {
                    held.remove(&id);
                }
            }
            drop(mounts);
            if revoked.is_empty() {
                return Ok(());
            }
            for identity in revoked {
                self.unmount_target(identity);
            }
        }
    }

    /// Settle the command an `element-reply` answers.
    pub(crate) fn complete_reply(&self, reply: &serde_json::Value) {
        let request = reply["request"]
            .as_u64()
            .expect("element reply carries its request id");
        let outcome = match reply.get("error") {
            Some(error) => Err(error.as_str().unwrap_or("unknown failure").to_owned()),
            None => Ok(reply["value"].clone()),
        };
        let slot = self
            .replies
            .pending
            .borrow_mut()
            .remove(&request)
            .unwrap_or_else(|| panic!("element reply {request} answers no pending command"));
        let mut slot = slot.borrow_mut();
        slot.value = Some(outcome);
        if let Some(waker) = slot.waker.take() {
            waker.wake();
        }
    }

    pub fn dispatch(
        &mut self,
        surface: &presentation::Surface,
        event: presentation_events::Event,
    ) -> presentation_events::EventResponse {
        let Some((target, held)) = self.surfaces.get(&surface.identity()) else {
            return presentation_events::EventResponse {
                prevent_default: false,
                stop_propagation: false,
            };
        };
        let data = serde_json::from_str::<serde_json::Value>(&event.data_json)
            .expect("Dioxus event payload must be valid JSON");
        if event.name == wire::ELEMENT_REPLY {
            self.complete_reply(&data);
            self.render().expect("guest presentation commit failed");
            return presentation_events::EventResponse {
                prevent_default: false,
                stop_propagation: false,
            };
        }
        let envelope = serde_json::json!({
            "element": event.element,
            "name": event.name,
            "bubbles": event.bubbles,
            "data": data,
        });
        let html_event = serde_json::from_value::<dioxus_html::HtmlEvent>(envelope)
            .expect("event envelope must match Dioxus HtmlEvent");
        // The host sends `mounted` with a `null` payload: only the guest can build the handle
        // that sends commands back over this surface.
        let payload = if event.name == "mounted" {
            std::rc::Rc::new(dioxus_html::PlatformEventData::new(Box::new(
                GuestElement {
                    surface: std::rc::Rc::downgrade(held),
                    element: event.element,
                    replies: std::rc::Rc::clone(&self.replies),
                },
            ))) as std::rc::Rc<dyn std::any::Any>
        } else {
            html_event.data.into_any()
        };
        let dioxus_event = dioxus_core::Event::new(payload, html_event.bubbles);
        self.dom.runtime().handle_event_for_target(
            *target,
            &html_event.name,
            dioxus_event.clone(),
            dioxus_core::ElementId::from_raw(html_event.element.raw()),
        );
        self.render().expect("guest presentation commit failed");
        presentation_events::EventResponse {
            prevent_default: !dioxus_event.default_action_enabled(),
            stop_propagation: !dioxus_event.propagates(),
        }
    }
}
