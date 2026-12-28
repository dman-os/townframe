//! Host-side Dioxus adapter: the native renderer registry, component mounts, and surface
//! projection (ADR 015 §3). This crate is a backend: it depends inward on `clay_host` and
//! `clay_surface` only, so it names no composition registry, document model, or engine. Provider
//! assembly that needs those lives in `clay_mdk`, which implements against
//! [`RendererRegistry`] and [`NativeComponents::publish_surface`].
use clay_host::AccessError;
use clay_host::ComponentRef;
use clay_surface::MountTarget;
use clay_surface::PropsFeed;
use clay_surface::PropsSnapshot;

use clay_host::Host;
use clay_host::Instance;
use clay_host::Mount;
use clay_host::RendererRegistry;
use clay_surface::ELEMENT_REPLY;
use clay_surface::ElementAction;
use clay_surface::ElementCommand;
use clay_surface::ElementHandles;
use clay_surface::ElementRead;
use clay_surface::EventResponse;
pub use clay_surface::MountTemplate;
use clay_surface::Mutation;
use clay_surface::NodeId;
use clay_surface::PresentationError;
use clay_surface::ScrollAlign;
use clay_surface::ScrollBehavior;
use clay_surface::SurfaceEventHandler;
use clay_surface::SurfaceTree;
use dioxus::prelude::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;
use tokio::sync::watch;

pub use clay_surface::SurfaceSession;

/// Provided by a host whose renderer has no shadow roots (Blitz): a mount's stylesheet is then
/// a light-DOM `<style>` ahead of its content rather than its shadow root's adopted sheet (see
/// `MountedSurface`). Without it, mounts assume a browser engine.
pub use clay_surface::LightDomStylesheets;

pub use clay_surface::refuse_fetching_stylesheet;

pub type Target = MountTarget<ComponentRef>;

#[derive(Clone, Default)]
struct MountInputs(Option<PropsFeed>);

/// Reactive snapshot of this native mount, shadowing any enclosing mount's input.
#[derive(Clone, Copy)]
pub struct NativeInputs(pub Option<Signal<PropsSnapshot>>);

type Renderer = Rc<dyn Fn(&Arc<Mount>, Option<Element>) -> Element>;
type CommandReceiver = mpsc::UnboundedReceiver<(NodeId, ElementCommand)>;

/// Handle through which a mounted surface commits wire batches into its retained [`SurfaceTree`].
///
/// Because [`SurfaceTree`] excludes process-local `Any` attributes (D4), both the tree and its
/// [`Mount`] lifetime handle are `Send + Sync`, allowing engine resource tables (such as Wasmtime's
/// `ResourceTable`) to hold a [`SurfaceWriter`] directly without mixing `!Send` UI state into the
/// engine store.
#[derive(Clone)]
pub struct SurfaceWriter {
    mount: Arc<Mount>,
    tree: Arc<Mutex<SurfaceTree<Target>>>,
    ancestors: Vec<Arc<Mount>>,
    ancestor_surfaces: Vec<Arc<AtomicBool>>,
    revoked: Arc<AtomicBool>,
    revisions: watch::Sender<u64>,
    /// Element commands the guest sent, drained by the mounted surface on the renderer's thread
    /// (the host handles they act on are not `Send`).
    commands: mpsc::UnboundedSender<(NodeId, ElementCommand)>,
    command_receiver: Arc<Mutex<Option<CommandReceiver>>>,
    /// Guest element ids whose `mounted` event the renderer has delivered: the only elements a
    /// command may address. Entries leave when the tree retires the element (see
    /// [`Self::retire_elements`]).
    mounted: Arc<Mutex<BTreeSet<NodeId>>>,
    /// Elements the tree retired whose host handle the renderer has not yet dropped; drained by
    /// the mounted surface before each render. Bounded by the element id space.
    retired: Arc<Mutex<BTreeSet<NodeId>>>,
}

impl SurfaceWriter {
    /// A writer bound to an existing [`Mount`] lease. The adapter builds one per mounted surface;
    /// an engine adapter that drives its own mount (see [`NativeComponents::publish_surface`])
    /// builds one directly to feed a sink it holds.
    pub fn new(mount: Arc<Mount>) -> Self {
        let (revisions, _) = watch::channel(0);
        let (commands, command_receiver) = mpsc::unbounded_channel();
        Self {
            mount,
            tree: Arc::new(Mutex::new(SurfaceTree::new())),
            ancestors: Vec::new(),
            ancestor_surfaces: Vec::new(),
            revoked: Arc::new(AtomicBool::new(false)),
            revisions,
            commands,
            command_receiver: Arc::new(Mutex::new(Some(command_receiver))),
            mounted: Arc::default(),
            retired: Arc::default(),
        }
    }

    /// Move the elements `tree` retired out of the mounted set and queue their host handles for
    /// release. Dioxus recycles element ids, so an entry kept past its element would let a command
    /// hit a detached node, and a virtualized list would grow the set without bound.
    fn retire_elements(&self, tree: &mut SurfaceTree<Target>) {
        let retired = tree.take_retired_elements();
        if retired.is_empty() {
            return;
        }
        let mut mounted = self.mounted.lock().unwrap();
        let mut handles = self.retired.lock().unwrap();
        for element in retired {
            mounted.remove(&element);
            // Also for an element that never announced `mounted`: its `mounted` event may have
            // been dropped as stale after the host captured the handle.
            handles.insert(element);
        }
    }

    pub fn is_live(&self) -> bool {
        !self.revoked.load(Ordering::Acquire)
            && self.mount.is_live()
            && self.ancestors.iter().all(|mount| mount.is_live())
            && self
                .ancestor_surfaces
                .iter()
                .all(|revoked| !revoked.load(Ordering::Acquire))
    }

    pub fn revision(&self) -> u64 {
        self.tree.lock().unwrap().revision()
    }

    pub fn apply(&self, edits: &[Mutation<Target>]) -> Result<u64, PresentationError> {
        let mut tree = self.tree.lock().unwrap();
        if !self.is_live() {
            if !self.revoked.swap(true, Ordering::AcqRel) {
                tree.clear();
                self.retire_elements(&mut tree);
                self.revisions.send_replace(tree.revision());
            }
            return Err(PresentationError::Revoked);
        }
        let result = tree.apply(edits);
        if result.is_err() {
            self.revoked.store(true, Ordering::Release);
        }
        self.retire_elements(&mut tree);
        self.revisions.send_replace(tree.revision());
        result
    }

    pub fn withdraw(&self) {
        let mut tree = self.tree.lock().unwrap();
        if !self.revoked.swap(true, Ordering::AcqRel) {
            tree.clear();
            self.retire_elements(&mut tree);
            self.revisions.send_replace(tree.revision());
        }
    }
}

impl clay_surface::SurfaceSink<Target> for SurfaceWriter {
    fn is_live(&self) -> bool {
        self.is_live()
    }

    fn apply(&self, edits: &[Mutation<Target>]) -> Result<u64, PresentationError> {
        self.apply(edits)
    }

    fn withdraw(&self) {
        self.withdraw();
    }

    fn element_command(
        &self,
        element: NodeId,
        command: ElementCommand,
    ) -> Result<(), PresentationError> {
        if !self.is_live() {
            return Err(PresentationError::Revoked);
        }
        if !self.mounted.lock().unwrap().contains(&element) {
            return Err(PresentationError::InvalidBatch(format!(
                "element {element} has not announced mounted"
            )));
        }
        // The channel is the ordering mechanism: commands are drained in send order by one task
        // (see `MountedSurface`), which is what makes them apply in issue order.
        self.commands
            .send((element, command))
            .map_err(|_| PresentationError::Revoked)
    }
}

/// Run one element command against the element's host handle and return the value of its reply:
/// `null` for the actions that answer nothing, the measurement for a read. A failure is the
/// message of the `MountedError` the renderer returned (hosts such as Blitz answer
/// `NotSupported` for geometry they cannot measure), which the guest surfaces as a
/// `MountedError` of its own.
async fn run_element_action(
    mounted: &dioxus_html::MountedData,
    action: ElementAction,
) -> Result<serde_json::Value, String> {
    use dioxus_html::geometry::PixelsVector2D;
    let behavior = |behavior| match behavior {
        ScrollBehavior::Instant => dioxus_html::ScrollBehavior::Instant,
        ScrollBehavior::Smooth => dioxus_html::ScrollBehavior::Smooth,
    };
    let align = |align| match align {
        ScrollAlign::Start => dioxus_html::ScrollLogicalPosition::Start,
        ScrollAlign::Center => dioxus_html::ScrollLogicalPosition::Center,
        ScrollAlign::End => dioxus_html::ScrollLogicalPosition::End,
        ScrollAlign::Nearest => dioxus_html::ScrollLogicalPosition::Nearest,
    };
    let failed = |error: dioxus_html::MountedError| error.to_string();
    let unit = |result: dioxus_html::MountedResult<()>| {
        result.map(|()| serde_json::Value::Null).map_err(failed)
    };
    match action {
        ElementAction::Scroll(to) => unit(
            mounted
                .scroll(PixelsVector2D::new(to.left, to.top), behavior(to.behavior))
                .await,
        ),
        ElementAction::ScrollIntoView(view) => unit(
            mounted
                .scroll_to_with_options(dioxus_html::ScrollToOptions {
                    behavior: behavior(view.behavior),
                    vertical: align(view.vertical),
                    horizontal: align(view.horizontal),
                })
                .await,
        ),
        ElementAction::SetFocus(focus) => unit(mounted.set_focus(focus).await),
        ElementAction::Read(what) => Ok(match what {
            ElementRead::ClientRect => {
                let rect = mounted.get_client_rect().await.map_err(failed)?;
                serde_json::json!({
                    "x": rect.origin.x, "y": rect.origin.y,
                    "width": rect.size.width, "height": rect.size.height,
                })
            }
            ElementRead::ScrollOffset => {
                let offset = mounted.get_scroll_offset().await.map_err(failed)?;
                serde_json::json!({ "x": offset.x, "y": offset.y })
            }
            ElementRead::ScrollSize => {
                let size = mounted.get_scroll_size().await.map_err(failed)?;
                serde_json::json!({ "width": size.width, "height": size.height })
            }
        }),
    }
}

type SurfaceMountFn = Rc<
    dyn Fn(
        Arc<Mount>,
        SurfaceWriter,
        Option<PropsSnapshot>,
    ) -> Result<SurfaceSession, PresentationError>,
>;

#[derive(Clone)]
struct SurfaceFactory(SurfaceMountFn);

impl PartialEq for SurfaceFactory {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

#[derive(Clone)]
struct SharedMount(Arc<Mount>);

impl PartialEq for SharedMount {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[derive(Clone)]
pub struct NativeComponents {
    host: Host,
    renderers: Rc<RefCell<BTreeMap<ComponentRef, Renderer>>>,
}
impl PartialEq for NativeComponents {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.renderers, &other.renderers)
    }
}
impl NativeComponents {
    pub fn new(host: &Host) -> Self {
        Self {
            host: host.clone(),
            renderers: Rc::default(),
        }
    }
    /// The host this registry serves. Every publication and mount below is checked against it,
    /// so a component reference issued here is only mountable while its owner instance lives.
    pub fn host(&self) -> &Host {
        &self.host
    }
    /// Publish an engine-driven surface: the factory receives the retained [`Mount`] lifetime
    /// handle and a [`SurfaceWriter`] it commits wire batches into. Unlike
    /// [`RendererRegistry::publish`] the factory produces no element itself — the mounted
    /// surface renders the writer's retained tree — so this stays an inherent method.
    pub fn publish_surface(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        mount_surface: impl Fn(
            Arc<Mount>,
            SurfaceWriter,
            Option<PropsSnapshot>,
        ) -> Result<SurfaceSession, PresentationError>
        + 'static,
    ) -> Result<(ComponentRef, RenderGuard), AccessError> {
        let reference = self.host.publish_component(owner)?;
        let guard = self.attach_surface(owner, binding, parts, reference, mount_surface);
        Ok((reference, guard))
    }

    /// Bind an engine-driven surface to a component reference the host already issued to
    /// `owner`, such as the one a presentation publication minted when its incarnation
    /// published it (ADR 031 §5). The reference was issued by this registry's host to `owner`;
    /// a second factory for one reference is a programming error. The factory lives exactly as
    /// long as the returned guard: whoever attaches it owns it and drops it when the
    /// incarnation closes.
    pub fn attach_surface(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        reference: ComponentRef,
        mount_surface: impl Fn(
            Arc<Mount>,
            SurfaceWriter,
            Option<PropsSnapshot>,
        ) -> Result<SurfaceSession, PresentationError>
        + 'static,
    ) -> RenderGuard {
        let template = MountTemplate::new(&owner.name, binding, parts);
        let factory = SurfaceFactory(Rc::new(mount_surface));
        let owner = owner.clone();
        self.retain(
            reference,
            Rc::new(move |mount, supplied| {
                rsx! {
                    MountedSurface {
                        template: template.clone(),
                        mount: SharedMount(Arc::clone(mount)),
                        owner: owner.clone(),
                        factory: factory.clone(),
                        supplied,
                    }
                }
            }),
        )
    }

    fn retain(&self, reference: ComponentRef, renderer: Renderer) -> RenderGuard {
        assert!(
            self.renderers
                .borrow_mut()
                .insert(reference, renderer)
                .is_none(),
            "a renderer is already attached to this component reference"
        );
        RenderGuard {
            renderers: Rc::downgrade(&self.renderers),
            reference,
        }
    }
}

/// Owns one component's renderer in a [`NativeComponents`] registry: dropping the guard removes
/// it, so the render closure (and every value it captured) is dropped at the moment its owner
/// lets go, not whenever the registry next notices the host withdrew the reference. The
/// incarnation that published the component holds the guard and drops it as the views step of
/// its close (ADR 030 §6), while its dependencies are still retained. The host owns the
/// reference's lifetime (withdrawn when the supplier is torn down); the guard owns only the
/// renderer, and a mount that still shows a component whose renderer is gone renders the
/// withdrawn placeholder.
#[must_use = "dropping the guard removes the renderer immediately"]
pub struct RenderGuard {
    renderers: Weak<RefCell<BTreeMap<ComponentRef, Renderer>>>,
    reference: ComponentRef,
}

impl Drop for RenderGuard {
    fn drop(&mut self) {
        // The registry may be gone first (application teardown), taking the renderer with it.
        let Some(renderers) = self.renderers.upgrade() else {
            return;
        };
        // Bound to a local so the map's borrow ends before the closure's captures drop: a
        // captured value's `Drop` may reach back into this registry.
        let removed = renderers.borrow_mut().remove(&self.reference);
        drop(removed);
    }
}

impl RendererRegistry for NativeComponents {
    type Render = Element;

    fn for_host(host: &Host) -> Self {
        NativeComponents::new(host)
    }

    type Guard = RenderGuard;

    fn publish<F>(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        render: F,
    ) -> Result<(ComponentRef, RenderGuard), AccessError>
    where
        F: Fn() -> Element + 'static,
    {
        let reference = self.host.publish_component(owner)?;
        let template = MountTemplate::new(&owner.name, binding, parts);
        let guard = self.retain(
            reference,
            Rc::new(move |mount, supplied| {
                use_context_provider(|| NativeMount);
                use_context_provider(|| {
                    let inputs = consume_context::<MountInputs>();
                    NativeInputs(inputs.0.map(|feed| {
                        let mut updates = feed.subscribe();
                        let initial = updates.borrow_and_update().1.clone();
                        let mut value = Signal::new(initial);
                        let mount = Arc::clone(mount);
                        spawn(async move {
                            while updates.changed().await.is_ok() && mount.is_live() {
                                let snapshot = updates.borrow_and_update().1.clone();
                                value.set(snapshot);
                            }
                        });
                        value
                    }))
                });
                render_mount(template.clone(), None, render(), supplied)
            }),
        );
        Ok((reference, guard))
    }
}

#[derive(Clone, Default)]
struct MountPath {
    references: Vec<ComponentRef>,
    mounts: Vec<Arc<Mount>>,
    surfaces: Vec<Arc<AtomicBool>>,
}

impl MountPath {
    const MAX_DEPTH: usize = 64;

    fn is_live(&self) -> bool {
        self.mounts.iter().all(|mount| mount.is_live())
            && self
                .surfaces
                .iter()
                .all(|revoked| !revoked.load(Ordering::Acquire))
    }
}

#[component]
pub fn ComponentMount(
    owner: Instance,
    #[props(into)] reference: Target,
    #[props(default)] components: Option<NativeComponents>,
    #[props(default)] children: Option<Element>,
) -> Element {
    let components = components.unwrap_or_else(use_context::<NativeComponents>);
    // A fresh redemption is a fresh mount. A revision on the same feed is not.
    let feed = reference.props;
    let reference = reference.component;
    let identity = feed.as_ref().map_or(0, PropsFeed::id);
    // Dioxus reconciles keys on iterator children. A key on a lone static child leaves
    // its hooks (including the subscription to the old feed) alive on replacement.
    rsx! {
        for (components, owner, feed, supplied) in [(components, owner, feed, children)] {
            MountedComponent { key: "{reference:?}:{identity}", components, owner, reference, feed, supplied }
        }
    }
}

#[component]
fn MountedComponent(
    components: NativeComponents,
    owner: Instance,
    reference: ComponentRef,
    feed: Option<PropsFeed>,
    supplied: Option<Element>,
) -> Element {
    use_context_provider(|| MountInputs(feed));
    let path = use_hook(|| try_consume_context::<MountPath>().unwrap_or_default());
    let rejected =
        path.references.contains(&reference) || path.references.len() >= MountPath::MAX_DEPTH;
    use_context_provider(|| components.clone());
    let mount = use_hook(|| {
        if rejected || !path.is_live() {
            return None;
        }
        match components.host.mount(&owner, reference) {
            Ok(mount) => Some(Arc::new(mount)),
            Err(AccessError::Revoked) => None,
            Err(AccessError::Denied) => panic!("native component mount crossed its granted host"),
        }
    });
    use_context_provider(|| {
        let mut path = path.clone();
        path.references.push(reference);
        if let Some(mount) = &mount {
            path.mounts.push(Arc::clone(mount));
        }
        path
    });
    let mut live = use_signal(|| mount.as_ref().is_some_and(|mount| mount.is_live()));
    let subscription = mount.clone();
    use_future(move || {
        let mount = subscription.clone();
        async move {
            if let Some(mount) = mount {
                let mut changes = mount.subscribe();
                loop {
                    live.set(*changes.borrow_and_update());
                    if changes.changed().await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    if rejected {
        return rsx! { p { "Component unavailable: cyclic or excessively deep mount." } };
    }
    let Some(mount) = mount.filter(|mount| live() && mount.is_live() && path.is_live()) else {
        return rsx! { p { "Component withdrawn." } };
    };
    let render = components.renderers.borrow().get(&reference).cloned();
    // The owner drops its renderer as its close begins and the host withdraws the reference
    // only after the close returns, so a render in that window finds the mount live and the
    // renderer gone: it shows what a withdrawn component shows.
    match render {
        Some(render) => rsx! { RenderedMount { render, mount, supplied } },
        None => rsx! { p { "Component withdrawn." } },
    }
}

/// What one mount's render scope is made of. Equal while it is the same renderer and the same
/// mount, so a `MountedComponent` re-render (its liveness flipping, say) does not re-run the
/// micro's render.
#[derive(Props, Clone)]
struct RenderedMountProps {
    supplied: Option<Element>,
    render: Renderer,
    mount: Arc<Mount>,
}

impl PartialEq for RenderedMountProps {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.render, &other.render)
            && Arc::ptr_eq(&self.mount, &other.mount)
            && self.supplied == other.supplied
    }
}

/// The scope a micro's render closure runs in, one per mount, like one instance of a custom
/// element: the hooks the closure calls are this mount's own, and nothing shares them with
/// another mount of the same publication. Being its own component, those hooks also run in a
/// fixed order, unlike in `MountedComponent`, which returns early while the mount is withdrawn.
#[expect(non_snake_case, reason = "Dioxus component naming")]
fn RenderedMount(props: RenderedMountProps) -> Element {
    (props.render)(&props.mount, props.supplied)
}

/// Runs the element commands a surface's guest sent, one at a time and in the order issued, and
/// answers each with an `element-reply` event (see the ordering contract in `MountedSurface`).
async fn drain_element_commands(
    session: Option<Rc<SurfaceSession>>,
    writer: SurfaceWriter,
    handles: ElementHandles,
    revision: Signal<u64>,
) {
    let Some(session) = session else { return };
    let mut commands = writer
        .command_receiver
        .lock()
        .unwrap()
        .take()
        .expect("one command drain per surface writer");
    let dispatch = session.handler();
    while let Some((element, command)) = commands.recv().await {
        // A command can race the removal of its element, which dropped the handle.
        let outcome = match handles.get(element) {
            Some(mounted) => run_element_action(&mounted, command.action).await,
            None => Err("element is not mounted".to_owned()),
        };
        let data_json = match outcome {
            Ok(value) => serde_json::json!({ "request": command.request, "value": value }),
            Err(error) => serde_json::json!({ "request": command.request, "error": error }),
        }
        .to_string();
        dispatch(clay_surface::Event {
            revision: writer.revision(),
            element,
            name: ELEMENT_REPLY.to_owned(),
            bubbles: false,
            data_json,
        });
        let mut rev = revision;
        rev.set(writer.revision());
    }
}

#[component]
fn MountedSurface(
    template: MountTemplate,
    mount: SharedMount,
    owner: Instance,
    factory: SurfaceFactory,
    supplied: Option<Element>,
) -> Element {
    // Only a refused *initial* transfer needs a fresh writer and mount scope. Once the
    // surface exists, bad revisions must leave that session and its local state alone.
    let retry = use_signal(|| 0u64);
    rsx! {
        for attempt in [retry()] {
            SurfaceAttempt {
                key: "{attempt}", retry, template: template.clone(), mount: mount.clone(),
                owner: owner.clone(), factory: factory.clone(), supplied: supplied.clone(),
            }
        }
    }
}

#[component]
fn SurfaceAttempt(
    mut retry: Signal<u64>,
    template: MountTemplate,
    mount: SharedMount,
    owner: Instance,
    factory: SurfaceFactory,
    supplied: Option<Element>,
) -> Element {
    let path = use_hook(|| try_consume_context::<MountPath>().unwrap_or_default());
    let writer = use_hook(|| {
        let mut writer = SurfaceWriter::new(Arc::clone(&mount.0));
        writer.ancestors = path.mounts.clone();
        writer.ancestor_surfaces = path.surfaces.clone();
        writer
    });
    use_context_provider(|| {
        let mut path = path.clone();
        path.surfaces.push(Arc::clone(&writer.revoked));
        path
    });
    let session = use_hook(|| {
        // Advance the very receiver we will await before entering the factory. Even an
        // update made during first render is now pending on that receiver.
        let mut updates = try_consume_context::<MountInputs>()
            .unwrap_or_default()
            .0
            .map(|feed| feed.subscribe());
        let initial = updates.as_mut().map(|rx| rx.borrow_and_update().1.clone());
        let result = (factory.0)(Arc::clone(&mount.0), writer.clone(), initial);
        let session = match result {
            Ok(session) if updates.is_none() || session.accepts_props() => Rc::new(session),
            Err(PresentationError::InputUnavailable) if updates.is_some() => {
                let mut updates = updates.unwrap();
                writer.withdraw();
                spawn(async move {
                    if updates.changed().await.is_ok() {
                        retry += 1;
                    }
                });
                return Err(PresentationError::InputUnavailable);
            }
            other => {
                writer.withdraw();
                return Err(other
                    .err()
                    .unwrap_or_else(|| PresentationError::Unsupported("view inputs".into())));
            }
        };
        if let Some(mut updates) = updates {
            let active = Rc::downgrade(&session);
            let writer = writer.clone();
            spawn(async move {
                while updates.changed().await.is_ok() && writer.is_live() {
                    let Some(session) = active.upgrade() else {
                        break;
                    };
                    let snapshot = updates.borrow_and_update().1.clone();
                    match session.update_props(snapshot) {
                        Ok(()) | Err(PresentationError::InputUnavailable) => (),
                        Err(_) => {
                            writer.withdraw();
                            break;
                        }
                    }
                }
            });
        }
        Ok(session)
    });
    let mut revision = use_signal(|| writer.revision());
    let writer_for_watch = writer.clone();
    use_future(move || {
        let mut updates = writer_for_watch.revisions.subscribe();
        async move {
            loop {
                revision.set(*updates.borrow_and_update());
                if updates.changed().await.is_err() {
                    break;
                }
            }
        }
    });
    let writer_for_drop = writer.clone();
    let session_for_drop = session.clone();
    use_drop(move || {
        writer_for_drop.withdraw();
        drop(session_for_drop);
    });

    // Element commands the guest sent run here, in a spawned task on the renderer's thread and
    // never inside the event dispatch: a Blitz handler runs with the document borrowed, and a
    // geometry read that borrows it again panics. Ordering contract: the task drains one queue,
    // so the commands a guest issued while handling an event run in the order it issued them,
    // and only after that dispatch has returned, i.e. after its mutations were applied. Every
    // command is answered, `Ok` or `Err`, by an `element-reply` event through the raw session
    // handler: a reply is not an input event and must not be dropped as stale.
    let handles = use_hook(ElementHandles::default);
    let command_session = session.as_ref().ok().cloned();
    let command_writer = writer.clone();
    let command_handles = handles.clone();
    use_future(move || {
        drain_element_commands(
            command_session.clone(),
            command_writer.clone(),
            command_handles.clone(),
            revision,
        )
    });
    // Drop the host handles of elements the tree retired since the last render, before this
    // render can project (and so mount) a new element under a recycled id.
    handles.remove(std::mem::take(&mut *writer.retired.lock().unwrap()));

    let _current_revision = revision();
    let session = match session {
        Err(error) => return rsx! { p { "Component unavailable: {error}" } },
        Ok(session) if writer.is_live() => session,
        Ok(_) => return rsx! { p { "Component withdrawn." } },
    };
    let dispatch = session.handler();
    let writer_for_event = writer.clone();
    let handler: SurfaceEventHandler = Rc::new(move |event| {
        if !writer_for_event.is_live() {
            return EventResponse::default();
        }
        let tree = writer_for_event.tree.lock().unwrap();
        if !tree.accepts_event(&event) {
            let current_revision = tree.revision();
            drop(tree);
            let mut rev = revision;
            rev.set(current_revision);
            return EventResponse::default();
        }
        if event.name == "mounted" {
            // Keep the tree locked through insertion so a concurrent removal cannot
            // leave a retired id marked mounted.
            writer_for_event
                .mounted
                .lock()
                .unwrap()
                .insert(event.element);
        }
        drop(tree);
        let response = dispatch(event);
        let mut rev = revision;
        rev.set(writer_for_event.revision());
        response
    });
    let tree = writer.tree.lock().unwrap();
    // A presentation mounted under another guest's surface is a child: its box stops bubbling.
    let nested = !path.surfaces.is_empty();
    let content = tree.render(
        &handler,
        &|reference, supplied| {
            rsx! {
                ComponentMount { owner: owner.clone(), reference: reference.clone(), children: supplied }
            }
        },
        &handles,
        nested,
    );
    let sheet = tree.stylesheet().to_owned();
    drop(tree);
    render_mount(template, Some(sheet), content, supplied)
}

// A guest's retained tree already owns its sanitized sheet. A native presentation
// produces its sheet further down the tree, inside the very same mount.
fn render_mount(
    template: MountTemplate,
    sheet: Option<String>,
    content: Element,
    supplied: Option<Element>,
) -> Element {
    // Keep the private presentation in a stable position even when the supplier adds or
    // removes its last control. A fragment introduces no intervening DOM element.
    let content = rsx! { {content} {supplied} };
    if try_consume_context::<LightDomStylesheets>().is_none() {
        return template.render(sheet, content);
    }
    rsx! {
        div { "data-ct-mount": "",
            if let Some(css) = sheet.filter(|css| !css.is_empty()) {
                style { "{css}" }
            }
            {content}
        }
    }
}

#[derive(Clone, Copy)]
struct NativeMount;

/// Return a declarative style node only inside an in-process presentation. The
/// interpreter installs its text on connection, before paint, without a signal
/// write from a child to its rendering ancestor or an inline browser style.
pub fn mount_stylesheet(css: &str) -> Option<Element> {
    try_consume_context::<NativeMount>()?;
    Some(if try_consume_context::<LightDomStylesheets>().is_some() {
        rsx! { style { "{css}" } }
    } else {
        rsx! { ct-style { hidden: true, "data-ct-sheet": "{css}" } }
    })
}

/// Render once at the shell. The browser shares one constructable sheet across
/// all mounts; a light-DOM renderer already has a single document cascade.
#[component]
pub fn UserStylesheet(css: Rc<str>) -> Element {
    if try_consume_context::<LightDomStylesheets>().is_some() {
        if css.is_empty() {
            return VNode::empty();
        }
        rsx! { style { "@layer user {{\n{css}\n}}" } }
    } else {
        rsx! { ct-style { hidden: true, "data-ct-user-sheet": "{css}" } }
    }
}

#[cfg(test)]
mod tests;
