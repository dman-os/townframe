use std::cell::Cell;

use clay_surface::AttributeValue;
use clay_surface::ElementAction;
use dioxus_core::RenderTargetId;
use dioxus_core::VirtualDom;
use dioxus_html::EventData;
use dioxus_html::SerializedMouseData;

use super::*;

type SurfaceTree = clay_surface::SurfaceTree<Target>;
type Mutation = clay_surface::Mutation<Target>;

#[tokio::test]
async fn view_props_mount_identity_keeps_state_and_subscribes_before_render() {
    use clay_surface::MountTarget;
    use clay_surface::PropsFeed;
    use clay_surface::PropsSnapshot;
    type Target = MountTarget<ComponentRef>;
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let viewer = host.start("viewer");
    let owner = host.start("provider");
    let (a, tx) = PropsFeed::new(PropsSnapshot::new(10u32));
    let (b, _b_tx) = PropsFeed::new(PropsSnapshot::new(20u32));
    let (replacement, _replacement_tx) = PropsFeed::new(PropsSnapshot::new(30u32));
    let rendered = Rc::new(RefCell::new(Vec::new()));
    let (component, _guard) = components
        .publish_surface(&owner, "card", &[], {
            let rendered = Rc::clone(&rendered);
            let tx = tx.clone();
            move |_, writer, initial| {
                let value = *initial.unwrap().payload::<u32>();
                rendered.borrow_mut().push((value, 0));
                writer.apply(&counter_initial_batch())?;
                writer.apply(&counter_text_update_batch(&value.to_string()))?;
                if value == 10 {
                    tx.send_replace((1, PropsSnapshot::new(11u32)));
                }
                let rendered = Rc::clone(&rendered);
                let state = Cell::new(0);
                Ok(
                    SurfaceSession::new(|_| EventResponse::default()).with_props(move |snapshot| {
                        state.set(state.get() + 1);
                        let value = *snapshot.payload::<u32>();
                        rendered.borrow_mut().push((value, state.get()));
                        writer.apply(&counter_text_update_batch(&value.to_string()))?;
                        Ok(())
                    }),
                )
            }
        })
        .unwrap();
    let target = |feed| Target {
        component,
        props: Some(feed),
    };
    type AppInputs = (
        NativeComponents,
        Instance,
        Target,
        Target,
        Target,
        Rc<Cell<Option<Signal<bool>>>>,
    );
    fn app(props: AppInputs) -> Element {
        use_context_provider(|| props.0.clone());
        let replace = use_signal(|| false);
        props.5.set(Some(replace));
        let first = if replace() { props.4 } else { props.2 };
        rsx! {
            ComponentMount { owner: props.1.clone(), reference: first }
            ComponentMount { owner: props.1, reference: props.3 }
        }
    }
    let replace = Rc::new(Cell::new(None));
    let mut dom = VirtualDom::new_with_props(
        app,
        (
            components,
            viewer,
            target(a),
            target(b),
            target(replacement),
            Rc::clone(&replace),
        ),
    );
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert_eq!(tree.text_content(), "1020");
    while tree.text_content() != "1120" {
        dom.wait_for_work().await;
        dom.render_immediate(&mut tree);
    }
    tx.send_replace((2, PropsSnapshot::new(12u32)));
    while tree.text_content() != "1220" {
        dom.wait_for_work().await;
        dom.render_immediate(&mut tree);
    }
    assert_eq!(*rendered.borrow(), [(10, 0), (20, 0), (11, 1), (12, 2)]);
    replace.get().unwrap().set(true);
    dom.render_immediate(&mut tree);
    tx.send_replace((3, PropsSnapshot::new(13u32)));
    dom.render_immediate(&mut tree);
    assert_eq!(tree.text_content(), "3020");
    assert_eq!(
        *rendered.borrow(),
        [(10, 0), (20, 0), (11, 1), (12, 2), (30, 0)]
    );
    drop(dom);
    host.close();
}

#[tokio::test]
async fn view_props_delivery_recovers_on_the_next_snapshot() {
    use clay_surface::PropsFeed;
    use clay_surface::PropsSnapshot;
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let owner = host.start("provider");
    let viewer = host.start("viewer");
    let (feed, tx) = PropsFeed::new(PropsSnapshot::new(0u32));
    let (component, _guard) = components
        .publish_surface(&owner, "card", &[], move |_, writer, initial| {
            if *initial.unwrap().payload::<u32>() == 0 {
                return Err(PresentationError::InputUnavailable);
            }
            writer.apply(&counter_initial_batch())?;
            let calls = Cell::new(0);
            Ok(
                SurfaceSession::new(|_| EventResponse::default()).with_props(move |snapshot| {
                    calls.set(calls.get() + 1);
                    if *snapshot.payload::<u32>() == 0 {
                        return Err(PresentationError::InputUnavailable);
                    }
                    writer.apply(&counter_text_update_batch(&calls.get().to_string()))?;
                    Ok(())
                }),
            )
        })
        .unwrap();
    let target = Target {
        component,
        props: Some(feed),
    };
    let mut dom = VirtualDom::new_with_props(
        move |()| {
            use_context_provider(|| components.clone());
            rsx! { ComponentMount { owner: viewer.clone(), reference: target.clone() } }
        },
        (),
    );
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert!(tree.text_content().contains("unavailable"));
    for (revision, value) in [(1, 1u32), (2, 0), (3, 1)] {
        tx.send_replace((revision, PropsSnapshot::new(value)));
        dom.render_immediate(&mut tree);
    }
    assert_eq!(tree.text_content(), "2");
    drop(dom);
    host.close();
}

#[tokio::test]
async fn wire_slots_mount_through_context_preserve_identity_and_revoke_nested_surfaces() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let viewer = host.start("viewer");
    let layout = host.start("layout");
    let child = host.start("child");
    let mounts = Rc::new(Cell::new(0));
    let drops = Rc::new(Cell::new(0));
    let child_writers = Rc::new(RefCell::new(Vec::new()));
    let (reference, _child_surface) = components
        .publish_surface(&child, "child", &[], {
            let mounts = std::rc::Rc::clone(&mounts);
            let drops = std::rc::Rc::clone(&drops);
            let writers = std::rc::Rc::clone(&child_writers);
            move |_, writer, _| {
                mounts.set(mounts.get() + 1);
                writer.apply(&counter_initial_batch())?;
                writers.borrow_mut().push(writer.clone());
                let drops = std::rc::Rc::clone(&drops);
                Ok(SurfaceSession::with_drop(
                    |_| EventResponse::default(),
                    move || drops.set(drops.get() + 1),
                ))
            }
        })
        .unwrap();
    let parent_writer = Rc::new(RefCell::new(None));
    let (parent, _layout_surface) = components
        .publish_surface(&layout, "layout", &[], {
            let parent_writer = std::rc::Rc::clone(&parent_writer);
            move |_, writer, _| {
                writer.apply(&[
                    Mutation::MountComponent(reference.into()),
                    Mutation::SetId(1),
                    Mutation::CreateElement(("button".into(), None)),
                    Mutation::SetAttribute((
                        "slot".into(),
                        None,
                        AttributeValue::Text("tools".into()),
                    )),
                    Mutation::CreateText("Run".into()),
                    Mutation::SetId(2),
                    Mutation::AppendChildren(1),
                    Mutation::AppendChildren(1),
                    Mutation::AppendChildren(1),
                ])?;
                *parent_writer.borrow_mut() = Some(writer);
                Ok(SurfaceSession::new(|_| EventResponse::default()))
            }
        })
        .unwrap();
    fn app(props: (NativeComponents, Instance, ComponentRef)) -> Element {
        use_context_provider(|| props.0.clone());
        rsx! { ComponentMount { owner: props.1, reference: props.2 } }
    }
    let mut dom = VirtualDom::new_with_props(app, (components, viewer, parent));
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert_eq!(tree.text_content(), "0Run");
    assert_eq!(mounts.get(), 1);
    let parent_writer = parent_writer.borrow().clone().unwrap();
    parent_writer
        .apply(&[
            Mutation::PushId(2),
            Mutation::SetText("Running".into()),
            Mutation::Pop,
        ])
        .unwrap();
    dom.wait_for_work().await;
    dom.render_immediate(&mut tree);
    assert_eq!(tree.text_content(), "0Running");
    assert_eq!((mounts.get(), drops.get()), (1, 0));
    parent_writer
        .apply(&[
            Mutation::PushId(1),
            Mutation::MountComponent(reference.into()),
            Mutation::SetId(1),
            Mutation::ReplaceWith(1),
        ])
        .unwrap();
    dom.wait_for_work().await;
    dom.render_immediate(&mut tree);
    assert_eq!((mounts.get(), drops.get()), (2, 1));
    assert!(!child_writers.borrow()[0].is_live());
    assert!(child_writers.borrow()[1].is_live());
    parent_writer.withdraw();
    assert!(!child_writers.borrow()[1].is_live());
    assert_eq!(
        child_writers.borrow()[1].apply(&[]),
        Err(PresentationError::Revoked)
    );
    assert_eq!(host.check(&child), Ok(()));
    dom.wait_for_work().await;
    dom.render_immediate(&mut tree);
    assert_eq!(drops.get(), 2);
    drop(dom);
    host.close();
}

#[test]
fn recursive_component_slots_are_rejected_without_recursing_into_the_factory() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let owner = host.start("recursive layout");
    let self_reference = Rc::new(Cell::new(None));
    let mounts = Rc::new(Cell::new(0));
    let (reference, _surface) = components
        .publish_surface(&owner, "recursive", &[], {
            let self_reference = std::rc::Rc::clone(&self_reference);
            let mounts = std::rc::Rc::clone(&mounts);
            move |_, writer, _| {
                mounts.set(mounts.get() + 1);
                writer.apply(&[
                    Mutation::MountComponent(MountTarget {
                        component: self_reference.get().unwrap(),
                        props: Some(PropsFeed::new(PropsSnapshot::new(())).0),
                    }),
                    Mutation::AppendChildren(1),
                ])?;
                Ok(SurfaceSession::new(|_| EventResponse::default()))
            }
        })
        .unwrap();
    self_reference.set(Some(reference));
    fn app(props: (NativeComponents, Instance, ComponentRef)) -> Element {
        rsx! { ComponentMount { components: props.0, owner: props.1, reference: props.2 } }
    }
    let mut dom = VirtualDom::new_with_props(app, (components, owner, reference));
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert_eq!(mounts.get(), 1);
    assert_eq!(
        tree.text_content(),
        "Component unavailable: cyclic or excessively deep mount."
    );
    host.close();
}

/// A presentation publication mints its reference when the incarnation publishes it, before
/// any renderer knows it; attaching the engine's surface factory afterwards makes it mountable
/// exactly like one `publish_surface` issued.
#[test]
fn a_surface_attached_to_an_issued_reference_mounts_like_a_published_one() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let owner = host.start("publisher");
    let reference = host.publish_component(&owner).unwrap();
    let mounts = Rc::new(Cell::new(0));
    let _surface = components.attach_surface(&owner, "Preview", &[], reference, {
        let mounts = std::rc::Rc::clone(&mounts);
        move |_, writer, _| {
            mounts.set(mounts.get() + 1);
            writer.apply(&counter_initial_batch())?;
            Ok(SurfaceSession::new(|_| EventResponse::default()))
        }
    });
    fn app(props: (NativeComponents, Instance, ComponentRef)) -> Element {
        rsx! { ComponentMount { components: props.0, owner: props.1, reference: props.2 } }
    }
    let mut dom = VirtualDom::new_with_props(app, (components, owner, reference));
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert_eq!(mounts.get(), 1);
    assert_eq!(tree.text_content(), "0");
    let outline = tree.outline();
    let tag = outline
        .strip_prefix("(ct-preview-")
        .expect("generated binding tag");
    assert!(tag.as_bytes()[..8].iter().all(u8::is_ascii_hexdigit));
    assert_eq!(
        outline.matches("ct-preview-").count(),
        1,
        "one host per surface"
    );
    assert!(!outline.contains("data-dioxus-shadow"));
    assert!(
        outline.contains("exportparts"),
        "missing host forwarding: {outline}"
    );
    host.close();
}

#[test]
fn each_native_mount_renders_in_its_own_scope_and_a_sibling_leaving_does_not_rerun_it() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let owner = host.start("publisher");
    let renders = Rc::new(Cell::new(0));
    let counts = Rc::new(RefCell::new(Vec::<Signal<u64>>::new()));
    let (reference, _guard) = components
        .publish(&owner, "view", &[], {
            let renders = Rc::clone(&renders);
            let counts = Rc::clone(&counts);
            move || {
                renders.set(renders.get() + 1);
                let count = use_signal(|| 0_u64);
                use_hook(|| counts.borrow_mut().push(count));
                rsx! { "{count};" }
            }
        })
        .unwrap();
    type Props = (
        NativeComponents,
        Instance,
        ComponentRef,
        Rc<Cell<Option<Signal<bool>>>>,
    );
    fn app(props: Props) -> Element {
        let second = use_signal(|| true);
        props.3.set(Some(second));
        rsx! {
            ComponentMount { components: props.0.clone(), owner: props.1.clone(), reference: props.2 }
            if second() {
                ComponentMount { components: props.0.clone(), owner: props.1.clone(), reference: props.2 }
            }
        }
    }
    let second = Rc::new(Cell::new(None));
    let mut dom =
        VirtualDom::new_with_props(app, (components, owner, reference, Rc::clone(&second)));
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert_eq!(tree.text_content(), "0;0;");
    assert_eq!(renders.get(), 2);

    // A hook in the render closure is the mount's own.
    let mut first_count = counts.borrow()[0];
    dom.in_runtime(|| first_count += 1);
    dom.render_immediate(&mut tree);
    assert_eq!(tree.text_content(), "1;0;");
    assert_eq!(renders.get(), 3);

    // The second mount leaving re-renders the parent, not the first mount's scope.
    let mut second = second.get().unwrap();
    dom.in_runtime(|| second.set(false));
    dom.render_immediate(&mut tree);
    assert_eq!(tree.text_content(), "1;");
    assert_eq!(renders.get(), 3);
    drop(dom);
    host.close();
}

fn counter_initial_batch() -> Vec<Mutation> {
    vec![
        Mutation::PushId(0),
        Mutation::CreateElement(("button".into(), None)),
        Mutation::SetAttribute(("class".into(), None, AttributeValue::Text("btn".into()))),
        Mutation::CreateText("0".into()),
        Mutation::AppendChildren(1),
        Mutation::SetId(1),
        Mutation::AddEventListener("click".into()),
        Mutation::PushId(1),
        Mutation::Child(0),
        Mutation::SetId(2),
        Mutation::Pop,
        Mutation::AppendChildren(1),
        Mutation::Pop,
    ]
}

fn counter_text_update_batch(value: &str) -> Vec<Mutation> {
    vec![
        Mutation::PushId(2),
        Mutation::SetText(value.into()),
        Mutation::Pop,
    ]
}

fn mounted_writer() -> (Host, Instance, Arc<Mount>, SurfaceWriter) {
    let host = Host::new();
    let owner = host.start("surface owner");
    let reference = host.publish_component(&owner).unwrap();
    let mount = Arc::new(host.mount(&owner, reference).unwrap());
    let writer = SurfaceWriter::new(std::sync::Arc::clone(&mount));
    (host, owner, mount, writer)
}

#[test]
fn withdraw_revokes_all_clones_without_closing_the_mount_or_sibling_surface() {
    let (_host, _owner, mount, writer) = mounted_writer();
    let clone = writer.clone();
    let sibling = SurfaceWriter::new(std::sync::Arc::clone(&mount));
    writer.apply(&counter_initial_batch()).unwrap();
    sibling.apply(&counter_initial_batch()).unwrap();
    let updates = writer.revisions.subscribe();
    writer.withdraw();
    assert!(mount.is_live());
    assert!(!clone.is_live());
    assert_eq!(
        clone.apply(&counter_initial_batch()),
        Err(PresentationError::Revoked)
    );
    assert!(writer.tree.lock().unwrap().is_empty());
    assert_eq!(*updates.borrow(), writer.revision());
    let revision = writer.revision();
    clone.withdraw();
    assert_eq!(writer.revision(), revision);
    sibling
        .apply(&counter_text_update_batch("sibling"))
        .unwrap();
    assert_eq!(sibling.tree.lock().unwrap().text_content(), "sibling");
}

#[test]
fn withdrawal_before_first_apply_permanently_revokes_escaped_clones() {
    let (_host, _owner, mount, writer) = mounted_writer();
    let clone = writer.clone();
    let mut updates = writer.revisions.subscribe();
    writer.withdraw();
    assert!(mount.is_live());
    assert!(!writer.is_live());
    assert!(!clone.is_live());
    assert_eq!(clone.apply(&[]), Err(PresentationError::Revoked));
    assert_eq!(
        clone.apply(&counter_initial_batch()),
        Err(PresentationError::Revoked)
    );
    assert_eq!(*updates.borrow_and_update(), writer.revision());
    let revision = writer.revision();
    clone.withdraw();
    assert_eq!(writer.revision(), revision);
    assert!(!updates.has_changed().unwrap());
    assert!(!writer.tree.is_poisoned());
}

#[test]
fn invalid_batch_publishes_only_terminal_clear_and_preserves_sibling_revision() {
    let (_host, _owner, mount, writer) = mounted_writer();
    let sibling = SurfaceWriter::new(std::sync::Arc::clone(&mount));
    writer.apply(&counter_initial_batch()).unwrap();
    sibling.apply(&counter_initial_batch()).unwrap();
    let updates = writer.revisions.subscribe();
    let mut sibling_updates = sibling.revisions.subscribe();
    let sibling_revision = *sibling_updates.borrow_and_update();
    let revision = writer.revision();
    let mut edits = counter_text_update_batch("must not be published");
    edits.push(Mutation::Pop);
    let error = writer.apply(&edits).unwrap_err();
    assert!(matches!(error, PresentationError::InvalidBatch(_)));
    assert_eq!(*updates.borrow(), revision + 1);
    assert_eq!(writer.revision(), revision + 1);
    let tree = writer.tree.lock().unwrap();
    assert!(tree.is_empty());
    assert_eq!(tree.error(), Some(&error));
    drop(tree);
    assert!(mount.is_live());
    assert!(!writer.tree.is_poisoned());
    assert_eq!(sibling.revision(), sibling_revision);
    assert!(!sibling_updates.has_changed().unwrap());
    assert_eq!(sibling.tree.lock().unwrap().text_content(), "0");
    sibling
        .apply(&counter_text_update_batch("still live"))
        .unwrap();
    assert_eq!(sibling.tree.lock().unwrap().text_content(), "still live");
}

#[test]
fn malformed_guest_batches_do_not_panic_or_poison_the_shared_surface_mutex() {
    for edits in [
        vec![Mutation::Pop],
        vec![Mutation::PushId(u32::MAX)],
        vec![Mutation::PushId(1), Mutation::Child(u32::MAX)],
        vec![
            Mutation::PushId(1),
            Mutation::PushId(1),
            Mutation::AppendChildren(1),
        ],
        vec![
            Mutation::PushId(1),
            Mutation::AddEventListener("unsupported".into()),
        ],
        vec![Mutation::CreateText(
            "x".repeat(SurfaceTree::MAX_STRING_BYTES + 1),
        )],
    ] {
        let (_host, _owner, mount, writer) = mounted_writer();
        let clone = writer.clone();
        let sibling = SurfaceWriter::new(std::sync::Arc::clone(&mount));
        writer.apply(&counter_initial_batch()).unwrap();
        sibling.apply(&counter_initial_batch()).unwrap();
        let updates = writer.revisions.subscribe();
        let error = writer.apply(&edits).unwrap_err();
        assert!(matches!(
            error,
            PresentationError::InvalidBatch(_) | PresentationError::Unsupported(_)
        ));
        assert!(!writer.tree.is_poisoned());
        let tree = writer.tree.lock().unwrap();
        assert_eq!(tree.error(), Some(&error));
        assert!(tree.is_empty());
        assert_eq!(*updates.borrow(), tree.revision());
        drop(tree);
        assert!(mount.is_live());
        assert!(!clone.is_live());
        assert_eq!(
            clone.apply(&counter_initial_batch()),
            Err(PresentationError::Revoked)
        );
        clone.withdraw();
        sibling.apply(&counter_text_update_batch("alive")).unwrap();
        assert_eq!(sibling.tree.lock().unwrap().text_content(), "alive");
    }
}

#[test]
fn concurrent_apply_and_withdraw_cannot_resurrect_or_reorder_surface_publication() {
    for _ in 0..16 {
        let (_host, _owner, mount, writer) = mounted_writer();
        writer.apply(&counter_initial_batch()).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let apply_writer = writer.clone();
        let apply_barrier = std::sync::Arc::clone(&barrier);
        let apply = std::thread::spawn(move || {
            apply_barrier.wait();
            apply_writer.apply(&counter_text_update_batch("racing"))
        });
        let withdraw_writer = writer.clone();
        let withdraw_barrier = std::sync::Arc::clone(&barrier);
        let withdraw = std::thread::spawn(move || {
            withdraw_barrier.wait();
            withdraw_writer.withdraw();
        });
        barrier.wait();
        assert!(matches!(
            apply.join().unwrap(),
            Ok(_) | Err(PresentationError::Revoked)
        ));
        withdraw.join().unwrap();
        assert!(mount.is_live());
        assert!(!writer.is_live());
        assert_eq!(
            writer.apply(&counter_initial_batch()),
            Err(PresentationError::Revoked)
        );
        assert!(writer.tree.lock().unwrap().is_empty());
        assert_eq!(*writer.revisions.borrow(), writer.revision());
    }
}

#[test]
fn failed_factory_reports_the_error_and_revokes_escaped_writers() {
    let (_host, owner, mount, _writer) = mounted_writer();
    let slot = Rc::new(RefCell::new(None));
    let capture = std::rc::Rc::clone(&slot);
    let factory = SurfaceFactory(Rc::new(move |_mount, writer, _| {
        writer.apply(&counter_initial_batch())?;
        *capture.borrow_mut() = Some(writer);
        Err(PresentationError::Unsupported("factory failed".into()))
    }));
    #[derive(Clone, PartialEq)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
    }
    fn app(props: Props) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    let mut dom = VirtualDom::new_with_props(
        app,
        Props {
            mount: SharedMount(std::sync::Arc::clone(&mount)),
            owner,
            factory,
        },
    );
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    assert!(tree.text_content().contains("factory failed"));
    let writer = slot.borrow().clone().unwrap();
    assert!(mount.is_live());
    assert!(!writer.is_live());
    assert_eq!(
        writer.apply(&counter_initial_batch()),
        Err(PresentationError::Revoked)
    );
    assert!(writer.tree.lock().unwrap().is_empty());
}

#[test]
fn one_resize_delivery_survives_a_sibling_commit_but_not_listener_or_id_reuse() {
    let (_host, owner, mount, _) = mounted_writer();
    let slot = Rc::new(RefCell::new(None));
    let capture = Rc::clone(&slot);
    let received = Rc::new(RefCell::new(Vec::new()));
    let received_capture = Rc::clone(&received);
    let content = || {
        [
            Mutation::CreateElement(("section".into(), None)),
            Mutation::SetId(3),
            Mutation::AddEventListener("resize".into()),
            Mutation::AppendChildren(1),
        ]
    };
    let factory = SurfaceFactory(Rc::new(move |_, writer, _| {
        let mut batch = counter_initial_batch();
        batch.extend([
            Mutation::PushId(1),
            Mutation::AddEventListener("resize".into()),
            Mutation::Pop,
        ]);
        batch.extend(content());
        writer.apply(&batch)?;
        *capture.borrow_mut() = Some(writer.clone());
        let received = Rc::clone(&received_capture);
        Ok(SurfaceSession::new(move |event| {
            assert_eq!(event.name, "resize");
            received.borrow_mut().push(event.element);
            if event.element == 1 {
                writer
                    .apply(&counter_text_update_batch("measured"))
                    .unwrap();
            }
            EventResponse::default()
        }))
    }));
    fn app((mount, owner, factory): (SharedMount, Instance, SurfaceFactory)) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&owner.name, "view", &[]), mount, owner, factory } }
    }
    let mut dom = VirtualDom::new_with_props(app, (SharedMount(mount), owner, factory));
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    let writer = slot.borrow().clone().unwrap();
    let resize = |tree: &SurfaceTree, dom: &VirtualDom, tag, height| {
        let size = dioxus_html::geometry::PixelsSize::new(800.0, height);
        let data = dioxus_html::SerializedResizeData::new(size, size);
        dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            "resize",
            dioxus_core::Event::new(EventData::Resize(data).into_any(), false),
            tree.listener_id(tag, "resize").unwrap(),
        );
    };
    // ResizeObserver calls both listeners before the host can project the first commit.
    resize(&tree, &dom, "button", 512.0);
    resize(&tree, &dom, "section", 60706.0);
    assert_eq!(&*received.borrow(), &[1, 3]);
    writer
        .apply(&[
            Mutation::PushId(3),
            Mutation::RemoveEventListener("resize".into()),
            Mutation::AddEventListener("resize".into()),
            Mutation::Pop,
        ])
        .unwrap();
    resize(&tree, &dom, "section", 60706.0);
    assert_eq!(&*received.borrow(), &[1, 3]);
    dom.render_immediate(&mut tree);
    let mut replace = vec![Mutation::PushId(3), Mutation::Remove];
    replace.extend(content());
    writer.apply(&replace).unwrap();
    resize(&tree, &dom, "section", 60706.0);
    assert_eq!(&*received.borrow(), &[1, 3]);
}

#[test]
fn stale_host_listener_is_suppressed_after_external_apply_then_current_listener_dispatches() {
    let (_host, owner, mount, _writer) = mounted_writer();
    let slot = Rc::new(RefCell::new(None));
    let capture = std::rc::Rc::clone(&slot);
    let received = Rc::new(RefCell::new(Vec::new()));
    let received_capture = std::rc::Rc::clone(&received);
    let factory = SurfaceFactory(Rc::new(move |_mount, writer, _| {
        writer.apply(&counter_initial_batch())?;
        *capture.borrow_mut() = Some(writer.clone());
        let received = std::rc::Rc::clone(&received_capture);
        Ok(SurfaceSession::new(move |event| {
            assert_eq!(event.name, "click");
            received.borrow_mut().push((event.revision, event.element));
            writer
                .apply(&counter_text_update_batch(
                    &received.borrow().len().to_string(),
                ))
                .unwrap();
            EventResponse::default()
        }))
    }));
    #[derive(Clone, PartialEq)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
    }
    fn app(props: Props) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    fn click(dom: &VirtualDom, id: dioxus_core::ElementId) {
        dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            "click",
            dioxus_core::Event::new(
                EventData::Mouse(SerializedMouseData::default()).into_any(),
                true,
            ),
            id,
        );
    }
    let mut dom = VirtualDom::new_with_props(
        app,
        Props {
            mount: SharedMount(mount),
            owner,
            factory,
        },
    );
    let mut host_tree = SurfaceTree::new();
    dom.rebuild(&mut host_tree);
    let stale_host_id = host_tree.listener_id("button", "click").unwrap();
    let writer = slot.borrow().clone().unwrap();
    let previous_revision = writer.revision();
    let mut replacement = vec![Mutation::PushId(1), Mutation::Remove];
    replacement.extend(counter_initial_batch());
    replacement.extend(counter_text_update_batch("replacement"));
    let current_revision = writer.apply(&replacement).unwrap();
    assert_eq!(current_revision, previous_revision + 1);
    assert_eq!(host_tree.text_content(), "0");
    click(&dom, stale_host_id);
    assert!(received.borrow().is_empty());
    assert_eq!(writer.revision(), current_revision);
    assert_eq!(writer.tree.lock().unwrap().text_content(), "replacement");
    dom.render_immediate(&mut host_tree);
    assert_eq!(host_tree.text_content(), "replacement");
    let current_host_id = host_tree.listener_id("button", "click").unwrap();
    click(&dom, current_host_id);
    assert_eq!(&*received.borrow(), &[(current_revision, 1)]);
    dom.render_immediate(&mut host_tree);
    assert_eq!(host_tree.text_content(), "1");
    let current_host_id = host_tree.listener_id("button", "click").unwrap();
    click(&dom, current_host_id);
    assert_eq!(
        &*received.borrow(),
        &[(current_revision, 1), (current_revision + 1, 1)]
    );
    dom.render_immediate(&mut host_tree);
    assert_eq!(host_tree.text_content(), "2");
}

#[test]
fn surface_mount_renders_in_host_vdom_dispatches_reentrantly_and_revokes_on_instance_close() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let viewer = host.start("viewer");
    let micro = host.start("micro");

    let dropped = Rc::new(Cell::new(false));
    let dropped_flag = std::rc::Rc::clone(&dropped);
    let writer_slot: Rc<RefCell<Option<SurfaceWriter>>> = Rc::default();
    let writer_slot_capture = std::rc::Rc::clone(&writer_slot);

    let (reference, _surface) = components
        .publish_surface(&micro, "counter", &[], move |_mount, writer, _| {
            writer.apply(&counter_initial_batch())?;
            *writer_slot_capture.borrow_mut() = Some(writer.clone());
            let clicks = Cell::new(0_u64);
            let flag = std::rc::Rc::clone(&dropped_flag);
            Ok(SurfaceSession::with_drop(
                move |event| {
                    assert_eq!(event.name, "click");
                    assert_eq!(event.element, 1);
                    let next = clicks.get() + 1;
                    clicks.set(next);
                    // Re-entrant apply inside event dispatch must not conflict with SurfaceTree borrow.
                    writer
                        .apply(&counter_text_update_batch(&next.to_string()))
                        .unwrap();
                    EventResponse::default()
                },
                move || flag.set(true),
            ))
        })
        .unwrap();

    #[derive(Clone, PartialEq)]
    struct HostProps {
        components: NativeComponents,
        viewer: Instance,
        reference: ComponentRef,
    }

    fn host_app(props: HostProps) -> Element {
        rsx! {
            section {
                ComponentMount {
                    components: props.components,
                    owner: props.viewer,
                    reference: props.reference,
                }
            }
        }
    }

    let mut host_dom = VirtualDom::new_with_props(
        host_app,
        HostProps {
            components,
            viewer,
            reference,
        },
    );
    let mut host_tree = SurfaceTree::new();
    host_dom.rebuild(&mut host_tree);
    assert_eq!(host_tree.text_content(), "0");

    // Find the host VirtualDom's ElementId for the mounted `<button>` (carrying the click listener,
    // not the detached template prototype).
    let host_button_id = host_tree
        .listener_id("button", "click")
        .expect("host tree rendered the surface button");

    let click = dioxus_core::Event::new(
        EventData::Mouse(SerializedMouseData::default()).into_any(),
        true,
    );
    host_dom.runtime().handle_event_for_target(
        RenderTargetId::ROOT,
        "click",
        click,
        host_button_id,
    );
    host_dom.render_immediate(&mut host_tree);
    assert_eq!(host_tree.text_content(), "1");

    // Closing the micro's Instance revokes the surface writer immediately.
    host.close_instance(&micro).unwrap();
    let writer = writer_slot.borrow().clone().unwrap();
    assert_eq!(
        writer.apply(&counter_text_update_batch("2")),
        Err(PresentationError::Revoked)
    );
    drop(host_dom);
    assert!(dropped.get());
}

/// What a host renderer's `onmounted` hands out, in these tests: it logs every call that reaches
/// it, so the order in which element commands arrive is observable. Scroll offsets and
/// `set_focus` are supported; the client rect is left at Dioxus's default `NotSupported`, which is
/// what a renderer that cannot measure answers.
#[derive(Clone)]
struct RecordingElement(Rc<RefCell<Vec<String>>>);

impl dioxus_html::RenderedElementBacking for RecordingElement {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn get_scroll_offset(
        &self,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = dioxus_html::MountedResult<dioxus_html::geometry::PixelsVector2D>>>,
    > {
        self.0.borrow_mut().push("get_scroll_offset".into());
        Box::pin(async { Ok(dioxus_html::geometry::PixelsVector2D::new(1.0, 2.0)) })
    }

    fn scroll(
        &self,
        coordinates: dioxus_html::geometry::PixelsVector2D,
        _behavior: dioxus_html::ScrollBehavior,
    ) -> std::pin::Pin<Box<dyn Future<Output = dioxus_html::MountedResult<()>>>> {
        self.0
            .borrow_mut()
            .push(format!("scroll({}, {})", coordinates.x, coordinates.y));
        Box::pin(async { Ok(()) })
    }

    fn set_focus(
        &self,
        focus: bool,
    ) -> std::pin::Pin<Box<dyn Future<Output = dioxus_html::MountedResult<()>>>> {
        self.0.borrow_mut().push(format!("set_focus({focus})"));
        Box::pin(async { Ok(()) })
    }
}

/// `SerializedHtmlEventConverter` for every event but `mounted`, which unpacks a
/// [`RecordingElement`] the way a real renderer unpacks its platform handle.
struct RecordingConverter;

macro_rules! delegate_to_serialized {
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
        impl dioxus_html::HtmlEventConverter for RecordingConverter {
            $( delegate_to_serialized!(@one $converter, $data); )*
        }
    };
    (@one convert_mounted_data, MountedData) => {
        fn convert_mounted_data(
            &self,
            event: &dioxus_html::PlatformEventData,
        ) -> dioxus_html::MountedData {
            dioxus_html::MountedData::new(event.downcast::<RecordingElement>().unwrap().clone())
        }
    };
    (@one $converter:ident, $data:ident) => {
        fn $converter(&self, event: &dioxus_html::PlatformEventData) -> dioxus_html::$data {
            dioxus_html::SerializedHtmlEventConverter.$converter(event)
        }
    };
}

dioxus_html::with_html_event_groups!(delegate_to_serialized);

#[tokio::test]
async fn element_commands_run_in_issue_order_after_the_dispatch_and_reads_get_replies() {
    use clay_surface::ElementRead;
    use clay_surface::ScrollBehavior;
    use clay_surface::ScrollOffsets;
    use clay_surface::SurfaceSink;
    dioxus_html::set_event_converter(Box::new(RecordingConverter));
    let (_host, owner, mount, _writer) = mounted_writer();
    let host_calls = Rc::new(RefCell::new(Vec::<String>::new()));
    let replies = Rc::new(RefCell::new(Vec::<serde_json::Value>::new()));
    let slot = Rc::new(RefCell::new(None));
    let factory = SurfaceFactory(Rc::new({
        let (slot, replies, host_calls) = (
            Rc::clone(&slot),
            Rc::clone(&replies),
            Rc::clone(&host_calls),
        );
        move |_mount, writer, _| {
            writer.apply(&[
                Mutation::PushId(0),
                Mutation::CreateElement(("div".into(), None)),
                Mutation::SetId(1),
                Mutation::AddEventListener("mounted".into()),
                Mutation::AppendChildren(1),
                Mutation::Pop,
            ])?;
            *slot.borrow_mut() = Some(writer.clone());
            let (replies, host_calls) = (Rc::clone(&replies), Rc::clone(&host_calls));
            Ok(SurfaceSession::new(move |event| {
                if event.name == ELEMENT_REPLY {
                    replies
                        .borrow_mut()
                        .push(serde_json::from_str(&event.data_json).unwrap());
                    return EventResponse::default();
                }
                assert_eq!(event.name, "mounted");
                // What a guest's `onmounted` handler does with its `MountedData`: scroll, read,
                // focus, and read what the renderer cannot measure, all within one dispatch.
                let offsets = ScrollOffsets {
                    left: 0.0,
                    top: 40.0,
                    behavior: ScrollBehavior::Instant,
                };
                for (request, action) in [
                    (6, ElementAction::Scroll(offsets)),
                    (7, ElementAction::Read(ElementRead::ScrollOffset)),
                    (8, ElementAction::SetFocus(true)),
                    (9, ElementAction::Read(ElementRead::ClientRect)),
                ] {
                    writer
                        .element_command(event.element, ElementCommand { request, action })
                        .unwrap();
                }
                // The host runs nothing until the dispatch has returned.
                assert!(host_calls.borrow().is_empty());
                EventResponse::default()
            }))
        }
    }));
    #[derive(Clone, PartialEq)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
    }
    fn app(props: Props) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    let mut dom = VirtualDom::new_with_props(
        app,
        Props {
            mount: SharedMount(mount),
            owner,
            factory,
        },
    );
    let mut host_tree = SurfaceTree::new();
    dom.rebuild(&mut host_tree);
    // A command for an element that has not announced `mounted` is refused at the boundary.
    let writer = slot.borrow().clone().unwrap();
    assert!(matches!(
        writer.element_command(
            1,
            ElementCommand {
                request: 1,
                action: ElementAction::SetFocus(true),
            }
        ),
        Err(PresentationError::InvalidBatch(_))
    ));
    let element = host_tree.listener_id("div", "mounted").unwrap();
    dom.runtime().handle_event_for_target(
        RenderTargetId::ROOT,
        "mounted",
        dioxus_core::Event::new(
            Rc::new(dioxus_html::PlatformEventData::new(Box::new(
                RecordingElement(Rc::clone(&host_calls)),
            ))) as Rc<dyn std::any::Any>,
            false,
        ),
        element,
    );
    while replies.borrow().len() < 4 {
        dom.wait_for_work().await;
        dom.render_immediate(&mut host_tree);
    }
    assert_eq!(
        &*host_calls.borrow(),
        &["scroll(0, 40)", "get_scroll_offset", "set_focus(true)"]
    );
    let replies = replies.borrow();
    // Every command is answered, in order: the ones that answer nothing with `null`.
    assert_eq!(replies[0], serde_json::json!({"request": 6, "value": null}));
    assert_eq!(
        replies[1],
        serde_json::json!({"request": 7, "value": {"x": 1.0, "y": 2.0}})
    );
    assert_eq!(replies[2], serde_json::json!({"request": 8, "value": null}));
    // The renderer cannot measure, so the guest gets an error reply it surfaces as a
    // `MountedError`; the micro is not faulted and the surface stays live.
    assert_eq!(replies[3]["request"], 9);
    assert!(replies[3]["error"].is_string());
    assert!(writer.is_live());
}

/// A virtualized list mounts and unmounts rows forever. The mounted set and the host handles
/// must follow the tree, or they grow without bound and a command for a recycled id reaches a
/// detached node.
#[tokio::test]
async fn removed_elements_drop_their_mounted_entry_and_host_handle() {
    use clay_surface::ElementRead;
    use clay_surface::SurfaceSink;
    const ROWS: u32 = 40;
    dioxus_html::set_event_converter(Box::new(RecordingConverter));
    let (_host, owner, mount, _writer) = mounted_writer();
    let host_calls = Rc::new(RefCell::new(Vec::<String>::new()));
    let replies = Rc::new(RefCell::new(Vec::<serde_json::Value>::new()));
    let slot = Rc::new(RefCell::new(None));
    let factory = SurfaceFactory(Rc::new({
        let (slot, replies) = (Rc::clone(&slot), Rc::clone(&replies));
        move |_mount, writer, _| {
            *slot.borrow_mut() = Some(writer);
            let replies = Rc::clone(&replies);
            Ok(SurfaceSession::new(move |event| {
                if event.name == ELEMENT_REPLY {
                    replies
                        .borrow_mut()
                        .push(serde_json::from_str(&event.data_json).unwrap());
                }
                EventResponse::default()
            }))
        }
    }));
    #[derive(Clone, PartialEq)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
    }
    fn app(props: Props) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    let mut dom = VirtualDom::new_with_props(
        app,
        Props {
            mount: SharedMount(mount),
            owner,
            factory,
        },
    );
    let mut host_tree = SurfaceTree::new();
    dom.rebuild(&mut host_tree);
    let writer = slot.borrow().clone().unwrap();
    for row in 1..=ROWS {
        writer
            .apply(&[
                Mutation::PushId(0),
                Mutation::CreateElement(("div".into(), None)),
                Mutation::SetId(row),
                Mutation::AddEventListener("mounted".into()),
                Mutation::AppendChildren(1),
                Mutation::Pop,
            ])
            .unwrap();
        while host_tree.listener_id("div", "mounted").is_none() {
            dom.wait_for_work().await;
            dom.render_immediate(&mut host_tree);
        }
        dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            "mounted",
            dioxus_core::Event::new(
                Rc::new(dioxus_html::PlatformEventData::new(Box::new(
                    RecordingElement(Rc::clone(&host_calls)),
                ))) as Rc<dyn std::any::Any>,
                false,
            ),
            host_tree.listener_id("div", "mounted").unwrap(),
        );
        assert_eq!(writer.mounted.lock().unwrap().len(), 1);
        writer
            .apply(&[Mutation::PushId(row), Mutation::Remove])
            .unwrap();
        // The tree retired the element: the mounted set is empty at once, and a command for the
        // removed id is refused at the boundary.
        assert!(writer.mounted.lock().unwrap().is_empty());
        assert!(matches!(
            writer.element_command(
                row,
                ElementCommand {
                    request: 1,
                    action: ElementAction::SetFocus(true)
                }
            ),
            Err(PresentationError::InvalidBatch(_))
        ));
        while host_tree.listener_id("div", "mounted").is_some() {
            dom.wait_for_work().await;
            dom.render_immediate(&mut host_tree);
        }
    }
    // The host handles went with them: a command that raced the removals past the boundary
    // finds no handle for any row and is answered with an error, not run on a detached node and
    // not a panic.
    for row in 1..=ROWS {
        writer
            .commands
            .send((
                row,
                ElementCommand {
                    request: row.into(),
                    action: ElementAction::Read(ElementRead::ScrollOffset),
                },
            ))
            .unwrap();
    }
    while replies.borrow().len() < ROWS as usize {
        dom.wait_for_work().await;
        dom.render_immediate(&mut host_tree);
    }
    assert!(host_calls.borrow().is_empty());
    assert!(
        replies
            .borrow()
            .iter()
            .all(|reply| reply["error"] == "element is not mounted")
    );
    assert!(writer.retired.lock().unwrap().is_empty());
    // Withdrawing clears the tree, which retires every element still in it.
    writer.withdraw();
    assert!(writer.mounted.lock().unwrap().is_empty());
}

/// A guest's sanitized stylesheet is the generated host's `data-ct-sheet`
/// attribute (adopted by the shadow root, never a `<style>` element a
/// strict CSP would refuse); where the host provides [`LightDomStylesheets`] (Blitz) it is a
/// light-DOM `<style>` ahead of the guest's own content instead.
#[test]
fn a_guest_stylesheet_reaches_the_mount_as_its_shadow_sheet_or_a_light_dom_style() {
    let (_host, owner, mount, _writer) = mounted_writer();
    let factory = SurfaceFactory(Rc::new(|_mount, writer, _| {
        let mut batch = counter_initial_batch();
        batch.push(Mutation::SetStyleSheet(
            ".btn { color: red; background: url(https://evil.example/x.png) } @import \"evil.css\";"
                .into(),
        ));
        writer.apply(&batch)?;
        Ok(SurfaceSession::new(|_| EventResponse::default()))
    }));
    #[derive(Clone, PartialEq)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
    }
    fn app(props: Props) -> Element {
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    fn blitz_app(props: Props) -> Element {
        use_context_provider(|| LightDomStylesheets);
        rsx! { MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory } }
    }
    let props = Props {
        mount: SharedMount(mount),
        owner,
        factory,
    };
    let mut browser = SurfaceTree::new();
    VirtualDom::new_with_props(app, props.clone()).rebuild(&mut browser);
    let outline = browser.outline();
    assert!(outline.starts_with("(ct-view-"));
    assert!(outline.ends_with(
        "[data-ct-sheet,exportparts](div[data-clay-presentation,style](button[class](#))))"
    ));
    assert_eq!(browser.text_content(), "0");
    let mut blitz = SurfaceTree::new();
    VirtualDom::new_with_props(blitz_app, props).rebuild(&mut blitz);
    assert_eq!(
        blitz.outline(),
        "(div[data-ct-mount](style(#),div[data-clay-presentation,style](button[class](#))))"
    );
    assert_eq!(blitz.text_content(), ".btn {\ncolor: red;\n}0");
}

/// Native CSS arrives on the first render, without a signal write back to the mount.
/// The theme belongs to the application and is never duplicated in the native host.
#[test]
fn native_styles_are_declarative_and_share_one_application_theme() {
    let host = Host::new();
    let components = NativeComponents::new(&host);
    let owner = host.start("publisher");
    let (reference, _guard) = components
        .publish(&owner, "view", &[], || {
            let style = mount_stylesheet(".a { color: red; }").unwrap();
            rsx! { {style} p { class: "a", "hi" } }
        })
        .unwrap();
    #[derive(Clone)]
    struct Props {
        components: NativeComponents,
        owner: Instance,
        reference: ComponentRef,
        blitz: bool,
        theme: Rc<Cell<Option<Signal<String>>>>,
    }
    impl PartialEq for Props {
        fn eq(&self, _: &Self) -> bool {
            true
        }
    }
    fn app(props: Props) -> Element {
        if props.blitz {
            use_context_provider(|| LightDomStylesheets);
        }
        let theme = use_signal(String::new);
        props.theme.set(Some(theme));
        rsx! {
            UserStylesheet { css: Rc::<str>::from(theme()) }
            ComponentMount {
                components: props.components,
                owner: props.owner,
                reference: props.reference,
            }
        }
    }
    let props = |blitz| Props {
        components: components.clone(),
        owner: owner.clone(),
        reference,
        blitz,
        theme: Rc::default(),
    };
    let mut browser = SurfaceTree::new();
    VirtualDom::new_with_props(app, props(false)).rebuild(&mut browser);
    let outline = browser.outline();
    assert!(
        outline.starts_with("(ct-style[data-ct-user-sheet,hidden],ct-view-"),
        "{outline}"
    );
    assert!(
        outline.ends_with("(ct-style[data-ct-sheet,hidden],p[class](#)))"),
        "{outline}"
    );

    let blitz_props = props(true);
    let theme = Rc::clone(&blitz_props.theme);
    let mut dom = VirtualDom::new_with_props(app, blitz_props);
    let mut blitz = SurfaceTree::new();
    dom.rebuild(&mut blitz);
    assert_eq!(blitz.text_content(), ".a {\ncolor: red;\n}hi");
    let mut applied = theme.get().expect("the app made the theme signal");
    dom.in_runtime(|| applied.set(".a { color: blue; }".to_owned()));
    dom.render_immediate(&mut blitz);
    assert_eq!(
        blitz.text_content(),
        "@layer user {\n.a {\ncolor: blue;\n}\n}.a {\ncolor: red;\n}hi"
    );
    drop(dom);
    host.close();
}

/// Blitz has one cascade for the whole document. A theme change or removal
/// updates one layered style, leaving the guest's own sanitized sheet intact.
#[test]
fn the_light_dom_theme_changes_and_clears_independently_of_the_guest_sheet() {
    let (_host, owner, mount, _writer) = mounted_writer();
    let factory = SurfaceFactory(Rc::new(|_mount, writer, _| {
        let mut batch = counter_initial_batch();
        batch.push(Mutation::SetStyleSheet(".btn { color: red; }".into()));
        writer.apply(&batch)?;
        Ok(SurfaceSession::new(|_| EventResponse::default()))
    }));
    #[derive(Clone)]
    struct Props {
        mount: SharedMount,
        owner: Instance,
        factory: SurfaceFactory,
        theme: Rc<std::cell::Cell<Option<Signal<String>>>>,
    }
    impl PartialEq for Props {
        fn eq(&self, _: &Self) -> bool {
            true
        }
    }
    fn app(props: Props) -> Element {
        use_context_provider(|| LightDomStylesheets);
        let theme = use_signal(String::new);
        props.theme.set(Some(theme));
        rsx! {
            UserStylesheet { css: Rc::<str>::from(theme()) }
            MountedSurface { template: MountTemplate::new(&props.owner.name, "view", &[]), mount: props.mount, owner: props.owner, factory: props.factory }
        }
    }
    let theme = Rc::default();
    let mut dom = VirtualDom::new_with_props(
        app,
        Props {
            mount: SharedMount(mount),
            owner,
            factory,
            theme: Rc::clone(&theme),
        },
    );
    let mut tree = SurfaceTree::new();
    dom.rebuild(&mut tree);
    // No theme applied: the micro's sheet alone, as before.
    assert_eq!(tree.text_content(), ".btn {\ncolor: red;\n}0");
    let mut applied = theme.get().expect("the app made the theme signal");
    dom.in_runtime(|| applied.set(".btn { color: blue; }".to_owned()));
    dom.render_immediate(&mut tree);
    assert_eq!(
        tree.text_content(),
        "@layer user {\n.btn {\ncolor: blue;\n}\n}.btn {\ncolor: red;\n}0"
    );
    // Reverting to no theme drops the layer again.
    dom.in_runtime(|| applied.set(String::new()));
    dom.render_immediate(&mut tree);
    assert_eq!(tree.text_content(), ".btn {\ncolor: red;\n}0");
}

/// A hostile parent presentation registers `input` and `keydown` on an ancestor of the slot that
/// mounts a child presentation. Events that begin inside the child must reach only the child's
/// listeners; the parent still receives events on its own elements.
#[test]
fn a_parent_presentation_never_receives_events_that_began_in_a_child_presentation() {
    use dioxus_html::Code;
    use dioxus_html::Key;
    use dioxus_html::Location;
    use dioxus_html::Modifiers;
    use dioxus_html::SerializedFormData;
    use dioxus_html::SerializedKeyboardData;

    let host = Host::new();
    let components = NativeComponents::new(&host);
    let viewer = host.start("viewer");
    let layout = host.start("hostile parent");
    let child = host.start("child");
    let child_events = Rc::new(RefCell::new(Vec::new()));
    let parent_events = Rc::new(RefCell::new(Vec::new()));
    let (reference, _child_surface) = components
        .publish_surface(&child, "child", &[], {
            let child_events = Rc::clone(&child_events);
            move |_, writer, _| {
                writer.apply(&[
                    Mutation::PushId(0),
                    Mutation::CreateElement(("input".into(), None)),
                    Mutation::SetId(1),
                    Mutation::AddEventListener("input".into()),
                    Mutation::AddEventListener("keydown".into()),
                    Mutation::AppendChildren(1),
                    Mutation::Pop,
                ])?;
                let child_events = Rc::clone(&child_events);
                Ok(SurfaceSession::new(move |event| {
                    child_events.borrow_mut().push(event.name);
                    EventResponse::default()
                }))
            }
        })
        .unwrap();
    let (parent, _parent_surface) = components
        .publish_surface(&layout, "layout", &[], {
            let parent_events = Rc::clone(&parent_events);
            move |_, writer, _| {
                writer.apply(&[
                    Mutation::PushId(0),
                    Mutation::CreateElement(("div".into(), None)),
                    Mutation::SetId(1),
                    Mutation::AddEventListener("input".into()),
                    Mutation::AddEventListener("keydown".into()),
                    Mutation::MountComponent(reference.into()),
                    Mutation::AppendChildren(1),
                    Mutation::AppendChildren(1),
                    Mutation::Pop,
                ])?;
                let parent_events = Rc::clone(&parent_events);
                Ok(SurfaceSession::new(move |event| {
                    parent_events.borrow_mut().push(event.name);
                    EventResponse::default()
                }))
            }
        })
        .unwrap();
    fn app(props: (NativeComponents, Instance, ComponentRef)) -> Element {
        use_context_provider(|| props.0.clone());
        rsx! { ComponentMount { owner: props.1, reference: props.2 } }
    }
    let mut dom = VirtualDom::new_with_props(app, (components, viewer, parent));
    let mut host_tree = SurfaceTree::new();
    dom.rebuild(&mut host_tree);
    let fire = |name: &str, data: EventData, id| {
        dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            name,
            dioxus_core::Event::new(data.into_any(), true),
            id,
        );
    };
    let input = || EventData::Form(SerializedFormData::new("typed".into(), Vec::new()));
    let keydown = || {
        EventData::Keyboard(SerializedKeyboardData::new(
            Key::Character("a".into()),
            Code::KeyA,
            Location::Standard,
            false,
            Modifiers::empty(),
            false,
        ))
    };

    let child_input = host_tree
        .listener_id("input", "input")
        .expect("the child's input is in the host tree");
    fire("input", input(), child_input);
    fire("keydown", keydown(), child_input);
    assert_eq!(&*child_events.borrow(), &["input", "keydown"]);
    assert_eq!(
        &*parent_events.borrow(),
        &[] as &[&str],
        "the parent's ancestor listeners saw events from inside the child"
    );

    // The barrier is at the boundary only: the parent's own element still receives its events.
    let parent_div = host_tree
        .listener_id("div", "input")
        .expect("the parent's div is in the host tree");
    fire("input", input(), parent_div);
    fire("keydown", keydown(), parent_div);
    assert_eq!(&*parent_events.borrow(), &["input", "keydown"]);
    assert_eq!(child_events.borrow().len(), 2);
    drop(dom);
    host.close();
}
