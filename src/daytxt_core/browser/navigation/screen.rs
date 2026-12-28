//! The browser in the real shell, over a real node: what is on screen, what a press does, and what
//! the node was asked for on the way.

use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::node::DrawerRef;
use clay_dioxus::NativeComponents;
use clay_mdk::Capability;
use clay_mdk::hooks::PresentationSlot;
use daytxt_views::Query;
use dioxus::prelude::*;
use dioxus_core::ElementId;
use dioxus_core::RenderTargetId;
use dioxus_html::EventData;
use dioxus_html::SerializedFormData;
use dioxus_html::SerializedMouseData;
use micro_shell_manifest::NavigateRequest;
use tokio::sync::watch;

use crate::CompositionRuntime;
use crate::HostInputs;
use crate::Insets;
use crate::Renderer;
use crate::browser::micro::ID;
use crate::browser::tests::Fixture;
use crate::browser::tests::Rig;
use crate::browser::tests::fixture;
use crate::browser::tests::note;
use crate::browser::tests::note_key;
use crate::browser::tests::phase;
use crate::tests::call_publication;
use crate::tests::served;
use crate::tests::shell_micro;

const WIDE: f64 = 1280.0;
const COMPACT: f64 = 390.0;

#[derive(Clone, Props)]
struct Host {
    components: NativeComponents,
    reference: Capability,
    width: watch::Receiver<f64>,
}

impl PartialEq for Host {
    fn eq(&self, _: &Self) -> bool {
        // The root is rendered once.
        true
    }
}

/// What the application supplies around the shell's root, in a window whose width can change.
fn host(props: Host) -> Element {
    use_context_provider(|| props.components.clone());
    use_context_provider(|| clay_mdk::host::LightDomStylesheets);
    let mut width = use_signal(|| *props.width.borrow());
    let resized = props.width.clone();
    use_future(move || {
        let mut resized = resized.clone();
        async move {
            while resized.changed().await.is_ok() {
                let next = *resized.borrow_and_update();
                width.set(next);
            }
        }
    });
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
        start: None,
    });
    rsx! { PresentationSlot { reference: props.reference } }
}

struct Screen<'a> {
    runtime: &'a CompositionRuntime,
    dom: VirtualDom,
    tree: clay_surface::SurfaceTree,
    width: watch::Sender<f64>,
}

impl Screen<'_> {
    /// Renders until `seen` holds of the text on screen.
    async fn until(&mut self, what: &str, seen: impl Fn(&str) -> bool) {
        phase(format_args!("wait until it {what}"));
        let waited = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.dom.render_immediate(&mut self.tree);
                if seen(&self.tree.text_content()) {
                    return;
                }
                self.dom.wait_for_work().await;
            }
        })
        .await;
        assert!(
            waited.is_ok(),
            "never {what}; on screen:\n{}",
            self.tree.text_content()
        );
    }

    async fn shows(&mut self, text: &str) {
        self.until(&format!("showed {text:?}"), |screen| screen.contains(text))
            .await;
    }

    async fn lacks(&mut self, text: &str) {
        self.until(&format!("lost {text:?}"), |screen| !screen.contains(text))
            .await;
    }

    /// The one control called `name`, once it is there.
    async fn control(&mut self, name: &str, event: &str) -> ElementId {
        phase(format_args!("wait for {name:?} to take a {event}"));
        let found = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.dom.render_immediate(&mut self.tree);
                if let [element] = clay_surface::listeners_named(&self.tree, name, event)[..] {
                    return element;
                }
                self.dom.wait_for_work().await;
            }
        })
        .await;
        found.unwrap_or_else(|_| {
            panic!(
                "{} controls are called {name:?}; on screen:\n{}",
                clay_surface::listeners_named(&self.tree, name, event).len(),
                self.tree.text_content()
            )
        })
    }

    fn dispatch(&self, element: ElementId, name: &str, data: EventData) {
        self.dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            name,
            dioxus_core::Event::new(data.into_any(), true),
            element,
        );
    }

    async fn press(&mut self, name: &str) {
        let element = self.control(name, "click").await;
        self.dispatch(
            element,
            "click",
            EventData::Mouse(SerializedMouseData::default()),
        );
    }

    async fn type_note(&mut self, text: &str) {
        self.type_into("Note text", text).await;
    }

    async fn type_into(&mut self, name: &str, text: &str) {
        let element = self.control(name, "input").await;
        self.dispatch(
            element,
            "input",
            EventData::Form(SerializedFormData::new(text.to_owned(), Vec::new())),
        );
    }

    fn resize(&self, width: f64) {
        self.width.send(width).unwrap();
    }

    async fn call<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        call: &str,
        request: &Req,
    ) -> Resp {
        call_publication(self.runtime, micro_shell_manifest::ID, call, request).await
    }

    async fn navigate(&self, row: Option<&str>) {
        self.call::<_, ()>(
            micro_shell_manifest::NAVIGATE,
            &NavigateRequest {
                panel: ID.to_owned(),
                row: row.map(str::to_owned),
            },
        )
        .await;
    }

    /// Whether there was anywhere to go back to.
    async fn back(&self) -> bool {
        self.call(micro_shell_manifest::BACK, &()).await
    }
}

/// Runs `scenario` in a window `width` wide whose shell has the browser of `rig`'s node.
async fn on_screen(rig: &Rig, width: f64, scenario: impl AsyncFnOnce(&mut Screen<'_>)) {
    phase("start the shell");
    dioxus_html::set_event_converter(Box::new(dioxus_html::SerializedHtmlEventConverter));
    let browser = crate::browser::micro(
        rig.operator.clone(),
        crate::browser::BrowserHost::new(
            Arc::new(|task| {
                tokio::spawn(task);
            }),
            Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
        ),
    );
    let runtime = CompositionRuntime::new(
        Arc::new(clay_store::MemoryStore::new()),
        vec![shell_micro(), browser],
    )
    .await
    .expect("a memory store does not fail");
    assert!(
        runtime.installation_errors.is_empty(),
        "{:?}",
        runtime.installation_errors
    );
    served(&runtime, async {
        let mut roots = runtime.roots.clone();
        while runtime.roots.rows().unwrap().is_empty() {
            roots.changed().await.unwrap();
        }
        let rows = runtime.roots.rows().unwrap();
        let root = rows
            .iter()
            .find(|row| row.key == micro_shell_manifest::ID)
            .unwrap();
        let (sender, receiver) = watch::channel(width);
        let mut screen = Screen {
            runtime: &runtime,
            dom: VirtualDom::new_with_props(
                host,
                Host {
                    components: runtime.components.clone(),
                    reference: root.links[root.value.content.index()].clone(),
                    width: receiver,
                },
            ),
            tree: clay_surface::SurfaceTree::new(),
            width: sender,
        };
        screen.dom.rebuild(&mut screen.tree);
        screen.navigate(None).await;
        scenario(&mut screen).await;
        phase("shut the shell down");
    })
    .await;
}

fn short(id: impl std::fmt::Display) -> String {
    id.to_string().chars().take(8).collect()
}

fn open_drawer(drawer: &DrawerRef) -> String {
    format!("Open Drawer {}", short(drawer.drawer))
}

/// The row of a note of the fixture, which is called `title` once its text is read.
fn open_note(doc: &DocId, title: &str) -> String {
    let slot = title.split(' ').next_back().unwrap();
    format!("Open note {title}, {} · {slot}", short(doc))
}

fn asked(rig: &Rig, method: &str) -> usize {
    rig.wire
        .read()
        .methods
        .iter()
        .filter(|asked| asked.ends_with(method))
        .count()
}

#[tokio::test]
async fn hosting_is_read_only_in_drawer_context_and_not_a_claim_of_absence() {
    let rig = Rig::boot().await;
    let Fixture { a, b, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        for drawer in [&a, &b] {
            screen.press(&open_drawer(drawer)).await;
            screen.press("Show context").await;
            screen.shows(&drawer.descriptor.to_string()).await;
            screen.shows("No agreement requested on this device").await;
            screen.lacks("Not hosted").await;
            assert!(screen.back().await);
            screen.lacks("This drawer").await;
        }
        assert!(asked(&rig, "listAnchorships") >= 2);
        assert_eq!(asked(&rig, "requestAnchoring"), 0);
    })
    .await;
    rig.stop().await;
}

/// A row of the list beside a page replaces that page; back then returns to where the first was
/// opened from. A list reads each of its notes once, for its title, and each opened note is one read
/// more.
#[tokio::test]
async fn a_row_beside_the_page_previews_and_back_returns_to_the_drawer() {
    let rig = Rig::boot().await;
    let Fixture { a, x, y, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        screen.press(&open_drawer(&a)).await;
        // The drawer's page lists its notes, and the list beside it is still of drawers.
        screen.press(&open_note(&x, "x main")).await;
        screen.shows("x main\n").await;
        // One read for each of the drawer's two documents, and one for the page.
        assert_eq!(asked(&rig, "readDatums"), 3);
        // Now the list beside the page is of the drawer's notes.
        screen.press(&open_note(&y, "y draft")).await;
        screen.shows("y draft\n").await;
        screen.lacks("x main\n").await;
        assert_eq!(asked(&rig, "readDatums"), 4);

        assert!(screen.back().await);
        screen.shows("New note").await;
        screen.lacks("y draft\n").await;
        assert!(screen.back().await);
        screen.lacks("New note").await;
        screen.shows("Cabinet").await;
        // The home the shell opened on is the only thing under the browser.
        assert!(screen.back().await);
        assert!(!screen.back().await);
    })
    .await;
    assert_eq!(asked(&rig, "readDatums"), 4);
    rig.stop().await;
}

/// The context is over the page, not a place after it: back dismisses it first and forward never
/// brings it back. A link in it is followed, so back returns to the page it was opened on.
#[tokio::test]
async fn back_dismisses_the_context_before_it_leaves_the_page() {
    let rig = Rig::boot().await;
    let Fixture { a, x, .. } = fixture(&rig).await;
    on_screen(&rig, COMPACT, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press(&open_note(&x, "x main")).await;
        screen.shows("x main\n").await;
        screen.press("Show context").await;
        screen.shows("Read at").await;
        assert!(screen.back().await);
        screen.lacks("Read at").await;
        screen.shows("x main\n").await;
        assert!(
            !screen
                .call::<_, bool>(micro_shell_manifest::FORWARD, &())
                .await,
            "a dismissed context is not a forward entry"
        );

        screen.press("Show context").await;
        screen.press("Contents").await;
        screen.press(&format!("Open {}", note_key("draft"))).await;
        screen.shows("x draft\n").await;
        screen.lacks("Read at").await;
        assert!(screen.back().await);
        screen.shows("x main\n").await;
        screen.lacks("x draft\n").await;
    })
    .await;
    rig.stop().await;
}

/// The page follows its note. The exact version it was opened at does not, and says so.
#[tokio::test]
async fn an_exact_version_stays_while_the_note_moves_on() {
    let rig = Rig::boot().await;
    let Fixture { a, x, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press(&open_note(&x, "x main")).await;
        screen.shows("x main\n").await;
        screen.press("Show context").await;
        screen.press("Open this exact version").await;
        screen.shows("An exact version").await;
        screen.shows("x main\n").await;
        rig.write(
            &a,
            &x,
            [(note_key("main"), note("x rewritten\nand the rest of it"))],
            [],
        )
        .await;
        // Another place and back: the pinned page is asked for again and answers the same.
        assert!(screen.back().await);
        screen.shows("x rewritten\n").await;
        assert!(
            screen
                .call::<_, bool>(micro_shell_manifest::FORWARD, &())
                .await
        );
        screen.shows("An exact version").await;
        screen.shows("x main\n").await;
        screen.lacks("x rewritten\n").await;
        screen.press("Open the current version").await;
        screen.shows("x rewritten\n").await;
    })
    .await;
    rig.stop().await;
}

/// Any micro may ask the shell to open a row by name. A name the browser did not hand out opens a
/// page that says so, and nothing is asked of the node about it.
#[tokio::test]
async fn a_fabricated_row_opens_nothing_and_asks_the_node_for_nothing() {
    let rig = Rig::boot().await;
    let Fixture { a, x, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        screen.shows("Cabinet").await;
        let before = rig.wire.read().methods.len();
        for forged in [x.to_string(), a.drawer.to_string(), "0".repeat(32)] {
            screen.navigate(Some(&forged)).await;
            screen.shows("Nothing is open here").await;
        }
        let methods = rig.wire.read().methods[before..].to_vec();
        // Background host-side drawer/invite feeds for the operator's own listed drawers may tick,
        // but nothing is ever asked of the node for the forged row tokens.
        assert!(
            methods
                .iter()
                .all(|method| method.ends_with("listDrawers") || method.ends_with("listInvites")),
            "{methods:?}"
        );
    })
    .await;
    rig.stop().await;
}

/// Unsaved text is kept across a change of width, which mounts the page anew, and across going
/// somewhere else. A save over a note that changed meanwhile writes nothing and shows both.
#[tokio::test]
async fn a_draft_survives_resizing_and_leaving_and_a_conflict_shows_both_texts() {
    let rig = Rig::boot().await;
    let Fixture { a, x, y, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press(&open_note(&x, "x main")).await;
        screen.press("Edit").await;
        screen.type_note("my own words").await;
        screen.resize(COMPACT);
        screen.shows("my own words").await;
        screen.resize(WIDE);
        screen.press(&open_note(&y, "y draft")).await;
        screen.shows("y draft\n").await;
        screen.press(&open_note(&x, "x main")).await;
        screen.shows("my own words").await;

        rig.write(
            &a,
            &x,
            [(note_key("main"), note("someone else's\nand the rest of it"))],
            [],
        )
        .await;
        screen.press("Save").await;
        screen
            .shows("This note changed while you were editing")
            .await;
        screen.shows("someone else's\n").await;
        screen.shows("my own words").await;
        screen.press("Replace it with mine").await;
        screen.lacks("Discard draft").await;
        screen.shows("my own words").await;
        screen.lacks("someone else's").await;
    })
    .await;
    rig.stop().await;
}

/// A new note is a document put into the drawer and then a write to it. When the write fails, the
/// next attempt uses the document that is already there.
#[tokio::test]
async fn a_new_note_that_was_not_saved_is_saved_into_the_document_already_made() {
    let rig = Rig::boot().await;
    let Fixture { a, .. } = fixture(&rig).await;
    let create_before = asked(&rig, "createDoc");
    on_screen(&rig, COMPACT, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press("New note").await;
        screen.type_note("written on a phone").await;
        rig.wire
            .fault(|faults| faults.forget_handles_of = Some("writeDatums"));
        screen.press("Save").await;
        screen.shows("Not saved").await;
        screen.shows("Its document was made").await;
        rig.wire.fault(|faults| faults.forget_handles_of = None);
        screen.press("Save").await;
        // The page the note was written on is the note's own now.
        screen.press("Edit").await;
        screen.shows("written on a phone").await;
        screen.press("Discard draft").await;
        assert!(screen.back().await);
        screen.shows("All documents").await;
    })
    .await;
    assert_eq!(asked(&rig, "createDoc"), create_before + 1);
    rig.stop().await;
}

/// What a drawer lists is not what this build can show: a document with nothing in it and one that
/// holds another kind are both there, and each says what it is.
#[tokio::test]
async fn every_listed_document_is_shown_for_what_it_holds() {
    let rig = Rig::boot().await;
    let Fixture { a, .. } = fixture(&rig).await;
    let empty = rig.put(&a, None).await;
    let other = rig.put(&a, None).await;
    let key = DatumKey::from_text(Query::ID, "notes").unwrap();
    let query = serde_json::to_value(Query::notes()).unwrap();
    rig.write(&a, &other, [(key.clone(), query)], []).await;
    on_screen(&rig, COMPACT, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press("All documents").await;
        screen
            .press(&format!("Open document {}", short(&empty)))
            .await;
        screen
            .shows("This document is here and holds nothing.")
            .await;
        assert!(screen.back().await);
        // The page is mounted anew, and lists what it listed.
        screen
            .press(&format!("Open document {}", short(&other)))
            .await;
        screen.press(&format!("Open {key}")).await;
        screen
            .shows(&format!("This build has no view for {}", key.tag()))
            .await;
        screen
            .shows("\"$type\": \"org.example.daytxt.query\"")
            .await;
        screen.lacks("Edit").await;
    })
    .await;
    rig.stop().await;
}

/// The browser is stopped when another panel is shown, and comes back to its places and drafts.
#[tokio::test]
async fn a_stopped_browser_comes_back_to_its_place_and_its_draft() {
    let rig = Rig::boot().await;
    let Fixture { a, x, .. } = fixture(&rig).await;
    on_screen(&rig, COMPACT, async |screen| {
        screen.press(&open_drawer(&a)).await;
        screen.press(&open_note(&x, "x main")).await;
        screen.press("Edit").await;
        screen.type_note("half a thought").await;
        for _ in 0..3 {
            assert!(screen.back().await);
        }
        screen.shows("Home").await;
        let browser = crate::tests::id(ID);
        crate::tests::settle(screen.runtime, || {
            screen.runtime.state(&browser) == crate::MicroState::Idle
        })
        .await;
        for _ in 0..3 {
            assert!(
                screen
                    .call::<_, bool>(micro_shell_manifest::FORWARD, &())
                    .await
            );
        }
        screen.shows("half a thought").await;
    })
    .await;
    rig.stop().await;
}

/// People is a tab of the drawer and lists members live. Inviting is a sheet over it, which creates
/// and closes reusable invite links without any manual refresh control, and Join surfaces invalid links as warnings.
#[tokio::test]
async fn people_lists_members_manages_invite_links_and_join_reports_bad_links() {
    let rig = Rig::boot().await;
    let Fixture { a, .. } = fixture(&rig).await;
    on_screen(&rig, WIDE, async |screen| {
        screen.press("Join").await;
        screen.shows("Join a drawer").await;
        screen.type_into("Invite link", "not-a-valid-invite").await;
        screen.press("Open link").await;
        screen.shows("Couldn't open invite").await;
        assert!(screen.back().await);

        screen.press(&open_drawer(&a)).await;
        screen.press("People").await;
        screen.shows("Members").await;
        screen.shows("Owner").await;
        screen.press("Invite someone").await;
        screen.shows("Create an invite link").await;
        screen.press("Create invite link").await;
        screen.shows("Shareable link").await;
        screen.shows("0 admitted").await;

        let invites = rig.operator.list_invites(a.clone()).await.unwrap();
        assert_eq!(invites.invites.len(), 1);
        let invite_drawer = invites.invites[0].invite_drawer.drawer;
        screen
            .press(&format!("Close invite {}", short(invite_drawer)))
            .await;
        screen.shows("Closed links").await;
        assert!(screen.back().await, "the sheet is over the tab");
        screen.shows("Members").await;
    })
    .await;
    rig.stop().await;
}
