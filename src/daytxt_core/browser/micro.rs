//! The browser as a built-in of the shell: its manifest, and the one place its state is turned into
//! calls of the node.
//!
//! It is a list panel (ADR 032 §8). The list is the drawers, or the notes of the drawer whose note
//! is open; the details are the page that is open. A sheet of its own holds the context of that
//! page, so back dismisses the context before it leaves the page. The stack is the shell's
//! throughout, and what is open is told to [`State`] by the panel's views.
//!
//! It holds the operator's port, so it is locked and native, and publishes nothing but its views.

use crate::InstalledMicro;
use crate::browser::BrowseError;
use crate::browser::Session;
use crate::browser::document::DocumentRead;
use crate::browser::feed::BoardRows;
use crate::browser::people;
use crate::browser::route::Destination;
use crate::browser::route::Routes;
use crate::browser::state::Board;
use crate::browser::state::DraftId;
use crate::browser::state::Effect;
use crate::browser::state::Event;
use crate::browser::state::NoteRow;
use crate::browser::state::Opened;
use crate::browser::state::State;
use crate::browser::view;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use clay_cabinet::Sleep;
use clay_cabinet::Spawn;
use clay_mdk::Capability;
use clay_mdk::ComponentDecl;
use clay_mdk::Context;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroId;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::PackageDecl;
use clay_mdk::Sidecar;
use clay_mdk::host::factory;
use clay_node::Operator;
use daytxt_views::Query;
use futures::StreamExt;
use futures::future::AbortHandle;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use micro_shell_manifest::NavigateRequest;
use micro_shell_manifest::OpenSheetRequest;
use micro_shell_manifest::Panel;
use micro_shell_manifest::ShellPanels;
use micro_shell_manifest::Socket;
use serde_json::Value;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::watch;

pub const ID: &str = "dayframe.drawers";
/// The panel of the sheet that holds an open page's context.
const CONTEXT_PANEL: &str = "dayframe.drawers.context";
/// The panel of the adaptive sheet for opening an invite link and requesting to join a drawer.
const JOIN_PANEL: &str = "dayframe.drawers.join";
/// The panel of the adaptive sheet for reviewing pending join requests across all managed drawers.
const REQUESTS_PANEL: &str = "dayframe.drawers.requests";

/// Writes text to the host clipboard when available.
pub type CopyText = Arc<dyn Fn(&str) + Send + Sync>;

/// Host-supplied capabilities for the built-in Drawers browser: task spawning, host timer for
/// snapshot-backed feeds, invite link base URL, optional launch invite token, and clipboard copy.
#[derive(Clone)]
pub struct BrowserHost {
    pub spawn: Spawn,
    pub sleep: Sleep,
    /// Unstable base URL for generated invite links (e.g. `https://host/invite-unstable` on web or
    /// `daytxt-unstable://invite` on native).
    pub invite_base_url: Option<String>,
    /// An invite token or URL captured at launch. Consumed once on first mount to open the Join
    /// sheet preview; never auto-submits a join request.
    pub initial_invite: Option<String>,
    /// Optional host clipboard writer invoked when the user copies a newly created invite link.
    pub copy_text: Option<CopyText>,
}

impl BrowserHost {
    pub fn new(spawn: Spawn, sleep: Sleep) -> Self {
        Self {
            spawn,
            sleep,
            invite_base_url: None,
            initial_invite: None,
            copy_text: None,
        }
    }
}

struct Drawers;

impl PackageDecl for Drawers {
    const ID: &'static str = ID;
    const VERSION: u32 = 1;
    const AUTHORITY: &'static str = "org.example.dayframe.drawers";
}

struct ListView;

impl ComponentDecl for ListView {
    const NAME: &'static str = "list";
}

struct PageView;

impl ComponentDecl for PageView {
    const NAME: &'static str = "page";
}

struct ContextView;

impl ComponentDecl for ContextView {
    const NAME: &'static str = "context";
}

struct JoinView;

impl ComponentDecl for JoinView {
    const NAME: &'static str = "join";
}

struct RequestsView;

impl ComponentDecl for RequestsView {
    const NAME: &'static str = "requests";
}

fn manifest() -> MicroManifest {
    use micro_shell_manifest as shell;
    ManifestBuilder::new()
        .view::<ListView>()
        .view::<PageView>()
        .view::<ContextView>()
        .view::<JoinView>()
        .view::<RequestsView>()
        .requires(
            shell::NAVIGATE,
            shell::NAVIGATE_CONTRACT,
            Necessity::Required,
        )
        .requires(
            shell::OPEN_SHEET,
            shell::OPEN_SHEET_CONTRACT,
            Necessity::Required,
        )
        .requires(
            shell::NAVIGATION_RACK,
            shell::NAVIGATION_RACK_CONTRACT,
            Necessity::Required,
        )
        .writes::<ShellPanels>("panels", Necessity::Required)
        .contributes::<ShellPanels>("panel", ID, |at| Panel {
            title: "Drawers".into(),
            sockets: vec![Socket::List],
            content: at.own::<ListView>(),
            details: Some(at.own::<PageView>()),
            home: false,
        })
        .contributes::<ShellPanels>("context", CONTEXT_PANEL, |at| Panel {
            title: "Context".into(),
            sockets: vec![Socket::Sheet],
            content: at.own::<ContextView>(),
            details: None,
            home: false,
        })
        .contributes::<ShellPanels>("join", JOIN_PANEL, |at| Panel {
            title: "Join a drawer".into(),
            sockets: vec![Socket::Sheet],
            content: at.own::<JoinView>(),
            details: None,
            home: false,
        })
        .contributes::<ShellPanels>("requests", REQUESTS_PANEL, |at| Panel {
            title: "Join requests".into(),
            sockets: vec![Socket::Sheet],
            content: at.own::<RequestsView>(),
            details: None,
            home: false,
        })
        .build()
}

/// What outlives an activation: the shell stops a micro none of whose panels is shown, and comes
/// back to a stack that still names its places and a reader who still has unsaved text.
struct Kept {
    routes: Routes,
    state: watch::Sender<State>,
    initial_invite: RefCell<Option<String>>,
}

/// The browser of the node behind `operator`, as a built-in every host installs.
pub fn micro(operator: Operator, host: BrowserHost) -> InstalledMicro {
    InstalledMicro {
        locked: true,
        ..InstalledMicro::new(
            MicroId::local(ID),
            Sidecar::of::<Drawers>(manifest()),
            move |id, resources, bindings| {
                let kept = Rc::new(Kept {
                    routes: Routes::default(),
                    state: watch::channel(State::default()).0,
                    initial_invite: RefCell::new(host.initial_invite.clone()),
                });
                let host = host.clone();
                let operator = operator.clone();
                factory(resources, id, manifest(), bindings, move |context| {
                    let session = Session::new(
                        operator.clone(),
                        Arc::clone(&host.spawn),
                        Arc::clone(&host.sleep),
                    );
                    let kept = Rc::clone(&kept);
                    let invite_base_url = host.invite_base_url.clone();
                    let copy_text = host.copy_text.clone();
                    async move { activate(&context, session, kept, invite_base_url, copy_text) }
                })
            },
        )
    }
}

fn activate(
    context: &Context,
    session: Session,
    kept: Rc<Kept>,
    invite_base_url: Option<String>,
    copy_text: Option<CopyText>,
) -> Result<(), clay_mdk::Error> {
    let required = |binding: &str| {
        context
            .require(binding)
            .unwrap_or_else(|| panic!("a required binding {binding:?} is always resolved"))
            .clone()
    };
    kept.state.send_modify(|state| *state = state.restarted());
    let (effects, asked) = mpsc::unbounded_channel();
    let browser = Browser(Rc::new(Inner {
        kept,
        session,
        invite_base_url,
        copy_text,
        effects,
        navigate: required(micro_shell_manifest::NAVIGATE),
        open_sheet: required(micro_shell_manifest::OPEN_SHEET),
        navigation_rack: required(micro_shell_manifest::NAVIGATION_RACK),
        visit: RefCell::default(),
        drawers_watch: RefCell::default(),
        members_watch: RefCell::default(),
        invites_watch: RefCell::default(),
        views: Cell::new(0),
    }));
    context.spawn(browser.clone().work(asked));
    context.publish::<ListView>({
        let browser = browser.clone();
        move || view::list(browser.clone())
    })?;
    context.publish::<PageView>({
        let browser = browser.clone();
        move || view::page(browser.clone())
    })?;
    context.publish::<ContextView>({
        let browser = browser.clone();
        move || view::context(browser.clone())
    })?;
    context.publish::<JoinView>({
        let browser = browser.clone();
        move || people::join_sheet(browser.clone())
    })?;
    context.publish::<RequestsView>(move || people::requests_sheet(browser.clone()))?;
    Ok(())
}

/// The running browser, shared by its views. Two are equal when they are one activation.
#[derive(Clone)]
pub(super) struct Browser(Rc<Inner>);

struct Inner {
    kept: Rc<Kept>,
    session: Session,
    invite_base_url: Option<String>,
    copy_text: Option<CopyText>,
    /// To [`Browser::work`]. A view's handler runs outside any task, so it hands its effects over
    /// instead of starting them.
    effects: mpsc::UnboundedSender<Effect>,
    navigate: Capability,
    open_sheet: Capability,
    navigation_rack: Capability,
    /// Ends the task that has the open visit. The task owns the visit, so ending it closes the
    /// visit's feed at once instead of when its next page arrives.
    visit: RefCell<Option<AbortHandle>>,
    /// Ends the task following the host-side drawer listing feed.
    drawers_watch: RefCell<Option<AbortHandle>>,
    /// Ends the task following the open drawer's member roster feed.
    members_watch: RefCell<Option<AbortHandle>>,
    /// Ends per-drawer tasks following host-side invite feeds (owned drawers + open drawer).
    invites_watch: RefCell<BTreeMap<DrawerId, AbortHandle>>,
    /// The mounted lists and pages. A change of width mounts them anew beside the ones they replace.
    views: Cell<usize>,
}

impl PartialEq for Browser {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

impl Browser {
    pub fn state(&self) -> State {
        self.0.kept.state.borrow().clone()
    }

    pub fn changes(&self) -> watch::Receiver<State> {
        self.0.kept.state.subscribe()
    }

    pub fn navigation_rack(&self) -> &Capability {
        &self.0.navigation_rack
    }

    pub fn token(&self, destination: &Destination) -> String {
        self.0.kept.routes.token(destination)
    }

    pub fn new_note(&self, drawer: &DrawerRef) -> String {
        self.0.kept.routes.new_note(drawer)
    }

    /// What the row the shell has open stands for.
    pub fn resolve(&self, row: Option<&str>) -> Opened {
        match row {
            None => Opened::Nothing,
            Some(token) => self
                .0
                .kept
                .routes
                .resolve(token)
                .map_or(Opened::Unknown, Opened::At),
        }
    }

    /// A list or page is on screen. While none is, no drawer is followed.
    pub fn mounted(&self) {
        let was_off = self.0.views.get() == 0;
        self.0.views.set(self.0.views.get() + 1);
        if was_off {
            if let Some(link) = self.0.kept.initial_invite.borrow_mut().take() {
                self.dispatch(Event::OpenInitialInvite(link));
            }
        }
    }

    pub fn unmounted(&self) {
        self.0.views.set(self.0.views.get() - 1);
        if self.0.views.get() == 0 {
            self.stop_all_watches();
            self.dispatch(Event::Left);
        }
    }

    pub fn show_place(&self, destination: Destination) {
        drop(self.0.effects.send(Effect::Show(destination)));
    }

    fn stop_all_watches(&self) {
        if let Some(handle) = self.0.visit.take() {
            handle.abort();
        }
        if let Some(handle) = self.0.drawers_watch.take() {
            handle.abort();
        }
        if let Some(handle) = self.0.members_watch.take() {
            handle.abort();
        }
        for (_, handle) in std::mem::take(&mut *self.0.invites_watch.borrow_mut()) {
            handle.abort();
        }
    }

    pub fn dispatch(&self, event: Event) {
        let (next, effects) = self.0.kept.state.borrow().next(event);
        for effect in effects {
            if let Effect::Settle { from, to } = effect {
                // Before the state is seen: a view that finds the note open looks its place up.
                self.0.kept.routes.settle(&from, to);
                continue;
            }
            // The receiver goes with the activation, and a view of it can still be unmounting then.
            // There is no node to ask any more, and the state is started over with the next one.
            drop(self.0.effects.send(effect));
        }
        self.0.kept.state.send_if_modified(|state| {
            let changed = *state != next;
            *state = next;
            changed
        });
    }

    /// Carries out the effects for as long as the activation lives, each beside the others.
    async fn work(self, mut effects: mpsc::UnboundedReceiver<Effect>) {
        let mut running = FuturesUnordered::<LocalBoxFuture<'static, ()>>::new();
        loop {
            tokio::select! {
                effect = effects.recv() => {
                    self.run(effect.expect("this task holds a sender"), &mut running);
                }
                Some(()) = running.next() => {}
            }
        }
    }

    fn run(&self, effect: Effect, running: &mut FuturesUnordered<LocalBoxFuture<'static, ()>>) {
        match effect {
            Effect::ListDrawers { generation } => {
                running.push(self.watch_drawers(generation));
            }
            Effect::Visit { generation, drawer } => {
                running.push(self.visit(generation, drawer.clone()));
                running.push(self.watch_members(drawer));
            }
            Effect::Leave => {
                if let Some(visit) = self.0.visit.take() {
                    visit.abort();
                }
                if let Some(members) = self.0.members_watch.take() {
                    members.abort();
                }
            }
            Effect::Read { generation, at } => running.push(self.answer(|browser| async move {
                let result = browser.read(&at).await.map(Rc::new);
                Event::Read { generation, result }
            })),
            Effect::CreateDrawer => running.push(self.answer(|browser| async move {
                Event::DrawerCreated(browser.0.session.create_drawer().await)
            })),
            Effect::Show(destination) => running.push(self.ask_shell(
                self.0.navigate.clone(),
                NavigateRequest {
                    panel: ID.to_owned(),
                    row: Some(self.token(&destination)),
                },
            )),
            Effect::ShowList => running.push(self.ask_shell(
                self.0.navigate.clone(),
                NavigateRequest {
                    panel: ID.to_owned(),
                    row: None,
                },
            )),
            Effect::Save {
                draft,
                drawer,
                doc,
                key,
                value,
                base,
            } => running.push(self.answer(|browser| async move {
                let result = browser.save(&draft, &drawer, doc, &key, value, base).await;
                Event::Saved(draft, result)
            })),
            Effect::ShowContext => running.push(self.ask_shell(
                self.0.open_sheet.clone(),
                OpenSheetRequest {
                    panel: CONTEXT_PANEL.to_owned(),
                },
            )),
            Effect::ShowJoin => running.push(self.ask_shell(
                self.0.open_sheet.clone(),
                OpenSheetRequest {
                    panel: JOIN_PANEL.to_owned(),
                },
            )),
            Effect::ShowRequests => running.push(self.ask_shell(
                self.0.open_sheet.clone(),
                OpenSheetRequest {
                    panel: REQUESTS_PANEL.to_owned(),
                },
            )),
            Effect::WatchInvites(drawers) => self.reconcile_invite_watches(drawers, running),
            Effect::IssueInvite {
                drawer,
                grant_role,
                title,
                summary,
            } => running.push(self.answer(|browser| async move {
                let base_url = browser.0.invite_base_url.clone();
                let result = browser
                    .0
                    .session
                    .issue_invite(&drawer, grant_role, title, summary, base_url)
                    .await;
                Event::InviteCreated(result)
            })),
            Effect::CopyText(text) => {
                if let Some(copy) = &self.0.copy_text {
                    (copy)(&text);
                }
            }
            Effect::ManageInvite { drawer, action } => {
                running.push(self.answer(|browser| async move {
                    let result = browser.0.session.manage_invite(&drawer, action).await;
                    Event::InviteManaged(result)
                }));
            }
            Effect::RemoveMember {
                drawer,
                who,
                standing,
            } => running.push(self.answer(|browser| async move {
                let result = browser
                    .0
                    .session
                    .remove_member(&drawer, who, standing)
                    .await;
                Event::MemberRemoved(result)
            })),
            Effect::DismissDrawer(drawer) => running.push(self.answer(|browser| async move {
                let result = browser.0.session.dismiss_drawer(drawer).await;
                Event::DrawerDismissed(drawer, result)
            })),
            Effect::OpenInvite { generation, link } => {
                running.push(self.answer(|browser| async move {
                    let result = browser.0.session.open_invite(link).await.map(Box::new);
                    Event::InviteOpened { generation, result }
                }));
            }
            Effect::SubmitInviteBid { link, display_name } => {
                running.push(self.answer(|browser| async move {
                    let result = browser
                        .0
                        .session
                        .submit_invite_bid(link, display_name)
                        .await;
                    Event::JoinBidSubmitted(result)
                }));
            }
            Effect::Settle { .. } => unreachable!("a place settles as the event is taken"),
        }
    }

    fn watch_drawers(&self, generation: u64) -> LocalBoxFuture<'static, ()> {
        let browser = self.clone();
        let had_watch = self.0.drawers_watch.borrow().is_some();
        let (task, handle) = futures::future::abortable(async move {
            if had_watch {
                // Wake any already-running host feed so a fresh listing generation observes recent
                // changes immediately without waiting for the next background tick.
                browser.0.session.invalidate_drawers();
            }
            loop {
                let mut rows = match browser.0.session.drawers_feed().await {
                    Ok(rows) => rows,
                    Err(error) => {
                        browser.dispatch(Event::DrawersListed {
                            generation,
                            result: Err(error),
                        });
                        return;
                    }
                };
                loop {
                    browser.dispatch(Event::DrawersListed {
                        generation,
                        result: Ok(rows.rows()),
                    });
                    match rows.follow().await {
                        Ok(()) => {}
                        Err(BrowseError::Reset) => break,
                        Err(error) => {
                            browser.dispatch(Event::DrawersListed {
                                generation,
                                result: Err(error),
                            });
                            return;
                        }
                    }
                }
            }
        });
        if let Some(before) = self.0.drawers_watch.replace(Some(handle)) {
            before.abort();
        }
        Box::pin(async move {
            let _aborted = task.await;
        })
    }

    fn watch_members(&self, drawer: DrawerRef) -> LocalBoxFuture<'static, ()> {
        let browser = self.clone();
        let drawer_id = drawer.drawer;
        let (task, handle) = futures::future::abortable(async move {
            loop {
                let mut rows = match browser.0.session.members_feed(&drawer).await {
                    Ok(rows) => rows,
                    Err(error) => {
                        browser.dispatch(Event::MembersUpdated {
                            drawer: drawer_id,
                            result: Err(error),
                        });
                        return;
                    }
                };
                loop {
                    browser.dispatch(Event::MembersUpdated {
                        drawer: drawer_id,
                        result: Ok(rows.rows()),
                    });
                    match rows.follow().await {
                        Ok(()) => {}
                        Err(BrowseError::Reset) => break,
                        Err(error) => {
                            browser.dispatch(Event::MembersUpdated {
                                drawer: drawer_id,
                                result: Err(error),
                            });
                            return;
                        }
                    }
                }
            }
        });
        if let Some(before) = self.0.members_watch.replace(Some(handle)) {
            before.abort();
        }
        Box::pin(async move {
            let _aborted = task.await;
        })
    }

    fn reconcile_invite_watches(
        &self,
        drawers: Vec<DrawerRef>,
        running: &mut FuturesUnordered<LocalBoxFuture<'static, ()>>,
    ) {
        let keep: std::collections::BTreeSet<DrawerId> =
            drawers.iter().map(|drawer| drawer.drawer).collect();
        {
            let mut active = self.0.invites_watch.borrow_mut();
            let drop_ids: Vec<DrawerId> = active
                .keys()
                .copied()
                .filter(|id| !keep.contains(id))
                .collect();
            for id in drop_ids {
                if let Some(handle) = active.remove(&id) {
                    handle.abort();
                }
            }
        }
        for drawer in drawers {
            if self.0.invites_watch.borrow().contains_key(&drawer.drawer) {
                continue;
            }
            let browser = self.clone();
            let drawer_id = drawer.drawer;
            let (task, handle) = futures::future::abortable(async move {
                loop {
                    let mut rows = match browser.0.session.invites_feed(&drawer).await {
                        Ok(rows) => rows,
                        Err(error) => {
                            browser.dispatch(Event::InvitesUpdated {
                                drawer: drawer_id,
                                result: Err(error),
                            });
                            return;
                        }
                    };
                    loop {
                        browser.dispatch(Event::InvitesUpdated {
                            drawer: drawer_id,
                            result: Ok(rows.rows()),
                        });
                        match rows.follow().await {
                            Ok(()) => {}
                            Err(BrowseError::Reset) => break,
                            Err(error) => {
                                browser.dispatch(Event::InvitesUpdated {
                                    drawer: drawer_id,
                                    result: Err(error),
                                });
                                return;
                            }
                        }
                    }
                }
            });
            self.0.invites_watch.borrow_mut().insert(drawer_id, handle);
            running.push(Box::pin(async move {
                let _aborted = task.await;
            }));
        }
    }

    /// Runs `ask` and takes its answer as an event.
    fn answer<Fut: std::future::Future<Output = Event> + 'static>(
        &self,
        ask: impl FnOnce(Self) -> Fut,
    ) -> LocalBoxFuture<'static, ()> {
        let asked = ask(self.clone());
        let browser = self.clone();
        Box::pin(async move { browser.dispatch(asked.await) })
    }

    /// Asks the shell to move. It refuses only a panel that is not installed, and both are this
    /// micro's own rows.
    fn ask_shell(
        &self,
        call: Capability,
        request: impl serde::Serialize + 'static,
    ) -> LocalBoxFuture<'static, ()> {
        Box::pin(async move {
            call.call::<_, ()>(&request)
                .await
                .expect("the shell opens the browser's own panels");
        })
    }

    fn visit(&self, generation: u64, drawer: DrawerRef) -> LocalBoxFuture<'static, ()> {
        let browser = self.clone();
        let (task, handle) = futures::future::abortable(async move {
            let error = browser.follow(generation, &drawer).await;
            browser.dispatch(Event::VisitEnded { generation, error });
        });
        if let Some(before) = self.0.visit.replace(Some(handle)) {
            before.abort();
        }
        Box::pin(async move {
            // An aborted visit was replaced or left, and has nothing left to say.
            let _aborted = task.await;
        })
    }

    /// Opens `drawer` and tells of its notes for as long as they can be followed.
    async fn follow(&self, generation: u64, drawer: &DrawerRef) -> BrowseError {
        let visit = match self.0.session.visit(drawer).await {
            Ok(visit) => visit,
            Err(error) => return error,
        };
        let query = Query::notes();
        loop {
            let mut board = match visit.notes(&query).await {
                Ok(board) => board,
                Err(error) => return error,
            };
            loop {
                self.dispatch(Event::Board {
                    generation,
                    board: snapshot(&board),
                });
                match board.follow().await {
                    Ok(()) => {}
                    // The board fell behind its feed; the drawer is replayed into a new one.
                    Err(BrowseError::Reset) => break,
                    Err(error) => return error,
                }
            }
        }
    }

    async fn read(&self, at: &Destination) -> Result<DocumentRead, BrowseError> {
        let (drawer, doc, key, heads) = match at {
            Destination::Document { drawer, doc } => (drawer, doc, None, None),
            Destination::Datum {
                drawer,
                doc,
                key,
                pin,
            } => (drawer, doc, Some(key), pin.as_ref()),
            Destination::Drawer(_) | Destination::NewNote { .. } => {
                unreachable!("only a document and a datum are read")
            }
        };
        let heads = heads.map_or(At::Current, |heads| At::Heads(heads.clone()));
        self.0.session.document(drawer, doc, key, heads).await
    }

    async fn save(
        &self,
        draft: &DraftId,
        drawer: &DrawerRef,
        doc: Option<DocId>,
        key: &DatumKey,
        value: Value,
        base: DatumVersion,
    ) -> Result<(), BrowseError> {
        let doc = match doc {
            Some(doc) => doc,
            None => {
                let doc = self.0.session.put_document(drawer).await?;
                // Before the write, so that a write that fails leaves the draft knowing where it
                // goes.
                self.dispatch(Event::DocumentMade(draft.clone(), doc.clone()));
                doc
            }
        };
        self.0
            .session
            .write_note(drawer, &doc, key, value, base)
            .await
    }
}

fn snapshot(board: &BoardRows) -> Board {
    Board {
        rows: board
            .rows()
            .map(|((doc, key), row)| NoteRow {
                doc: doc.clone(),
                key: key.clone(),
                version: row.version.clone(),
            })
            .collect(),
        coverage: board.coverage(),
    }
}
