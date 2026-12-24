//! Trusted composition adapter for the shell. Neither a panel registration nor a
//! fragment participates in selecting the navigation document.
mod editor;
mod library;

use super::BrowseError;
use super::Session;
use super::document::fresh_command;
use super::profile::ProfileDraft;
use super::profile::ProfileRef;
use super::profile::bootstrap::Bootstrap;
use super::profile::bootstrap::Selection;
use crate::CompositionRuntime;
use big_cabinet_core::DatumKey;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::Standing;
use clay_mdk::Row;
use daytxt_views::location::Location;
use dioxus::prelude::*;
use futures::StreamExt;
use micro_shell::locations::AppliedTheme;
use micro_shell::locations::Locations;
use micro_shell::locations::Resolver;
use micro_shell::locations::Shortcut;
use micro_shell::locations::Target;
use micro_shell_manifest::Panel;
use std::rc::Rc;

type Entries = Rc<[(DatumKey, String, Option<String>)]>;

#[derive(Clone, Default)]
struct State {
    selection: Option<Selection>,
    loaded: bool,
    entries: Option<Entries>,
    conflict: Option<Entries>,
    error: Option<String>,
    busy: bool,
    created_view: Option<String>,
}

fn entries(draft: &ProfileDraft) -> Entries {
    draft
        .entries()
        .map(|(key, entry)| {
            (
                key.clone(),
                entry.label.clone(),
                entry.location.fragment().ok(),
            )
        })
        .collect()
}

enum Action {
    Reload,
    Setup(DrawerRef),
    Resume,
    Select(ProfileRef),
    CreateView,
    Pin(String, String),
    Rename(DatumKey, String),
    Move(DatumKey, usize),
    Unpin(DatumKey),
}

/// One writer owns the read frontier, including while Home itself is unmounted.
struct Writer {
    session: Session,
    store: Bootstrap,
    state: Signal<State>,
    draft: Option<ProfileDraft>,
}

impl Writer {
    async fn reload(&mut self) -> Result<(), String> {
        self.draft = None;
        self.state.set(State {
            busy: true,
            ..State::default()
        });
        let selection = self.store.read().await?;
        self.state.write().selection = selection.clone();
        self.state.write().loaded = true;
        if let Some(Selection::Selected(selected)) = selection {
            let draft = self
                .session
                .read_profile(&selected)
                .await
                .map_err(|e| e.to_string())?;
            self.show(draft);
        }
        Ok(())
    }

    fn show(&mut self, draft: ProfileDraft) {
        self.state.write().entries = Some(entries(&draft));
        self.draft = Some(draft);
    }

    async fn act(&mut self, action: Action) -> Result<(), String> {
        let selection = self.state.peek().selection.clone();
        match action {
            Action::Reload => self.reload().await,
            Action::Setup(_) | Action::Resume | Action::Select(_) => {
                let selected = match action {
                    Action::Setup(drawer) => {
                        if self.store.read().await?.is_some() {
                            return self.reload().await;
                        }
                        let pending = Selection::pending(drawer);
                        self.store.write(&pending).await?;
                        self.state.write().selection = Some(pending.clone());
                        pending.create(&self.session).await?
                    }
                    Action::Resume => {
                        self.store
                            .read()
                            .await?
                            .ok_or("No pending setup.")?
                            .create(&self.session)
                            .await?
                    }
                    Action::Select(selected) => selected,
                    _ => unreachable!(),
                };
                let draft = self.store.select(&self.session, selected.clone()).await?;
                self.state.set(State {
                    selection: Some(Selection::Selected(selected)),
                    loaded: true,
                    busy: true,
                    ..State::default()
                });
                self.show(draft);
                Ok(())
            }
            edit => {
                let Some(Selection::Selected(selected)) = selection else {
                    return Err("Choose a profile first.".into());
                };
                let draft = self
                    .draft
                    .as_mut()
                    .ok_or("Reload the profile before editing.")?;
                let result = match edit {
                    Action::CreateView => {
                        let location = self
                            .session
                            .create_themes_view(&selected.drawer, &fresh_command("themes"))
                            .await
                            .map_err(|e| e.to_string())?;
                        // Keep the address even if the separate checked pin write loses a race.
                        self.state.write().created_view = Some(location.fragment().unwrap());
                        draft.pin("Themes".into(), location).map(|_| ())
                    }
                    Action::Pin(label, address) => {
                        let location =
                            Location::from_fragment(address.trim()).map_err(|e| e.to_string())?;
                        draft.pin(label, location).map(|_| ())
                    }
                    Action::Rename(key, name) => draft.rename(&key, name),
                    Action::Move(key, index) => draft.move_to(&key, index),
                    Action::Unpin(key) => draft.unpin(&key),
                    _ => unreachable!(),
                };
                result.map_err(|e| e.to_string())?;
                let saved = self.session.save_profile(draft).await;
                // The checked write returns a receipt, not a new draft. Keep the
                // last accepted projection mounted until its replacement is ready.
                let attempted = matches!(saved, Err(BrowseError::Conflict)).then(|| entries(draft));
                self.draft = None;
                match self.session.read_profile(&selected).await {
                    Ok(current) => self.show(current),
                    Err(error) => {
                        let mut state = self.state.write();
                        state.entries = None;
                        state.conflict = None;
                        return Err(error.to_string());
                    }
                }
                self.state.write().conflict = attempted;
                saved.map_err(|error| error.to_string())?;
                self.state.write().created_view = None;
                Ok(())
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Controls {
    state: Signal<State>,
    send: Callback<Action>,
}

struct Router {
    runtime: CompositionRuntime,
    state: Signal<State>,
}

pub(crate) fn use_locations(runtime: &CompositionRuntime) {
    let mut state = use_signal(|| State {
        busy: true,
        ..State::default()
    });
    let host = runtime.clone();
    let writer = use_coroutine(move |mut commands: UnboundedReceiver<Action>| {
        let session = host.navigation.clone();
        let store = host.bootstrap.clone();
        async move {
            let Some(session) = session else {
                return;
            };
            let mut writer = Writer {
                session,
                store,
                state,
                draft: None,
            };
            let mut next = Some(Action::Reload);
            while let Some(action) = next {
                let problem = writer.act(action).await.err();
                {
                    let mut view = state.write();
                    view.error = problem;
                    view.busy = false;
                }
                let selected = state.peek().selection.clone();
                next = if let Some(Selection::Selected(profile)) =
                    selected.filter(|_| writer.draft.is_some())
                {
                    tokio::select! {
                        action = commands.next() => action,
                        error = writer.session.access_loss(&profile.drawer) => {
                            writer.draft = None;
                            state.set(State {
                                loaded: true,
                                selection: Some(Selection::Selected(profile)),
                                error: Some(error.to_string()),
                                ..State::default()
                            });
                            commands.next().await
                        }
                    }
                } else {
                    commands.next().await
                };
            }
        }
    });
    let send = use_callback(move |action| {
        if state.peek().busy {
            return;
        }
        state.write().busy = true;
        writer.send(action);
    });
    use_context_provider(|| Controls { state, send });
    use_hook(|| {
        if runtime.navigation.is_some() {
            provide_context(Locations(Rc::new(Router {
                runtime: runtime.clone(),
                state,
            })));
        }
    });
}

impl Resolver for Router {
    fn entries(&self) -> Option<Vec<Shortcut>> {
        self.state.read().entries.as_ref().map(|rows| {
            rows.iter()
                .map(|(key, label, address)| Shortcut {
                    key: key.to_string(),
                    label: label.clone(),
                    address: address.clone(),
                })
                .collect()
        })
    }

    fn editor(&self) -> Element {
        rsx! { editor::Editor {} }
    }

    fn resolve(
        &self,
        address: &str,
        panels: &[Row<String, Panel>],
        theme: AppliedTheme,
    ) -> Result<Target, String> {
        match Location::from_fragment(address).map_err(|e| e.to_string())? {
            Location::Tool(tool) => {
                let key = self.runtime.tools.resolve(&tool.contract, panels)?;
                let id = self
                    .runtime
                    .tools
                    .provider(&tool.contract)
                    .expect("resolution verified a provider");
                if !self.runtime.is_enabled(&id) {
                    return Err("This tool is disabled. Enable it in Settings.".into());
                }
                Ok(Target::Panel(key))
            }
            Location::View(view) => {
                let drawer = view
                    .through
                    .as_ref()
                    .ok_or("Choose an explicit drawer for this view.")?
                    .drawer_ref();
                // Neither profile selection nor a pin authorizes a query. A keyed
                // fragment gives each address its own consent and resource lifetime;
                // Dioxus reuses a component in a fixed slot even if its key changes.
                Ok(Target::Page {
                    title: "Themes".into(),
                    body: rsx! {
                        for address in [address] {
                            library::Library { key: "{address}", address: address.to_owned(), drawer: drawer.clone(), theme: theme.clone() }
                        }
                    },
                })
            }
            _ => Err("No viewer for this location is available on this device.".into()),
        }
    }
}
