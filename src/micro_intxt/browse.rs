//! The panel's forge browser: the open changes of a repository on a forge, and one change opened
//! from them. Everything it shows came from the forge service's typed reads; nothing here is
//! recorded, so browsing leaves no intxt behind.
//!
//! The workflow is [`State`] and its pure transition ([`crate::state`]); this module draws a
//! state and runs the requests a transition asks for.
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::Chip;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Status;
use clay_mdk::ClientError;
#[cfg(target_os = "wasi")]
use clay_mdk::Context;
use clay_mdk::method_core::Unary;
use dioxus::prelude::*;

use crate::protocol::ForgeReadError;
use crate::protocol::GetPullRequest;
use crate::protocol::ListPullRequests;
use crate::protocol::ListState;
use crate::protocol::PageRequest;
use crate::protocol::PullRequest;
use crate::protocol::PullRequestSummary;
use crate::protocol::PullState;
use crate::state::Effect;
use crate::state::Event;
use crate::state::LIST_PAGE;
use crate::state::Notice;
use crate::state::Open;
use crate::state::State;

/// A text field. The kit has none, so this is the look the Lab's experiments give theirs.
const FIELD: &str = "w-full rounded-md border border-border bg-surface px-3 py-2 text-foreground focus-visible:outline";

/// What a request is sent through. Only a guest has a transport to the node, its `wasi:http`
/// to `dispatch.local`. The in-process MDK has none yet, so there is nothing to hold there and
/// every request answers [`Notice::NO_TRANSPORT`] unsent.
#[derive(Clone)]
struct Node {
    #[cfg(target_os = "wasi")]
    context: Context,
}

impl From<ClientError<ForgeReadError>> for Notice {
    fn from(error: ClientError<ForgeReadError>) -> Self {
        Self::of(error)
    }
}

/// The forge browser. `on_sessions` switches back to the shared sessions; `initially` is the state
/// it starts in: nothing, except under test.
#[component]
pub(crate) fn Browse(
    #[props(default = State::initial())] initially: State,
    #[props(default)] on_sessions: EventHandler<()>,
) -> Element {
    let node = Node {
        #[cfg(target_os = "wasi")]
        context: use_context::<Context>(),
    };
    let state = use_signal(|| initially);
    let send = use_callback(move |event| dispatch(state, &node, event));
    // The first listing, asked for once the panel is up and not from inside its render. A panel
    // that starts with a listing has nothing to ask for.
    use_hook(|| {
        if state.peek().listing.is_none() {
            spawn(async move { send.call(Event::Refresh) });
        }
    });
    // With a change open, the bar's action reads that change again (someone may have pushed);
    // without one it lists the repository the field holds.
    let refresh = use_callback(move |()| {
        let open = state.peek().open.as_ref().map(|open| open.number);
        send.call(match open {
            Some(number) => Event::Open(number),
            None => Event::Refresh,
        });
    });

    let state = state();
    let busy = state.busy();
    let (title, refresh_label, body) = match &state.open {
        None => (
            "Intxt".to_owned(),
            "Refresh changes",
            list_page(&state, send),
        ),
        Some(open) => (
            format!("Change #{}", open.number),
            "Refresh this change",
            change_page(open),
        ),
    };
    rsx! {
        PanelPage { app_bar: rsx! {
            AppBar { title,
                leading: state.open.is_some().then(|| rsx! {
                    Button {
                        variant: ButtonVariant::Ghost,
                        label: "Back to the open changes",
                        onclick: move |()| send.call(Event::Back),
                        "Back"
                    }
                }),
                trailing: rsx! {
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Show sessions",
                        onclick: move |()| on_sessions.call(()),
                        "Sessions"
                    }
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: refresh_label,
                        disabled: busy,
                        onclick: refresh,
                        "Refresh"
                    }
                },
            }
        },
            div { class: "flex flex-col gap-4 p-4",
                if let Some(notice) = state.notice {
                    {alert(notice)}
                }
                {body}
            }
        }
    }
}

/// The one place the panel's state is written: `event` moves the state, and each request the
/// move asks for runs as a task of the panel whose answer comes back through here. Closing the
/// panel drops the tasks with it.
fn dispatch(mut state: Signal<State>, node: &Node, event: Event) {
    let (after, effects) = state.peek().clone().next(event);
    if after != *state.peek() {
        state.set(after);
    }
    for effect in effects {
        let node = node.clone();
        spawn(async move {
            let event = run(&node, effect).await;
            dispatch(state, &node, event);
        });
    }
}

/// One method as this micro, or [`Notice::NO_TRANSPORT`] where there is no transport.
async fn call<M>(node: &Node, request: M) -> Result<M::Output, Notice>
where
    M: Unary,
    Notice: From<ClientError<M::Error>>,
{
    #[cfg(target_os = "wasi")]
    {
        node.context.call(request).await.map_err(Notice::from)
    }
    #[cfg(not(target_os = "wasi"))]
    {
        drop((node, request));
        Err(Notice::NO_TRANSPORT)
    }
}

/// Asks the node for what `effect` names and returns the event that carries the answer.
async fn run(node: &Node, effect: Effect) -> Event {
    match effect {
        Effect::List { visit, repo } => Event::Listed {
            visit,
            repo: repo.path.clone(),
            page: call(
                node,
                ListPullRequests {
                    repo,
                    state: Some(ListState::Open),
                    page: Some(PageRequest::first(LIST_PAGE)),
                },
            )
            .await,
        },
        Effect::Read {
            visit,
            repo,
            number,
        } => Event::Read {
            visit,
            number,
            // The service's own first page of commits and files: what the forge serves by
            // default, which keeps a large change from arriving whole.
            change: Box::new(
                call(
                    node,
                    GetPullRequest {
                        repo,
                        number,
                        head: None,
                        commits: PageRequest::default(),
                        files: PageRequest::default(),
                    },
                )
                .await,
            ),
        },
    }
}

fn alert(notice: Notice) -> Element {
    rsx! {
        Alert { status: notice.status, title: notice.title, "{notice.message}" }
    }
}

/// The open changes of the repository the field names, as last answered.
fn list_page(state: &State, send: Callback<Event>) -> Element {
    let busy = state.busy();
    let listed = state.listed.as_deref().unwrap_or("the repository");
    rsx! {
        Card { CardContent {
            h3 { "Repository" }
            // Not bound to the state: the field keeps what someone typed, and the state mirrors
            // it. A refresh is what asks for the repository the field holds.
            input {
                class: FIELD,
                r#type: "text",
                "aria-label": "Repository",
                placeholder: "owner/name",
                autocomplete: "off",
                spellcheck: "false",
                oninput: move |event| send.call(Event::Repo(event.value())),
            }
        } }
        match &state.listing {
            None => rsx! { p { role: "status", "Reading the open changes of {listed}…" } },
            Some(Err(notice)) => alert(*notice),
            Some(Ok(items)) if items.is_empty() => rsx! {
                p { role: "status", "No open changes in {listed}." }
            },
            Some(Ok(items)) => rsx! {
                ul { class: "flex flex-col gap-2 list-none", "part": "intxt-changes",
                    "aria-label": "Open changes of {listed}",
                    for row in items {
                        li { key: "{row.number}", "part": "intxt-change",
                            {change_row(row, busy, send)}
                        }
                    }
                }
            },
        }
    }
}

/// One row of the listing: what the forge says about a change without reading it.
fn change_row(row: &PullRequestSummary, busy: bool, send: Callback<Event>) -> Element {
    let number = row.number;
    rsx! {
        Card { CardContent {
            h3 { "{row.title}" }
            div { class: "flex flex-wrap items-center gap-2",
                Chip { label: "#{number}" }
                Chip { label: row.state.label().to_owned(), status: state_status(row.state) }
                if row.draft {
                    Chip { label: "Draft", status: Status::Warning }
                }
            }
            if let Some(author) = &row.author {
                p { "Opened by {author}" }
            }
            p { class: "break-all", "{row.head.name} into {row.base.name}" }
            Button {
                variant: ButtonVariant::Secondary,
                label: "Open change {number}",
                disabled: busy,
                onclick: move |()| send.call(Event::Open(number)),
                "Open"
            }
        } }
    }
}

/// The change opened from the listing, once the node has read it.
fn change_page(open: &Open) -> Element {
    let number = open.number;
    match &open.read {
        None => rsx! { p { role: "status", "Reading change #{number}…" } },
        Some(Err(notice)) => alert(*notice),
        Some(Ok(change)) => {
            let pull = &change.pull_request;
            let commits = page_count(
                change.commits.items.len(),
                change.commits.cursor.is_some(),
                "commit",
            );
            let files = page_count(
                change.files.items.len(),
                change.files.cursor.is_some(),
                "file",
            );
            rsx! {
                div { class: "flex flex-col gap-4",
                    h3 { "{pull.title}" }
                    div { class: "flex flex-wrap items-center gap-2",
                        Chip { label: "#{number}" }
                        Chip { label: pull.state.label().to_owned(), status: state_status(pull.state) }
                        if pull.draft {
                            Chip { label: "Draft", status: Status::Warning }
                        }
                    }
                    if let Some(author) = &pull.author {
                        p { "Opened by {author}" }
                    }
                    p { class: "break-all", "{branch(&pull.head.name, &pull.head.sha)} into {branch(&pull.base.name, &pull.base.sha)}" }
                    p { "{commits} · {files}" }
                    for warning in &pull.warnings {
                        Alert { status: Status::Warning, "{warning}" }
                    }
                    if let Some(body) = pull.body.as_deref().filter(|body| !body.trim().is_empty()) {
                        p { class: "whitespace-pre-wrap break-words", "{body}" }
                    }
                    {checks(pull)}
                }
            }
        }
    }
}

/// What the forge's checks say, when it says anything.
fn checks(pull: &PullRequest) -> Element {
    let Some(checks) = &pull.checks else {
        return rsx! {};
    };
    let failed = match (checks.failed, checks.total) {
        (Some(failed), Some(total)) => format!(" ({failed} of {total} failed)"),
        (Some(failed), None) => format!(" ({failed} failed)"),
        (None, Some(total)) => format!(" ({total} run)"),
        (None, None) => String::new(),
    };
    rsx! {
        p { "Checks: {checks.state.label()}{failed}" }
    }
}

/// A branch as the panel names it: its ref and the first seven characters of its revision.
fn branch(name: &str, sha: &str) -> String {
    format!("{name} ({})", sha.get(..7).unwrap_or(sha))
}

/// How many items a page holds, and whether the forge has more: `1 commit`, `30+ commits`.
fn page_count(held: usize, more: bool, noun: &str) -> String {
    // `1+ file` would be wrong: more than one may follow, so the plural is the honest noun.
    let plural = if held == 1 && !more { "" } else { "s" };
    if more {
        format!("{held}+ {noun}{plural}")
    } else {
        format!("{held} {noun}{plural}")
    }
}

fn state_status(state: PullState) -> Option<Status> {
    match state {
        PullState::Open => Some(Status::Success),
        PullState::Merged => Some(Status::Info),
        PullState::Closed | PullState::Unknown => None,
    }
}

#[cfg(all(test, not(target_os = "wasi")))]
#[path = "browse_tests.rs"]
mod tests;
