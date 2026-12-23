//! The Lab's drawer experiment: create a Keyline drawer or join one through an invite link,
//! invite and admit other people, keep shared notes in it, and remove a member.
//!
//! Everything goes to the node as this micro's own calls to `dispatch.local`, which the host
//! binds to the handles the operator's grants give the Lab. The micro holds no capability and
//! names none; what it has not been granted answers as missing authority and is shown as that.
//!
//! The workflow is [`State`] and its pure transition (`state`); this module draws a state and
//! runs the requests a transition asks for.
mod state;
#[cfg(all(test, not(target_os = "wasi")))]
mod tests;
mod wire;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteAdmissionStatus;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::InviteNoticeTier;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::PanelPage;
use clay_mdk::ClientError;
#[cfg(target_os = "wasi")]
use clay_mdk::Context;
use clay_mdk::method_core::Unary;
use dioxus::prelude::*;
use state::Effect;
use state::Event;
use state::Note;
use state::Notice;
use state::Open;
use state::State;

/// How long the node may hold a poll that has nothing to say. The node caps it; a poll that
/// comes back empty is sent again from the same cursor.
const POLL_HOLD_MS: u32 = 10_000;

/// A text field. The kit has none, so this is the look the Lab's other experiments give theirs.
const FIELD: &str = "w-full rounded-md border border-border bg-surface px-3 py-2 text-foreground focus-visible:outline";

/// What a request is sent through. Only a guest has a transport to the node, its `wasi:http`
/// to `dispatch.local`. The in-process MDK has none yet, so there is nothing to hold there and
/// every request answers [`Notice::NO_TRANSPORT`] unsent.
#[derive(Clone)]
struct Node {
    #[cfg(target_os = "wasi")]
    context: Context,
}

/// The experiment's panel. `initially` is the state it starts in: nothing, except under test.
#[component]
pub(super) fn Drawers(close: Callback<()>, #[props(default)] initially: State) -> Element {
    let node = Node {
        #[cfg(target_os = "wasi")]
        context: use_context::<Context>(),
    };
    let state = use_signal(|| initially);
    let send = use_callback(move |event| dispatch(state, &node, event));
    // The first listing, asked for once the panel is up and not from inside its render. A
    // panel that starts with a listing has nothing to ask for.
    use_hook(|| {
        if state.peek().listing.is_none() {
            spawn(async move { send.call(Event::Refresh) });
        }
    });
    let back = use_callback(move |()| {
        let in_drawer = state.peek().open.is_some();
        if in_drawer {
            send.call(Event::Close);
        } else {
            close.call(());
        }
    });

    let state = state();
    let (title, body) = match &state.open {
        None => ("Drawers", list_page(&state, send)),
        Some(open) => ("Drawer", drawer_page(&state, open, send)),
    };
    rsx! {
        PanelPage { app_bar: rsx! {
            AppBar {
                title,
                leading: rsx! { Button { variant: ButtonVariant::Ghost, onclick: back, "Back" } },
                trailing: rsx! {
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Refresh drawers",
                        disabled: state.listing_out,
                        onclick: move |()| send.call(Event::Refresh),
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

/// The one place the experiment's state is written: `event` moves the state, and each request
/// the move asks for runs as a task of the panel whose answer comes back through here. Closing
/// the panel drops the tasks with it.
fn dispatch(mut state: Signal<State>, node: &Node, event: Event) {
    let before = state.peek().clone();
    let (after, effects) = before.next(event);
    if after != before {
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
        let _ = (node, request);
        Err(Notice::NO_TRANSPORT)
    }
}

/// Names one allocation. Each press is an allocation of its own, so it gets a command of its own.
fn fresh_command() -> CommandId {
    CommandId::try_from(format!("lab-{}", Uuid7::new())).expect("a short label is a command id")
}

/// Asks the node for what `effect` names and returns the event that carries the answer.
async fn run(node: &Node, effect: Effect) -> Event {
    match effect {
        Effect::List => Event::Listed(
            call(node, ListDrawers { capability: None })
                .await
                .map(|listed| listed.drawers),
        ),
        Effect::Create => Event::Acted(
            call(
                node,
                CreateDrawer {
                    command: fresh_command(),
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map(|_| Notice::CREATED),
        ),
        Effect::CheckInvite(invite_link) => Event::InviteChecked(
            call(
                node,
                OpenInvite {
                    capability: None,
                    invite_link,
                },
            )
            .await
            .map(|_| ()),
        ),
        Effect::AskToJoin { link, name } => Event::Acted(
            call(
                node,
                SubmitInviteBid {
                    capability: None,
                    invite_link: link,
                    display_name: name,
                    identity: None,
                },
            )
            .await
            .map(|_| Notice::ASKED),
        ),
        Effect::Dismiss(drawer) => Event::Acted(
            call(node, wire::DismissDrawer { drawer })
                .await
                .map(|()| Notice::DISMISSED),
        ),
        Effect::ListInvites { visit, drawer } => Event::Invites {
            visit,
            invites: call(
                node,
                ListInvites {
                    capability: None,
                    drawer,
                },
            )
            .await
            .map(|listed| listed.invites),
        },
        Effect::Issue { .. } | Effect::Admit { .. } | Effect::Revoke { .. } => {
            manage(node, effect).await
        }
        Effect::NewNote(_) | Effect::Poll { .. } | Effect::Read { .. } | Effect::Write { .. } => {
            notes(node, effect).await
        }
    }
}

/// The owner's requests: an invite to hand over, an admission, a removal.
async fn manage(node: &Node, effect: Effect) -> Event {
    match effect {
        Effect::Issue { visit, drawer } => Event::Issued {
            visit,
            link: call(
                node,
                IssueInvite {
                    capability: None,
                    drawer,
                    // Shared notes are for editing together.
                    grant_role: KnownInviteGrantRole::MemberEdit,
                    // The invite says nothing about the drawer to someone who only holds the
                    // link.
                    notice: InviteNotice {
                        tier: InviteNoticeTier::Minimal,
                        title: None,
                        summary: None,
                        extra: Default::default(),
                    },
                    expires_at: None,
                    base_url: None,
                    host: None,
                },
            )
            .await
            .map(|issued| issued.invite_link),
        },
        Effect::Admit {
            drawer,
            invite_drawer,
            invite_realm,
        } => Event::Acted(
            call(
                node,
                ManageInvite {
                    capability: None,
                    drawer,
                    action: InviteAction::AdmitBid {
                        invite_drawer,
                        invite_realm,
                        grant_role: None,
                    },
                },
            )
            .await
            .map(|()| Notice::ADMITTED),
        ),
        Effect::Revoke { drawer, who } => Event::Acted(
            call(
                node,
                wire::ChangeMembers {
                    drawer,
                    change: MemberChange::RemoveMember { who },
                },
            )
            .await
            .map(|()| Notice::REMOVED),
        ),
        _ => unreachable!("not one of the owner's requests"),
    }
}

/// The note requests of the open drawer.
async fn notes(node: &Node, effect: Effect) -> Event {
    let key: DatumKey = micro_lab_manifest::NOTE_KEY
        .parse()
        .expect("the note key is a datum key");
    match effect {
        Effect::NewNote(drawer) => {
            // The drawer owns the note, and it is founded with its (empty) note datum: a
            // document is a note once it carries one, so there is never one without.
            let placement = format!("owned {}", DocId::new(drawer.drawer.node().0));
            Event::Acted(
                call(
                    node,
                    wire::CreateDoc {
                        command: fresh_command(),
                        placement,
                        datums: [(key, note(""))].into(),
                    },
                )
                .await
                .map(|_| Notice::NOTE_ADDED),
            )
        }
        Effect::Poll {
            visit,
            drawer,
            after,
            hold,
        } => Event::Polled {
            visit,
            page: call(
                node,
                wire::PollDatums {
                    predicate: Predicate::InDrawer {
                        // The docs service names a drawer by its node key as a document id.
                        drawer_id: DocId::new(drawer.node().0),
                        transitive: true,
                        at_least: DrawerAccess::Read,
                    },
                    datums: DatumSelection::Of {
                        tags: [DatumTag::new(micro_lab_manifest::NOTE)
                            .expect("the note tag is a datum tag")]
                        .into(),
                        keys: [].into(),
                    },
                    after,
                    hold_ms: if hold { POLL_HOLD_MS } else { 0 },
                },
            )
            .await,
        },
        Effect::Read { visit, doc } => Event::NoteRead {
            visit,
            read: call(
                node,
                wire::ReadDatums {
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: [key.clone()].into(),
                },
            )
            .await
            .and_then(|mut read| state::note_text(read.datums.remove(&key))),
            doc,
        },
        Effect::Write {
            visit,
            drawer,
            doc,
            text,
        } => Event::Saved {
            visit,
            outcome: write(node, drawer, doc.clone(), key, text).await,
            doc,
        },
        _ => unreachable!("not a note request"),
    }
}

/// The note datum that holds `text`.
fn note(text: &str) -> serde_json::Value {
    serde_json::json!({"$type": micro_lab_manifest::NOTE, "value": text})
}

/// Sets `doc`'s note to `text` over whatever the document holds now.
async fn write(
    node: &Node,
    drawer: DrawerId,
    doc: DocId,
    key: DatumKey,
    text: String,
) -> Result<(), Notice> {
    call(
        node,
        wire::WriteDatums {
            drawer,
            doc_id: doc,
            mode: WriteMode::AtCurrent,
            set: [(key, note(&text))].into(),
        },
    )
    .await
    .map(|_| ())
}

fn alert(notice: Notice) -> Element {
    rsx! {
        Alert { status: notice.status, title: notice.title, "{notice.message}" }
    }
}

fn list_page(state: &State, send: Callback<Event>) -> Element {
    let busy = state.busy;
    let join = &state.join;
    rsx! {
        match &state.listing {
            None => rsx! { p { role: "status", "Loading drawers…" } },
            Some(Err(notice)) => alert(*notice),
            Some(Ok(drawers)) if drawers.is_empty() => rsx! {
                p { role: "status", "No drawers in this scope." }
            },
            Some(Ok(drawers)) => rsx! {
                ul { class: "flex flex-col gap-2 list-none", "aria-label": "Drawers in this scope",
                    for view in drawers {
                        li { key: "{view.drawer.drawer}", {drawer_row(view, busy, send)} }
                    }
                }
            },
        }
        Card { CardContent {
            h3 { "New drawer" }
            p { "A drawer of your own, on this device until you invite someone." }
            Button {
                variant: ButtonVariant::Secondary,
                label: "New drawer",
                disabled: busy,
                onclick: move |()| send.call(Event::Create),
                "New drawer"
            }
        } }
        Card { CardContent {
            h3 { "Join a drawer" }
            // Neither field is bound to the state, see `Join::sent`. A key takes effect among
            // the items of a list, so the fields are a list of one.
            for sent in [join.sent] {
            div { key: "{sent}", class: "flex flex-col gap-2",
                input {
                    class: FIELD,
                    r#type: "text",
                    "aria-label": "Invite link",
                    placeholder: "Invite link from the drawer's owner",
                    autocomplete: "off",
                    spellcheck: "false",
                    oninput: move |event| send.call(Event::JoinLink(event.value())),
                }
                if join.checked {
                    p { role: "status",
                        "This link is a drawer invite. Asking to join sends the owner your name; you are in once they admit you."
                    }
                    input {
                        class: FIELD,
                        r#type: "text",
                        "aria-label": "Your name",
                        placeholder: "Your name, as the owner will see it",
                        autocomplete: "off",
                        oninput: move |event| send.call(Event::JoinName(event.value())),
                    }
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Ask to join",
                        disabled: busy,
                        onclick: move |()| send.call(Event::AskToJoin),
                        "Ask to join"
                    }
                } else {
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Check invite",
                        disabled: busy || join.link.trim().is_empty(),
                        onclick: move |()| send.call(Event::CheckInvite),
                        "Check invite"
                    }
                }
            }
            }
        } }
    }
}

fn drawer_row(view: &DrawerView, busy: bool, send: Callback<Event>) -> Element {
    let drawer = view.drawer.clone();
    let id = drawer.drawer;
    rsx! {
        Card { CardContent {
            h3 { class: "break-all", "{id}" }
            p { "Standing: {state::standing_label(view.standing)}" }
            p { class: "break-all", "Descriptor: {view.drawer.descriptor}" }
            if view.realm_default {
                // With every drawer of the node in reach, the Lab also lists the one the node
                // keeps for itself.
                p { "This device's own drawer." }
            }
            if let Standing::Lapsed = view.standing {
                p { "This device was removed from the drawer." }
                Button {
                    variant: ButtonVariant::Secondary,
                    label: "Remove {id} from this device",
                    disabled: busy,
                    onclick: move |()| send.call(Event::Dismiss(id)),
                    "Remove from this device"
                }
            } else {
                Button {
                    variant: ButtonVariant::Secondary,
                    label: "Open {id}",
                    onclick: move |()| send.call(Event::Open(drawer.clone())),
                    "Open"
                }
            }
        } }
    }
}

fn drawer_page(state: &State, open: &Open, send: Callback<Event>) -> Element {
    let standing = state.standing(&open.drawer);
    let owner = standing == Some(Standing::Owner);
    let editable = owner
        || standing
            == Some(Standing::Member {
                level: MemberLevel::Edit,
            });
    rsx! {
        h3 { class: "break-all", "{open.drawer.drawer}" }
        match (standing, &state.listing) {
            (Some(Standing::Lapsed), _) => alert(Notice::LAPSED),
            (Some(standing), _) => rsx! { p { "Standing: {state::standing_label(standing)}" } },
            (None, Some(Err(notice))) => alert(*notice),
            (None, Some(Ok(_))) => alert(Notice::NOT_LISTED),
            (None, None) => rsx! { p { role: "status", "Loading drawers…" } },
        }
        if let Some(notice) = open.unfollowed {
            {alert(notice)}
        }
        if owner {
            {sharing(open, state.busy, send)}
        }
        section { class: "flex flex-col gap-2", "aria-label": "Notes",
            h3 { "Notes" }
            if owner {
                Button {
                    variant: ButtonVariant::Secondary,
                    label: "New note",
                    disabled: state.busy,
                    onclick: move |()| send.call(Event::NewNote),
                    "New note"
                }
            }
            if !open.notes.is_empty() {
                for (index , (doc , note)) in open.notes.iter().enumerate() {
                    div { key: "{doc}", {note_card(index + 1, doc, note, editable, send)} }
                }
            } else if open.caught_up {
                p { role: "status", "No notes in this drawer." }
            } else if open.unfollowed.is_none() {
                p { role: "status", "Loading notes…" }
            }
        }
    }
}

/// What the owner does about who is in the drawer: the invite link to hand over, the people
/// asking to join through it, and the people it admitted.
fn sharing(open: &Open, busy: bool, send: Callback<Event>) -> Element {
    rsx! {
        Card { CardContent {
            h3 { "Share this drawer" }
            p { "Anyone you give an invite link can ask to join. Nobody is in until you admit them." }
            Button {
                variant: ButtonVariant::Secondary,
                label: "Create invite link",
                disabled: busy,
                onclick: move |()| send.call(Event::Issue),
                "Create invite link"
            }
            if let Some(link) = &open.issued {
                input {
                    class: FIELD,
                    r#type: "text",
                    "aria-label": "Invite link to hand over",
                    readonly: true,
                    value: "{link}",
                }
            }
            match &open.invites {
                None => rsx! { p { role: "status", "Loading invites…" } },
                Some(Err(notice)) => alert(*notice),
                Some(Ok(invites)) => rsx! {
                    for invite in invites {
                        {invite_people(invite, busy, send)}
                    }
                    p { "Refresh to check for new requests to join." }
                },
            }
        } }
    }
}

fn invite_people(invite: &InviteView, busy: bool, send: Callback<Event>) -> Element {
    let invite_drawer = invite.invite_drawer.drawer;
    let name = |name: &Option<String>| name.clone().unwrap_or_else(|| "Someone unnamed".to_owned());
    let admitted = invite
        .admissions
        .iter()
        .filter(|admission| admission.status == InviteAdmissionStatus::Admitted);
    rsx! {
        ul { class: "flex flex-col gap-2 list-none", "aria-label": "People of this invite",
            for bid in &invite.pending_bids {
                li { key: "bid-{bid.bid_doc}", class: "flex items-center gap-2",
                    span { "{name(&bid.display_name)} asks to join." }
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Admit {name(&bid.display_name)}",
                        disabled: busy,
                        onclick: {
                            let invite_realm = bid.invite_realm.drawer;
                            move |()| send.call(Event::Admit { invite_drawer, invite_realm })
                        },
                        "Admit"
                    }
                }
            }
            for admission in admitted {
                li { key: "admitted-{admission.bid_doc}", class: "flex items-center gap-2",
                    span { "{name(&admission.display_name)} was admitted." }
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: "Remove {name(&admission.display_name)}",
                        disabled: busy,
                        onclick: {
                            let who = admission.offered_group;
                            move |()| send.call(Event::Revoke(who))
                        },
                        "Remove from drawer"
                    }
                }
            }
        }
    }
}

fn note_card(
    number: usize,
    doc: &DocId,
    note: &Note,
    editable: bool,
    send: Callback<Event>,
) -> Element {
    let saved = doc.clone();
    rsx! {
        Card { CardContent {
            match &note.read {
                None => rsx! { p { role: "status", "Loading note…" } },
                Some(Err(notice)) => alert(*notice),
                Some(Ok(_)) => rsx! {
                    // Not bound to the state, see `Note::fills`: the text is the field's
                    // content when it mounts, and a field someone typed in keeps what they
                    // typed. A key takes effect among the items of a list, so the field is a
                    // list of one.
                    for fill in [note.fills] {
                    textarea {
                        key: "{fill}",
                        class: FIELD,
                        "aria-label": "Note {number}",
                        rows: "4",
                        readonly: !editable,
                        oninput: {
                            let doc = doc.clone();
                            move |event| {
                                send.call(Event::Edit { doc: doc.clone(), text: event.value() })
                            }
                        },
                        "{note.text()}"
                    }
                    }
                    if editable {
                        Button {
                            variant: ButtonVariant::Secondary,
                            label: "Save note {number}",
                            disabled: !note.dirty() || note.saving.is_some(),
                            onclick: move |()| send.call(Event::Save(saved.clone())),
                            "Save"
                        }
                    }
                },
            }
            if let Some(mark) = note.mark {
                {alert(mark)}
            }
        } }
    }
}
