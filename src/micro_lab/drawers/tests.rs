use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::ObservedDatum;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service;
use big_cabinet_core::drawer::service::DrawersError;
use clay_mdk::method_core::ContextError;
use clay_mdk::method_core::HttpMethod;
use clay_mdk::method_core::Method;
use dioxus_storm::Storm;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use super::state::Effect;
use super::state::Event;
use super::state::Notice;
use super::state::State;
use super::state::note_text;
use super::*;

fn drawer(n: u8) -> DrawerId {
    DrawerId::new(GroupKey([n; 32]))
}

fn doc(n: u8) -> DocId {
    DocId::new([n; 32])
}

fn listed(n: u8, standing: Standing) -> DrawerView {
    DrawerView {
        drawer: drawer(n),
        title: None,
        standing,
        permitted: Default::default(),
        realm_default: false,
        system: false,
        docs: vec![],
    }
}

const EDITOR: Standing = Standing::Member {
    level: MemberLevel::Edit,
};

fn note_key() -> DatumKey {
    micro_lab_manifest::NOTE_KEY.parse().unwrap()
}

/// A frontier page whose cursor is `through`: a note datum of each of `changed`, then a leave
/// of each of `left`.
fn page(through: u64, changed: &[u8], left: &[u8]) -> DatumPage {
    let datums = changed.iter().map(|n| DatumEvent::Datum {
        revision: through,
        doc_id: doc(*n),
        datum_key: note_key(),
        datum: ObservedDatum::Present {
            doc_heads: vec![],
            version: DatumVersion::default(),
        },
    });
    let leaves = left.iter().map(|n| DatumEvent::Leave {
        revision: through,
        doc_id: doc(*n),
    });
    DatumPage {
        events: datums.chain(leaves).collect(),
        through,
        caught_up: true,
    }
}

/// One invite of drawer 1 as its owner lists it: Bea asks to join, Abe was admitted.
fn invite() -> InviteView {
    let person = |n: u8, name: &str| {
        json!({
            "inviteRealm": drawer(n),
            "bidDoc": doc(n),
            "offeredGroup": GroupKey([n; 32]),
            "displayName": name,
            "verification": "profileOnly",
        })
    };
    let mut admitted = person(7, "Abe");
    admitted["status"] = json!("admitted");
    serde_json::from_value(json!({
        "inviteDrawer": drawer(8),
        "inviteDoc": doc(8),
        "kind": "drawerInvite",
        "grantRole": "memberEdit",
        "status": "open",
        "createdBy": GroupKey([1; 32]),
        "createdAt": "2026-12-11T00:00:00Z",
        "admittedCount": 1,
        "pendingBids": [person(9, "Bea")],
        "admissions": [admitted],
    }))
    .unwrap()
}

fn step(state: &mut State, event: Event) -> Vec<Effect> {
    let (next, effects) = state.next(event);
    *state = next;
    effects
}

/// The panel with drawer 1 listed at `standing` and opened, and the visit its answers carry.
fn opened(standing: Standing) -> (State, u64) {
    let mut state = State::default();
    assert_eq!(step(&mut state, Event::Refresh), [Effect::List]);
    step(&mut state, Event::Listed(Ok(vec![listed(1, standing)])));
    let effects = step(&mut state, Event::Open(drawer(1)));
    let Some(Effect::Poll {
        visit,
        after: 0,
        hold: false,
        ..
    }) = effects.first()
    else {
        panic!("opening a drawer replays it from the start without holding: {effects:?}");
    };
    (state, *visit)
}

/// [`opened`] with note 4 read as `text`.
fn with_note(standing: Standing, text: &str) -> (State, u64) {
    let (mut state, visit) = opened(standing);
    let page = Ok(page(5, &[4], &[]));
    step(&mut state, Event::Polled { visit, page });
    let read = Ok(text.to_owned());
    step(
        &mut state,
        Event::NoteRead {
            visit,
            doc: doc(4),
            read,
        },
    );
    (state, visit)
}

fn panel(initially: State) -> Element {
    rsx! { Drawers { close: move |()| {}, initially } }
}

/// The panel as it first draws `state`, before any task of it ran.
fn html(state: State) -> String {
    let mut dom = VirtualDom::new_with_props(panel, state);
    dom.rebuild_in_place();
    dioxus_ssr::render(&dom)
}

#[test]
fn a_guest_form_is_the_nodes_request_once_the_host_binds_a_capability() {
    const CAPABILITY: CapId = CapId::from_bytes([3; 16]);
    /// `form` as the node reads it after the host added the capability a guest cannot name.
    fn bound<O: DeserializeOwned>(form: impl Serialize) -> O {
        let mut value = serde_json::to_value(form).unwrap();
        let fields = value.as_object_mut().unwrap();
        assert!(!fields.contains_key("capability"), "{fields:?}");
        fields.insert("capability".into(), json!(CAPABILITY));
        serde_json::from_value(value).unwrap()
    }
    let note = json!({"$type": micro_lab_manifest::NOTE, "value": "hello"});
    let predicate = Predicate::InDrawer {
        drawer_id: doc(1),
        transitive: true,
        at_least: DrawerAccess::Read,
    };
    let selection = DatumSelection::Of {
        tags: [DatumTag::new(micro_lab_manifest::NOTE).unwrap()].into(),
        keys: [].into(),
    };

    let command = CommandId::try_from("lab-1".to_owned()).unwrap();
    assert_eq!(
        bound::<doc::CreateDoc>(wire::CreateDoc {
            command: command.clone(),
            placement: format!("owned {}", doc(1)),
            datums: [(note_key(), note.clone())].into(),
        }),
        doc::CreateDoc {
            capability: CAPABILITY,
            command,
            placement: format!("owned {}", doc(1)),
            datums: [(note_key(), note.clone())].into(),
        }
    );
    let change = MemberChange::RemoveMember {
        who: GroupKey([7; 32]),
    };
    assert_eq!(
        bound::<service::ChangeMembers>(wire::ChangeMembers {
            drawer: drawer(1),
            change: change.clone(),
        }),
        service::ChangeMembers {
            capability: CAPABILITY,
            drawer: drawer(1),
            change,
        }
    );
    assert_eq!(
        bound::<service::ListMembers>(wire::ListMembers { drawer: drawer(1) }),
        service::ListMembers {
            capability: Some(CAPABILITY),
            drawer: drawer(1),
        }
    );
    assert_eq!(
        bound::<service::DismissDrawer>(wire::DismissDrawer { drawer: drawer(1) }),
        service::DismissDrawer {
            capability: CAPABILITY,
            drawer: drawer(1),
        }
    );
    assert_eq!(
        bound::<doc::WriteDatums>(wire::WriteDatums {
            drawer: drawer(1),
            doc_id: doc(4),
            mode: WriteMode::AtCurrent,
            set: [(note_key(), note.clone())].into(),
        }),
        doc::WriteDatums {
            capability: CAPABILITY,
            command: None,
            drawer: drawer(1),
            doc_id: doc(4),
            mode: WriteMode::AtCurrent,
            set: [(note_key(), note)].into(),
            remove: [].into(),
        }
    );
    assert_eq!(
        bound::<doc::ReadDatums>(wire::ReadDatums {
            doc_id: doc(4),
            at: At::Current,
            datums: [note_key()].into(),
        }),
        doc::ReadDatums {
            capability: CAPABILITY,
            doc_id: doc(4),
            at: At::Current,
            datums: Some([note_key()].into()),
            optimistic: false,
        }
    );
    assert_eq!(
        bound::<doc::PollDatums>(wire::PollDatums {
            predicate: predicate.clone(),
            datums: selection.clone(),
            after: 5,
            hold_ms: POLL_HOLD_MS,
        }),
        doc::PollDatums {
            capability: CAPABILITY,
            predicate,
            datums: selection,
            after: 5,
            limit: 0,
            hold_ms: POLL_HOLD_MS,
        }
    );

    for (form, original) in [
        (wire::CreateDoc::XRPC, doc::CreateDoc::XRPC),
        (wire::ChangeMembers::XRPC, service::ChangeMembers::XRPC),
        (wire::ListMembers::XRPC, service::ListMembers::XRPC),
        (wire::DismissDrawer::XRPC, service::DismissDrawer::XRPC),
        (wire::WriteDatums::XRPC, doc::WriteDatums::XRPC),
        (wire::ReadDatums::XRPC, doc::ReadDatums::XRPC),
        (wire::PollDatums::XRPC, doc::PollDatums::XRPC),
    ] {
        assert_eq!(form.nsid, original.nsid);
        assert_eq!(form.method, original.method, "{}", form.nsid);
    }
}

#[test]
fn the_queries_the_guest_sends_as_they_are_name_no_capability() {
    assert_eq!(ListDrawers::XRPC.method, HttpMethod::Get);
    assert_eq!(
        ListDrawers::XRPC.nsid,
        "org.example.daybook.drawers.listDrawers"
    );
    assert_eq!(
        serde_urlencoded::to_string(ListDrawers { capability: None }).unwrap(),
        ""
    );
    assert_eq!(ListInvites::XRPC.method, HttpMethod::Get);
    let invites = serde_urlencoded::to_string(ListInvites {
        capability: None,
        drawer: drawer(1),
    })
    .unwrap();
    let names: Vec<_> = invites
        .split('&')
        .map(|pair| pair.split('=').next().unwrap())
        .collect();
    assert_eq!(names, ["drawer"], "{invites}");
}

#[test]
fn a_refusal_is_told_apart_and_its_reply_never_reaches_the_panel() {
    let missing = || ContextError::MissingAuthority {
        cartridge: "PRIVATE cartridge".into(),
        permbind: "PRIVATE permbind".into(),
        request: None,
    };
    let drawers: Vec<(ClientError<DrawersError>, Notice)> = vec![
        (
            ClientError::Method(DrawersError::Context(missing())),
            Notice::NOT_GRANTED,
        ),
        (ClientError::Method(DrawersError::Denied), Notice::DENIED),
        (
            ClientError::transport("PRIVATE reply body: Denied", false),
            Notice::NO_NODE,
        ),
        (ClientError::Method(DrawersError::Failed), Notice::FAILED),
        (
            ClientError::Method(DrawersError::InvalidInviteLink),
            Notice::BAD_LINK,
        ),
        (
            ClientError::Method(DrawersError::InviteNotFound),
            Notice::INVITE_UNREACHABLE,
        ),
        (
            ClientError::Method(DrawersError::HostingUnavailable),
            Notice::HOSTING_UNAVAILABLE,
        ),
    ];
    let docs: Vec<(ClientError<DocsError>, Notice)> = vec![
        (
            ClientError::Method(DocsError::Context(missing())),
            Notice::NOT_GRANTED,
        ),
        (ClientError::Method(DocsError::Denied), Notice::DENIED),
        (
            ClientError::Method(DocsError::DocNotFound { doc_id: doc(4) }),
            Notice::NOT_HERE_YET,
        ),
        (
            ClientError::Method(DocsError::Repository("PRIVATE path".into())),
            Notice::FAILED,
        ),
    ];
    let told = drawers
        .into_iter()
        .map(|(error, notice)| (Notice::from(error), notice))
        .chain(
            docs.into_iter()
                .map(|(error, notice)| (Notice::from(error), notice)),
        );
    for (told, expected) in told {
        assert_eq!(told, expected);
        let mut state = State::default();
        step(&mut state, Event::Refresh);
        step(&mut state, Event::Listed(Err(told)));
        let page = html(state);
        assert!(page.contains(expected.title), "{page}");
        // The page is HTML: an apostrophe is written as its entity.
        let message = expected.message.replace('\'', "&#39;");
        assert!(page.contains(&message), "{page}");
        // A refusal is not an empty drawer list, and nothing of the reply is shown.
        assert!(
            !page.contains("No drawers") && !page.contains("PRIVATE"),
            "{page}"
        );
    }
    // Not granted is the operator's to lift, and says where; a denial does not.
    assert_ne!(Notice::NOT_GRANTED, Notice::DENIED);
    assert!(Notice::NOT_GRANTED.message.contains("Node access"));
}

#[test]
fn loading_empty_and_listed_drawers_are_told_apart() {
    assert!(html(State::default()).contains("Loading drawers"));

    let mut state = State::default();
    step(&mut state, Event::Refresh);
    step(&mut state, Event::Listed(Ok(vec![])));
    assert!(html(state.clone()).contains("No drawers in this scope."));

    let mut own = listed(2, Standing::Owner);
    own.realm_default = true;
    let lapsed = listed(3, Standing::Lapsed);
    let mut system = listed(4, Standing::Owner);
    system.system = true;
    step(&mut state, Event::Refresh);
    step(
        &mut state,
        Event::Listed(Ok(vec![listed(1, EDITOR), own, lapsed, system])),
    );
    let page = html(state);
    for detail in [
        drawer(1).to_string(),
        doc(1).to_string(),
        "Standing: Member (Edit)".into(),
        format!("aria-label=\"Open {}\"", drawer(1)),
        "This device&#39;s own drawer.".into(),
        "Standing: Lapsed".into(),
        format!("aria-label=\"Remove {} from this device\"", drawer(3)),
    ] {
        assert!(page.contains(&detail), "{detail} missing: {page}");
    }
    // The drawer of the node's own documents is not one to open or share.
    assert!(!page.contains(&drawer(4).to_string()), "{page}");
    // A drawer this device was removed from can be dropped, not opened.
    assert!(
        !page.contains(&format!("Open {}", drawer(3))) && !page.contains("No drawers"),
        "{page}"
    );
}

#[test]
fn one_action_runs_at_a_time_and_what_it_changed_is_listed_again() {
    let mut state = State::default();
    step(&mut state, Event::Refresh);
    assert_eq!(step(&mut state, Event::Create), [Effect::Create]);
    // A second press while the first is out does nothing.
    assert_eq!(step(&mut state, Event::Create), []);
    assert_eq!(step(&mut state, Event::Dismiss(drawer(3))), []);
    // The listing that was out when the drawer was made may predate it: once it lands the
    // drawers are listed again.
    assert_eq!(step(&mut state, Event::Acted(Ok(Notice::CREATED))), []);
    assert_eq!(state.notice, Some(Notice::CREATED));
    assert!(!state.busy);
    assert_eq!(step(&mut state, Event::Listed(Ok(vec![]))), [Effect::List]);
    assert_eq!(
        step(
            &mut state,
            Event::Listed(Ok(vec![listed(1, Standing::Owner)]))
        ),
        []
    );

    assert_eq!(
        step(&mut state, Event::Dismiss(drawer(3))),
        [Effect::Dismiss(drawer(3))]
    );
    // A failed action says why and is free to be tried again.
    assert_eq!(
        step(&mut state, Event::Acted(Err(Notice::NOT_GRANTED))),
        [Effect::List]
    );
    assert_eq!(state.notice, Some(Notice::NOT_GRANTED));
    assert!(!state.busy);
}

#[test]
fn joining_checks_the_link_then_asks_and_asking_is_not_membership() {
    let mut state = State::default();
    // Nothing to check, and nothing unchecked to ask with.
    assert_eq!(step(&mut state, Event::CheckInvite), []);
    step(&mut state, Event::JoinLink("  invite-link \n".into()));
    assert_eq!(step(&mut state, Event::AskToJoin), []);
    assert_eq!(
        step(&mut state, Event::CheckInvite),
        [Effect::CheckInvite("invite-link".into())]
    );
    step(&mut state, Event::InviteChecked(Err(Notice::BAD_LINK)));
    assert_eq!(state.notice, Some(Notice::BAD_LINK));
    assert_eq!(step(&mut state, Event::AskToJoin), []);

    step(&mut state, Event::CheckInvite);
    step(&mut state, Event::InviteChecked(Ok(())));
    assert!(state.join.checked && state.notice.is_none());
    assert!(html(state.clone()).contains("aria-label=\"Ask to join\""));
    // Another link is another invite: it is checked before anything is asked with it.
    step(&mut state, Event::JoinLink("other".into()));
    assert_eq!(step(&mut state, Event::AskToJoin), []);
    step(&mut state, Event::JoinLink("invite-link".into()));
    step(&mut state, Event::CheckInvite);
    step(&mut state, Event::InviteChecked(Ok(())));

    step(&mut state, Event::JoinName(" Bea ".into()));
    assert_eq!(
        step(&mut state, Event::AskToJoin),
        [Effect::AskToJoin {
            link: "invite-link".into(),
            name: Some("Bea".into()),
        }]
    );
    let sent = state.join.sent;
    step(&mut state, Event::Acted(Ok(Notice::ASKED)));
    // The form is spent, and the panel says the owner still has to admit this device.
    assert_eq!((state.join.link.as_str(), state.join.sent), ("", sent + 1));
    let page = html(state);
    assert!(
        page.contains("The owner has to admit this device."),
        "{page}"
    );
    assert!(
        !page.contains("joined") && !page.contains("Joined"),
        "{page}"
    );
}

#[test]
fn an_owner_shares_admits_and_removes_and_a_member_is_shown_none_of_it() {
    let mut state = State::default();
    step(&mut state, Event::Refresh);
    step(
        &mut state,
        Event::Listed(Ok(vec![listed(1, Standing::Owner)])),
    );
    // Opening as owner asks for the invites beside following the notes.
    let effects = step(&mut state, Event::Open(drawer(1)));
    let [Effect::Poll { visit, .. }, listing] = effects.as_slice() else {
        panic!("{effects:?}");
    };
    let (visit, listing) = (*visit, listing.clone());
    assert_eq!(
        listing,
        Effect::ListInvites {
            visit,
            drawer: drawer(1),
        }
    );
    assert!(html(state.clone()).contains("Loading invites"));

    assert_eq!(
        step(&mut state, Event::Issue),
        [Effect::Issue {
            visit,
            drawer: drawer(1)
        }]
    );
    let link = Ok("invite-link-to-hand-over".to_owned());
    assert_eq!(
        step(&mut state, Event::Issued { visit, link }),
        [Effect::List, listing.clone()]
    );
    let invites = Ok(vec![invite()]);
    step(&mut state, Event::Invites { visit, invites });
    let page = html(state.clone());
    for detail in [
        "value=\"invite-link-to-hand-over\"",
        "Bea asks to join.",
        "aria-label=\"Admit Bea\"",
        "Abe was admitted.",
        "aria-label=\"Remove Abe\"",
    ] {
        assert!(page.contains(detail), "{detail} missing: {page}");
    }

    assert_eq!(
        step(
            &mut state,
            Event::Admit {
                invite_drawer: drawer(8),
                invite_realm: drawer(9),
            }
        ),
        [Effect::Admit {
            drawer: drawer(1),
            invite_drawer: drawer(8),
            invite_realm: drawer(9),
        }]
    );
    // The listing asked for after the invite was issued is still out.
    assert_eq!(
        step(&mut state, Event::Acted(Ok(Notice::ADMITTED))),
        std::slice::from_ref(&listing)
    );
    assert_eq!(
        step(&mut state, Event::Revoke(GroupKey([7; 32]))),
        [Effect::Revoke {
            drawer: drawer(1),
            who: GroupKey([7; 32]),
        }]
    );
    step(&mut state, Event::Acted(Ok(Notice::REMOVED)));
    let page = html(state);
    // Removal stops what is written from now on; it is not said to take anything back.
    assert!(
        page.contains("What already reached their device stays there."),
        "{page}"
    );

    let (member, _) = opened(EDITOR);
    let page = html(member);
    assert!(page.contains("Standing: Member (Edit)"), "{page}");
    assert!(
        !page.contains("Share this drawer") && !page.contains("aria-label=\"New note\""),
        "{page}"
    );
}

#[test]
fn the_note_frontier_names_the_notes_and_a_closed_visit_hears_nothing() {
    let (mut state, visit) = opened(EDITOR);
    assert!(html(state.clone()).contains("Loading notes"));
    let read = |n: u8| Effect::Read { visit, doc: doc(n) };
    let poll = |after: u64, hold: bool| Effect::Poll {
        visit,
        drawer: drawer(1),
        after,
        hold,
    };

    // Multi-page replay keeps `hold: false` until `caught_up` lands, then switches to long-poll.
    let mut replay = page(3, &[4], &[]);
    replay.caught_up = false;
    assert_eq!(
        step(
            &mut state,
            Event::Polled {
                visit,
                page: Ok(replay)
            }
        ),
        [read(4), poll(3, false)]
    );

    let first = Ok(page(5, &[4, 6], &[]));
    assert_eq!(
        step(&mut state, Event::Polled { visit, page: first }),
        [read(4), read(6), poll(5, true)]
    );
    assert!(html(state.clone()).contains("Loading note…"));
    // Note 6 left the drawer and note 4 changed: one is dropped, the other read again.
    let second = Ok(page(8, &[4], &[6]));
    assert_eq!(
        step(
            &mut state,
            Event::Polled {
                visit,
                page: second
            }
        ),
        [read(4), poll(8, true)]
    );
    let notes = &state.open.as_ref().unwrap().notes;
    assert_eq!(notes.keys().collect::<Vec<_>>(), [&doc(4)]);
    // The read of the note that left answers into nothing.
    let late = Event::NoteRead {
        visit,
        doc: doc(6),
        read: Ok("gone".into()),
    };
    let before = state.clone();
    assert_eq!(step(&mut state, late), []);
    assert_eq!(state, before);

    let empty = Ok(page(9, &[], &[4]));
    step(&mut state, Event::Polled { visit, page: empty });
    assert!(html(state.clone()).contains("No notes in this drawer."));

    // The drawer is closed and opened again: the first visit's poll answers into nothing,
    // and only the new visit's is continued.
    step(&mut state, Event::Close);
    let stale = Ok(page(12, &[4], &[]));
    assert_eq!(step(&mut state, Event::Polled { visit, page: stale }), []);
    let reopened = step(&mut state, Event::Open(drawer(1)));
    let [Effect::Poll { visit: second, .. }] = reopened.as_slice() else {
        panic!("{reopened:?}");
    };
    assert_ne!(*second, visit);
    let stale = Ok(page(12, &[4], &[]));
    assert_eq!(step(&mut state, Event::Polled { visit, page: stale }), []);
    assert!(state.open.as_ref().unwrap().notes.is_empty());
}

#[test]
fn a_failed_poll_stops_following_until_refresh_continues_from_its_cursor() {
    let (mut state, visit) = with_note(EDITOR, "kept");
    let failed = Event::Polled {
        visit,
        page: Err(Notice::DENIED),
    };
    assert_eq!(step(&mut state, failed), []);
    let page = html(state.clone());
    // The notes read so far stay, marked as possibly stale.
    assert!(page.contains("Not following changes") && page.contains(">kept</textarea>"));
    assert_eq!(
        step(&mut state, Event::Refresh),
        [
            Effect::List,
            Effect::Poll {
                visit,
                drawer: drawer(1),
                after: 5,
                hold: true,
            }
        ]
    );
    assert!(!html(state.clone()).contains("Not following changes"));

    // What the operator has not granted is told as that.
    let ungranted = Event::Polled {
        visit,
        page: Err(Notice::NOT_GRANTED),
    };
    step(&mut state, ungranted);
    assert!(html(state).contains(Notice::NOT_GRANTED.title));
}

#[test]
fn a_save_is_local_and_only_another_devices_change_is_marked_received() {
    let (mut state, visit) = with_note(EDITOR, "first");
    let note = |state: &State| state.open.as_ref().unwrap().notes[&doc(4)].clone();
    let edit = |text: &str| Event::Edit {
        doc: doc(4),
        text: text.into(),
    };
    let read = |text: &str| Event::NoteRead {
        visit,
        doc: doc(4),
        read: Ok(text.into()),
    };
    assert!(html(state.clone()).contains(">first</textarea>"));
    // Nothing edited is nothing to save.
    assert_eq!(step(&mut state, Event::Save(doc(4))), []);
    step(&mut state, edit("first"));
    assert_eq!(step(&mut state, Event::Save(doc(4))), []);

    step(&mut state, edit("second"));
    let write = Effect::Write {
        visit,
        drawer: drawer(1),
        doc: doc(4),
        text: "second".into(),
    };
    assert_eq!(step(&mut state, Event::Save(doc(4))), [write]);
    assert_eq!(
        step(&mut state, Event::Save(doc(4))),
        [],
        "one save at a time"
    );
    // The frontier reports this device's own write like any other: it is not a received one.
    step(&mut state, read("second"));
    assert_eq!(note(&state).mark, None);
    let saved = Event::Saved {
        visit,
        doc: doc(4),
        outcome: Ok(()),
    };
    step(&mut state, saved);
    assert_eq!(note(&state).mark, Some(Notice::SAVED_HERE));
    assert_eq!((note(&state).draft, note(&state).fills), (None, 0));
    let page = html(state.clone());
    assert!(page.contains("Saved on this device"), "{page}");
    assert!(
        !page.to_lowercase().contains("synced") && !page.contains("Changed elsewhere"),
        "{page}"
    );

    // Another device's change arrives while nothing is being edited: the field is refilled.
    step(&mut state, read("third, from elsewhere"));
    assert_eq!(note(&state).mark, Some(Notice::RECEIVED));
    assert_eq!(note(&state).fills, 1);
    assert!(html(state.clone()).contains(">third, from elsewhere</textarea>"));

    // One arriving during an edit is marked and leaves the field alone.
    step(&mut state, edit("mine"));
    step(&mut state, read("fourth, from elsewhere"));
    assert_eq!(note(&state).mark, Some(Notice::RECEIVED));
    assert_eq!((note(&state).text(), note(&state).fills), ("mine", 1));

    // A refused save keeps the draft and says why.
    step(&mut state, Event::Save(doc(4)));
    let refused = Event::Saved {
        visit,
        doc: doc(4),
        outcome: Err(Notice::DENIED),
    };
    step(&mut state, refused);
    assert_eq!(note(&state).mark, Some(Notice::DENIED));
    assert!(note(&state).dirty() && note(&state).saving.is_none());
}

#[test]
fn a_note_reads_as_text_or_says_why_it_cannot() {
    let version = DatumVersion::default;
    let accepted = |value| DatumRead::Accepted {
        value,
        version: version(),
        authors: vec![],
    };
    assert_eq!(note_text(None), Ok(String::new()));
    assert_eq!(
        note_text(Some(DatumRead::Absent { version: version() })),
        Ok(String::new())
    );
    assert_eq!(
        note_text(Some(accepted(
            json!({"$type": "org.example.note", "value": "hi"})
        ))),
        Ok("hi".into())
    );
    assert_eq!(
        note_text(Some(accepted(json!({"value": 3})))),
        Err(Notice::UNREADABLE)
    );
    let pending = DatumRead::Pending {
        reason: "PRIVATE".into(),
        version: version(),
        value: Some(json!({"value": "not accepted"})),
    };
    assert_eq!(note_text(Some(pending)), Err(Notice::NOT_HERE_YET));

    // A note whose content has not arrived is shown as that, not as an empty note.
    let (mut state, visit) = opened(EDITOR);
    let page = Ok(page(5, &[4], &[]));
    step(&mut state, Event::Polled { visit, page });
    let read = Err(Notice::NOT_HERE_YET);
    step(
        &mut state,
        Event::NoteRead {
            visit,
            doc: doc(4),
            read,
        },
    );
    let page = html(state);
    assert!(page.contains("Not on this device yet"), "{page}");
    assert!(!page.contains("<textarea"), "{page}");
}

#[test]
fn a_lapsed_drawer_keeps_its_notes_read_only() {
    let (mut state, _) = with_note(EDITOR, "kept");
    step(&mut state, Event::Refresh);
    let lapsed = Ok(vec![listed(1, Standing::Lapsed)]);
    step(&mut state, Event::Listed(lapsed));
    let page = html(state.clone());
    assert!(page.contains("Access ended"), "{page}");
    assert!(
        page.contains("readonly") && page.contains(">kept</textarea>"),
        "{page}"
    );
    assert!(!page.contains("aria-label=\"Save note 1\""), "{page}");

    // A drawer the node stopped listing for the Lab says so.
    step(&mut state, Event::Refresh);
    step(&mut state, Event::Listed(Ok(vec![])));
    assert!(html(state).contains("Drawer not listed"));
}

#[test]
fn in_process_the_experiment_reports_no_node_connection() {
    fn open() -> Element {
        let experiment = crate::EXPERIMENTS
            .iter()
            .find(|entry| entry.title == "Drawers")
            .expect("the Lab offers Drawers");
        (experiment.open)(Callback::new(|()| {}))
    }
    let mut dom = VirtualDom::new(open);
    dom.rebuild_in_place();
    // The first listing is a task of the panel, and its answer another.
    for _ in 0..3 {
        dom.render_immediate(&mut dioxus_core::NoOpMutations);
    }
    let page = dioxus_ssr::render(&dom);
    assert!(
        page.contains("This version of Lab has no node connection."),
        "{page}"
    );
    assert!(!page.contains("No drawers"));
}

#[test]
fn the_panel_survives_any_order_of_events() {
    let mut listing = State::default();
    step(&mut listing, Event::Refresh);
    let drawers = vec![
        listed(1, Standing::Owner),
        listed(2, EDITOR),
        listed(3, Standing::Lapsed),
    ];
    step(&mut listing, Event::Listed(Ok(drawers)));
    step(&mut listing, Event::JoinLink("invite-link".into()));
    step(&mut listing, Event::CheckInvite);
    step(&mut listing, Event::InviteChecked(Ok(())));

    let (mut owner, visit) = with_note(Standing::Owner, "first");
    let invites = Ok(vec![invite()]);
    step(&mut owner, Event::Invites { visit, invites });
    let (member, _) = with_note(EDITOR, "first");

    for state in [listing, owner, member] {
        Storm::with_props(panel, state).run_seeds(0..16);
    }
}
