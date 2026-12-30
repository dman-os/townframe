//! [`State::next`] alone: every order of answers, with no node and no renderer.

use std::rc::Rc;

use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::InviteNotice;
use big_cabinet_core::drawer::service::InvitePreview;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::OwnProfile;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteGrantRole;
use big_cabinet_core::invite::InviteKind;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::profile::VerificationStatus;

use crate::browser::BrowseError;
use crate::browser::Coverage;
use crate::browser::document::DocumentRead;
use crate::browser::document::main_note;
use crate::browser::document::note_value;
use crate::browser::route::Destination;
use crate::browser::route::Routes;
use crate::browser::state::Bidder;
use crate::browser::state::Board;
use crate::browser::state::DraftId;
use crate::browser::state::Effect;
use crate::browser::state::Event;
use crate::browser::state::InvitesLoad;
use crate::browser::state::JoinAs;
use crate::browser::state::Load;
use crate::browser::state::NoteRow;
use crate::browser::state::Opened;
use crate::browser::state::PeopleView;
use crate::browser::state::State;

fn drawer(name: u8) -> DrawerId {
    DrawerId::new(GroupKey([name; 32]))
}

fn doc(name: u8) -> DocId {
    DocId::new([name; 32])
}

fn version(clock: u64) -> DatumVersion {
    DatumVersion {
        heads: vec![ChangeHash([u8::try_from(clock).unwrap(); 32])],
        clock,
    }
}

/// The main note of `name` in drawer 1.
fn at(name: u8) -> Destination {
    Destination::Datum {
        drawer: drawer(1),
        doc: doc(name),
        key: main_note(),
        pin: None,
    }
}

/// The document `at` names read at `clock`, holding the note `text`.
fn read(clock: u64, text: &str) -> Rc<DocumentRead> {
    let version = version(clock);
    Rc::new(DocumentRead {
        heads: version.heads.clone(),
        datums: [(main_note(), version.clone())].into(),
        value: Some(DatumRead::Accepted {
            value: note_value(text, None),
            version,
            authors: Vec::new(),
        }),
    })
}

fn board(rows: &[(u8, u64)]) -> Board {
    Board {
        rows: rows
            .iter()
            .map(|(name, clock)| NoteRow {
                doc: doc(*name),
                key: main_note(),
                version: version(*clock),
                title: None,
            })
            .collect(),
        coverage: Coverage::Replayed,
    }
}

/// The state and what it has asked for, driven one event at a time.
#[derive(Default)]
struct Reader {
    state: State,
}

impl Reader {
    fn on(&mut self, event: Event) -> Vec<Effect> {
        let (state, effects) = self.state.next(event);
        self.state = state;
        effects
    }

    /// Goes to `at` and answers the generation it is read under.
    fn open(&mut self, at: Destination) -> u64 {
        let effects = self.on(Event::Shown(Opened::At(at)));
        reads(&effects)
            .pop()
            .expect("a datum is read when it is opened")
    }

    fn open_and_read(&mut self, at: Destination, clock: u64, text: &str) {
        let generation = self.open(at);
        self.on(Event::Read {
            generation,
            result: Ok(read(clock, text)),
        });
    }

    fn visit_generation(&mut self, at: Destination) -> u64 {
        self.on(Event::Shown(Opened::At(at)))
            .iter()
            .find_map(|effect| match effect {
                Effect::Visit { generation, .. } => Some(*generation),
                _ => None,
            })
            .expect("a drawer that was not open is visited")
    }

    fn show_drawer(&mut self, view: DrawerView) -> u64 {
        let generation = self
            .on(Event::Shown(Opened::At(Destination::Drawer(view.drawer))))
            .into_iter()
            .find_map(|effect| match effect {
                Effect::ListDrawers { generation } => Some(generation),
                _ => None,
            })
            .unwrap();
        self.on(Event::DrawersListed {
            generation,
            result: Ok(vec![view]),
        });
        generation
    }

    fn content(&self) -> &Load<Rc<DocumentRead>> {
        &self.state.page.as_ref().unwrap().content
    }
}

fn reads(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Read { generation, .. } => Some(*generation),
            _ => None,
        })
        .collect()
}

#[test]
fn a_late_answer_for_x_cannot_take_the_place_of_y() {
    let mut reader = Reader::default();
    let x = reader.open(at(1));
    let y = reader.open(at(2));
    let late = |generation| Event::Read {
        generation,
        result: Ok(read(3, "x")),
    };
    // Before Y has answered, and again after.
    assert!(reader.on(late(x)).is_empty());
    assert_eq!(*reader.content(), Load::Loading);
    reader.on(Event::Read {
        generation: y,
        result: Ok(read(5, "y")),
    });
    assert!(reader.on(late(x)).is_empty());
    assert_eq!(*reader.content(), Load::Ready(read(5, "y")));
    // A late refusal is no more X's say than a late value.
    reader.on(Event::Read {
        generation: x,
        result: Err(BrowseError::Denied),
    });
    assert_eq!(*reader.content(), Load::Ready(read(5, "y")));
}

#[test]
fn a_board_of_the_drawer_before_cannot_fill_the_one_that_is_open() {
    let mut reader = Reader::default();
    let first = reader.visit_generation(Destination::Drawer(drawer(1)));
    let second = reader.visit_generation(Destination::Drawer(drawer(2)));
    for event in [
        Event::Board {
            generation: first,
            board: board(&[(1, 1)]),
        },
        Event::VisitEnded {
            generation: first,
            error: BrowseError::Denied,
        },
    ] {
        assert!(reader.on(event).is_empty());
        let visit = reader.state.visit.as_ref().unwrap();
        assert_eq!(visit.drawer, drawer(2));
        assert_eq!(visit.board, Load::Loading);
    }
    reader.on(Event::Board {
        generation: second,
        board: board(&[]),
    });
    assert_eq!(
        reader.state.visit.as_ref().unwrap().board,
        Load::Ready(board(&[]))
    );
}

/// Stepping between a drawer and its notes keeps the one feed; only another drawer starts another.
#[test]
fn moving_inside_a_drawer_does_not_visit_it_again() {
    let mut reader = Reader::default();
    reader.visit_generation(Destination::Drawer(drawer(1)));
    for place in [at(1), at(2), Destination::Drawer(drawer(1))] {
        let effects = reader.on(Event::Shown(Opened::At(place)));
        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, Effect::Visit { .. } | Effect::Leave)),
            "{effects:?}"
        );
    }
    assert!(
        reader
            .on(Event::Shown(Opened::Nothing))
            .contains(&Effect::Leave)
    );
}

/// A token nobody was given is a place that asks nothing of the node on its behalf: all that is
/// asked is what the list beside it always asks.
#[test]
fn an_unknown_place_ends_the_visit_and_reads_nothing() {
    let routes = Routes::default();
    let token = routes.token(&at(1));
    assert_eq!(routes.token(&at(1)), token);
    assert_eq!(routes.resolve(&token), Some(at(1)));
    assert_eq!(routes.resolve(&doc(1).to_string()), None);

    let mut reader = Reader::default();
    reader.open(at(1));
    let effects = reader.on(Event::Shown(Opened::Unknown));
    assert!(
        matches!(effects[..], [Effect::Leave, Effect::ListDrawers { .. }]),
        "{effects:?}"
    );
    assert_eq!(reader.state.page, None);
}

/// The index can name a version the read did not see, once per move of the index and never in a
/// circle. A pinned page is what it is.
#[test]
fn a_page_is_read_again_when_its_drawer_names_a_newer_version() {
    let mut reader = Reader::default();
    let visit = reader.visit_generation(Destination::Drawer(drawer(1)));
    reader.open_and_read(at(1), 1, "one");
    let on_board = |rows: &[(u8, u64)]| Event::Board {
        generation: visit,
        board: board(rows),
    };
    assert!(reader.on(on_board(&[(1, 1), (2, 9)])).is_empty());
    let again = reads(&reader.on(on_board(&[(1, 2)])));
    let [generation] = again[..] else {
        panic!("one read, not {again:?}")
    };
    // What was read stays on screen until the newer answer is here.
    assert_eq!(*reader.content(), Load::Ready(read(1, "one")));
    // The index moves again during that read. The answer is of before it moved, so one more is
    // made; the index is still ahead of that one's answer, and has not moved, so none follows.
    assert!(reader.on(on_board(&[(1, 3)])).is_empty());
    let answer = |generation| Event::Read {
        generation,
        result: Ok(read(2, "two")),
    };
    let last = reads(&reader.on(answer(generation)));
    let [last] = last[..] else {
        panic!("one read, not {last:?}")
    };
    assert!(reader.on(answer(last)).is_empty());
    assert_eq!(*reader.content(), Load::Ready(read(2, "two")));

    let pinned = Destination::Datum {
        drawer: drawer(1),
        doc: doc(1),
        key: main_note(),
        pin: Some(version(1).heads),
    };
    reader.open_and_read(pinned, 1, "one");
    assert!(reader.on(on_board(&[(1, 7)])).is_empty());
}

#[test]
fn losing_a_drawer_takes_what_was_read_through_it_and_leaves_the_draft() {
    let mut reader = Reader::default();
    let visit = reader.visit_generation(Destination::Drawer(drawer(1)));
    reader.open_and_read(at(1), 1, "secret");
    reader.on(Event::Edit);
    let id = DraftId::Note(drawer(1), doc(1), main_note());
    reader.on(Event::Typed(id.clone(), "mine".to_owned()));
    reader.on(Event::VisitEnded {
        generation: visit,
        error: BrowseError::Denied,
    });
    assert_eq!(*reader.content(), Load::Failed(BrowseError::Denied));
    assert_eq!(
        reader.state.visit.as_ref().unwrap().board,
        Load::Failed(BrowseError::Denied)
    );
    assert_eq!(reader.state.drafts[&id].text, "mine");
}

#[test]
fn a_draft_outlives_leaving_the_note_and_the_browser() {
    let mut reader = Reader::default();
    reader.open_and_read(at(1), 1, "one");
    reader.on(Event::Edit);
    let id = DraftId::Note(drawer(1), doc(1), main_note());
    reader.on(Event::Typed(id.clone(), "one and".to_owned()));
    reader.on(Event::Save(id.clone()));
    reader.open_and_read(at(2), 1, "two");
    assert!(reader.state.open_draft().is_none());
    reader.on(Event::Left);
    // The shell stops a browser that is not shown, and whatever it was doing stops with it.
    reader.state = reader.state.restarted();
    reader.open_and_read(at(1), 1, "one");
    let (open, draft) = reader.state.open_draft().unwrap();
    assert_eq!(
        (open, draft.text.as_str(), draft.saving),
        (id, "one and", false)
    );
}

#[test]
fn the_same_note_in_garden_and_family_has_independent_drafts_and_saves() {
    let mut reader = Reader::default();
    let garden = drawer(1);
    let family = drawer(2);
    let note = |drawer| Destination::Datum {
        drawer,
        doc: doc(7),
        key: main_note(),
        pin: None,
    };
    let garden_id = DraftId::Note(garden, doc(7), main_note());
    let family_id = DraftId::Note(family, doc(7), main_note());
    reader.open_and_read(note(garden), 1, "one");
    reader.on(Event::Edit);
    reader.on(Event::Typed(garden_id.clone(), "garden draft".into()));

    reader.open_and_read(note(family), 2, "two");
    assert!(reader.state.open_draft().is_none());
    reader.on(Event::Edit);
    let (id, draft) = reader.state.open_draft().unwrap();
    assert_eq!(id, family_id);
    assert_eq!(draft.text, "two");
    // A delayed editor event cannot save Garden's text or rebase it onto Family's read.
    reader.on(Event::Typed(garden_id.clone(), "wrong drawer".into()));
    assert!(reader.on(Event::Save(garden_id.clone())).is_empty());
    assert!(reader.on(Event::Replace(garden_id.clone())).is_empty());
    reader.on(Event::Discard(garden_id.clone()));
    reader.on(Event::Typed(family_id.clone(), "family draft".into()));
    let save = |id: DraftId, drawer: DrawerId, clock, text: &str| Effect::Save {
        draft: id,
        drawer,
        doc: Some(doc(7)),
        key: main_note(),
        value: note_value(text, None),
        base: version(clock),
    };
    assert_eq!(
        reader.on(Event::Save(family_id.clone())),
        vec![save(family_id.clone(), family, 2, "family draft")]
    );

    reader.open_and_read(note(garden), 3, "three");
    // An answer to Family's save must not reread Garden's page or clear its editor.
    assert!(
        reader
            .on(Event::Saved(family_id.clone(), Ok(())))
            .is_empty()
    );
    assert!(!reader.state.drafts.contains_key(&family_id));
    let (id, draft) = reader.state.open_draft().unwrap();
    assert_eq!(id, garden_id);
    assert_eq!(draft.text, "garden draft");
    assert_eq!(
        reader.on(Event::Save(id)),
        vec![save(garden_id, garden, 1, "garden draft")]
    );
}

#[test]
fn a_new_note_conflict_settles_the_draft_in_its_original_drawer() {
    let mut reader = Reader::default();
    let from = Destination::NewNote {
        drawer: drawer(1),
        draft: 0,
    };
    let id = DraftId::New(0);
    reader.on(Event::Shown(Opened::At(from.clone())));
    reader.on(Event::Typed(id.clone(), "mine".into()));
    reader.on(Event::Save(id.clone()));
    reader.on(Event::DocumentMade(id.clone(), doc(7)));
    reader.open_and_read(
        Destination::Datum {
            drawer: drawer(2),
            doc: doc(7),
            key: main_note(),
            pin: None,
        },
        2,
        "theirs",
    );
    assert_eq!(
        reader.on(Event::Saved(id, Err(BrowseError::Conflict))),
        vec![Effect::Settle { from, to: at(7) }]
    );
    assert!(reader.state.open_draft().is_none());
    reader.open_and_read(at(7), 2, "theirs");
    let (id, draft) = reader.state.open_draft().unwrap();
    assert_eq!(id, DraftId::Note(drawer(1), doc(7), main_note()));
    assert_eq!(draft.text, "mine");
    assert_eq!(draft.problem, Some(BrowseError::Conflict));
}

/// A save names the version the edit began from. When that is no longer the note's, nothing is
/// written, the text stays, and only an explicit choice writes over what was found.
#[test]
fn a_conflict_keeps_the_text_and_replaces_only_when_told_to() {
    let mut reader = Reader::default();
    reader.open_and_read(at(1), 1, "one");
    reader.on(Event::Edit);
    let id = DraftId::Note(drawer(1), doc(1), main_note());
    reader.on(Event::Typed(id.clone(), "mine".to_owned()));
    let base_of = |effects: &[Effect]| match effects {
        [Effect::Save { base, value, .. }] => (base.clone(), value["value"].clone()),
        other => panic!("one save, not {other:?}"),
    };
    let effects = reader.on(Event::Save(id.clone()));
    assert_eq!(base_of(&effects), (version(1), "mine".into()));
    // A second press while the first is under way is not a second write.
    assert!(reader.on(Event::Save(id.clone())).is_empty());

    let again = reads(&reader.on(Event::Saved(id.clone(), Err(BrowseError::Conflict))));
    reader.on(Event::Read {
        generation: again[0],
        result: Ok(read(4, "theirs")),
    });
    let draft = &reader.state.drafts[&id];
    assert_eq!(draft.text, "mine");
    assert_eq!(draft.problem, Some(BrowseError::Conflict));
    // Trying the plain save again would conflict again: it still names the version it began from.
    let effects = reader.on(Event::Replace(id.clone()));
    assert_eq!(base_of(&effects), (version(4), "mine".into()));
    reader.on(Event::Saved(id, Ok(())));
    assert!(reader.state.drafts.is_empty());
}

/// `PutDoc` is not deduplicated by the node, so once it has answered every further attempt has to
/// write to the document it made.
#[test]
fn a_new_note_is_retried_in_the_document_that_was_made_for_it() {
    let mut reader = Reader::default();
    let place = Destination::NewNote {
        drawer: drawer(1),
        draft: 0,
    };
    reader.on(Event::Shown(Opened::At(place.clone())));
    let id = DraftId::New(0);
    reader.on(Event::Typed(id.clone(), "fresh".to_owned()));
    let made_in = |effects: &[Effect]| match effects {
        [Effect::Save { doc, base, .. }] => {
            assert_eq!(*base, DatumVersion::default(), "it may only create");
            doc.clone()
        }
        other => panic!("one save, not {other:?}"),
    };
    assert_eq!(made_in(&reader.on(Event::Save(id.clone()))), None);
    reader.on(Event::DocumentMade(id.clone(), doc(7)));
    let lost = Event::Saved(id.clone(), Err(BrowseError::Node("gone".to_owned())));
    assert!(reader.on(lost).is_empty());
    assert_eq!(made_in(&reader.on(Event::Save(id.clone()))), Some(doc(7)));

    // Written: the place it was written on is the note's from here on, and it is read there.
    let effects = reader.on(Event::Saved(id, Ok(())));
    assert_eq!(
        effects[0],
        Effect::Settle {
            from: place,
            to: at(7),
        }
    );
    assert_eq!(reads(&effects).len(), 1);
    assert_eq!(reader.state.opened, Opened::At(at(7)));
    assert!(reader.state.drafts.is_empty());
}

/// The node lists drawers by id, and an id is random. The default drawer leads whatever the others'
/// came out as, and they keep the node's order.
#[test]
fn the_default_drawer_is_listed_first_and_the_nodes_own_not_at_all() {
    let view = |name| DrawerView {
        drawer: drawer(name),
        title: None,
        standing: Standing::Owner,
        permitted: Default::default(),
        realm_default: name == 3,
        system: name == 5,
        docs: Vec::new(),
    };
    let (state, effects) = State::default().next(Event::Shown(Opened::Nothing));
    let [Effect::ListDrawers { generation }] = effects[..] else {
        panic!("the list is not what is asked for: {effects:?}");
    };
    let (state, _) = state.next(Event::DrawersListed {
        generation,
        result: Ok(vec![view(1), view(2), view(3), view(4), view(5)]),
    });
    let listed: Vec<_> = state
        .drawers
        .ready()
        .unwrap()
        .iter()
        .map(|view| view.drawer)
        .collect();
    assert_eq!(listed, [3, 1, 2, 4].map(drawer));
}

fn managed_drawer(drawer: DrawerId) -> DrawerView {
    use KnownInviteGrantRole as Role;
    DrawerView {
        drawer,
        title: None,
        // A manager need not be an owner and may grant, but not remove, another manager.
        standing: Standing::Member {
            level: MemberLevel::Edit,
        },
        permitted: Permitted {
            edit: true,
            publish: true,
            grant: vec![
                Role::MemberRead,
                Role::MemberEdit,
                Role::Curator,
                Role::MemberManager,
            ],
            remove: vec![Role::MemberRead, Role::MemberEdit, Role::Curator],
        },
        realm_default: false,
        system: false,
        docs: Vec::new(),
    }
}

#[test]
fn invite_note_publishes_a_title_only_when_explicitly_entered() {
    for title in [None, Some("Oak")] {
        let mut reader = Reader::default();
        reader.show_drawer(managed_drawer(drawer(1)));
        if let Some(title) = title {
            reader.on(Event::SetInviteTitle(title.into()));
        }
        reader.on(Event::SetInviteNote("Join us".into()));
        let effects = reader.on(Event::CreateInvite { drawer: drawer(1) });
        assert_eq!(
            effects,
            vec![Effect::IssueInvite {
                generation: reader.state.people.creating_invite.unwrap(),
                drawer: drawer(1),
                grant_role: KnownInviteGrantRole::Curator,
                title: title.map(String::from),
                summary: Some("Join us".into()),
            }]
        );
    }
}

/// Opening an invite URL at launch previews it in the Join sheet without ever submitting a bid
/// automatically; only an explicit `SubmitJoinBid` submits the request.
#[test]
fn initial_invite_previews_without_auto_submitting_a_bid() {
    let mut reader = Reader::default();
    let effects = reader.on(Event::OpenInitialInvite("u-test-token".to_owned()));
    assert!(effects.contains(&Effect::ShowJoin));
    let open_gen = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::OpenInvite { generation, link } => {
                assert_eq!(link, "u-test-token");
                Some(*generation)
            }
            _ => None,
        })
        .expect("opening an initial invite previews it");
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::SubmitInviteBid { .. })),
        "initial invite must never auto-submit a bid: {effects:?}"
    );
    assert!(reader.state.join.opening);

    let opened = OpenedInvite {
        invite_drawer: drawer(9),
        invite_doc: doc(9),
        invite: InvitePreview {
            kind: InviteKind::DrawerInvite,
            status: InviteDocStatus::Open,
            notice: InviteNotice {
                title: Some("Demo notes".to_owned()),
                summary: Some("Editable drawer".to_owned()),
                extra: Default::default(),
            },
            expires_at: None,
        },
    };
    reader.on(Event::InviteOpened {
        generation: open_gen,
        result: Ok(Box::new(opened)),
    });
    assert!(!reader.state.join.opening);
    assert!(reader.state.join.preview.as_ref().unwrap().is_ok());

    reader.on(Event::JoinNameTyped("Bob".to_owned()));
    let effects = reader.on(Event::SubmitJoinBid);
    assert_eq!(
        effects,
        vec![Effect::SubmitInviteBid {
            link: "u-test-token".to_owned(),
            bidder: Bidder::Profile {
                name: Some("Bob".to_owned())
            },
        }]
    );
    reader.on(Event::JoinBidSubmitted(Ok(SubmittedInviteBid {
        invite_drawer: drawer(9),
        invite_realm: drawer(10),
        bid_doc: doc(10),
        offered_group: GroupKey([10; 32]),
    })));
    assert!(reader.state.join.submitted.is_some());
    assert!(!reader.state.join.submitting);

    reader.on(Event::ResetJoin);
    assert!(reader.state.join.link.is_empty());
    assert!(reader.state.join.submitted.is_none());
}

/// A request goes out with this node's profile, named the first time, unless a name for the one
/// drawer was asked for. Leaving the name out makes no profile.
#[test]
fn a_join_request_is_from_the_nodes_own_profile_unless_a_name_is_stated() {
    let profile = |name: Option<&str>| OwnProfile {
        did: "did:key:zBob".to_owned(),
        doc: doc(3),
        display_name: name.map(str::to_owned),
        description: None,
    };
    let some = |name: &str| Some(name.to_owned());
    for (held, join_as, typed, bidder) in [
        (None, JoinAs::Profile, "", Bidder::Stated { name: None }),
        (
            None,
            JoinAs::Profile,
            " Bob ",
            Bidder::Profile { name: some("Bob") },
        ),
        (
            None,
            JoinAs::Stated,
            "Bob",
            Bidder::Stated { name: some("Bob") },
        ),
        (
            Some(profile(None)),
            JoinAs::Profile,
            "",
            Bidder::Profile { name: None },
        ),
        // What was typed before the profile arrived does not rename it.
        (
            Some(profile(Some("Robert"))),
            JoinAs::Profile,
            "Bob",
            Bidder::Profile { name: None },
        ),
        (
            Some(profile(Some("Robert"))),
            JoinAs::Stated,
            "Bob",
            Bidder::Stated { name: some("Bob") },
        ),
    ] {
        let mut reader = Reader::default();
        reader.on(Event::JoinLinkTyped("u-test-token".to_owned()));
        let effects = reader.on(Event::PreviewInvite);
        assert!(effects.contains(&Effect::LoadProfile), "{effects:?}");
        reader.on(Event::ProfileLoaded(Ok(held)));
        reader.on(Event::JoinAs(join_as));
        reader.on(Event::JoinNameTyped(typed.to_owned()));
        assert_eq!(
            reader.on(Event::SubmitJoinBid),
            vec![Effect::SubmitInviteBid {
                link: "u-test-token".to_owned(),
                bidder,
            }]
        );
    }
}

fn pending_invite() -> InviteView {
    InviteView {
        invite_drawer: drawer(9),
        invite_doc: doc(9),
        kind: InviteKind::DrawerInvite,
        grant_role: InviteGrantRole::Curator,
        status: InviteRecordStatus::Open,
        created_by: GroupKey([1; 32]),
        created_at: serde_json::from_value(serde_json::json!("1970-01-01T00:00:00Z")).unwrap(),
        expires_at: None,
        admitted_count: 0,
        pending_bids: vec![InviteBidView {
            invite_realm: drawer(11),
            bid_doc: doc(11),
            offered_group: GroupKey([11; 32]),
            display_name: Some("Alice".to_owned()),
            verification: VerificationStatus::Unavailable,
            identity: None,
        }],
        admissions: Vec::new(),
    }
}

#[test]
fn demotion_hides_loaded_requests_and_late_invites_cannot_restore_management() {
    let mut reader = Reader::default();
    let d = drawer(1);
    let mut view = managed_drawer(d);
    let generation = reader.show_drawer(view.clone());
    assert!(reader.state.can_manage_drawer(d));
    assert_eq!(reader.state.invites_for(d), InvitesLoad::Loading);
    assert_eq!(reader.on(Event::OpenInviteSheet), vec![Effect::ShowInvite]);
    let loaded = Event::InvitesUpdated {
        drawer: d,
        result: Ok(vec![pending_invite()]),
    };
    reader.on(loaded.clone());
    assert_eq!(reader.state.total_pending_requests(), 1);

    // Standing and the open drawer stay the same; only the caller's permissions changed.
    view.permitted.grant.clear();
    view.permitted.remove.clear();
    let effects = reader.on(Event::DrawersListed {
        generation,
        result: Ok(vec![view]),
    });
    assert_eq!(effects, vec![Effect::WatchInvites(vec![])]);
    reader.on(loaded);
    assert!(!reader.state.can_manage_drawer(d));
    assert_eq!(reader.state.invites_for(d), InvitesLoad::NotManager);
    assert!(reader.state.all_pending_requests().is_empty());
    assert_eq!(reader.state.pending_count_for(d), 0);
    assert_eq!(reader.state.total_pending_requests(), 0);
    for event in [
        Event::OpenInviteSheet,
        Event::CreateInvite { drawer: d },
        Event::ManageInvite {
            drawer: d,
            action: InviteAction::Close {
                invite_drawer: drawer(9),
            },
        },
        Event::FetchProfile {
            drawer: d,
            proxy: GroupKey([11; 32]),
        },
        Event::RemoveMember {
            drawer: d,
            who: GroupKey([7; 32]),
            standing: MemberStanding::Curator,
        },
    ] {
        assert!(reader.on(event).is_empty());
    }
    assert!(!reader.state.people.busy && reader.state.people.creating_invite.is_none());
}

#[test]
fn refresh_reacquires_a_failed_invite_feed_without_a_permission_change() {
    let mut reader = Reader::default();
    let d = drawer(1);
    reader.show_drawer(managed_drawer(d));
    reader.on(Event::InvitesUpdated {
        drawer: d,
        result: Err(BrowseError::Node("offline".into())),
    });
    assert!(matches!(
        reader.state.invites_for(d),
        InvitesLoad::Failed(_)
    ));
    assert!(
        reader
            .on(Event::Refresh)
            .contains(&Effect::WatchInvites(vec![d]))
    );
    assert_eq!(reader.state.invites_for(d), InvitesLoad::Loading);
    reader.on(Event::InvitesUpdated {
        drawer: d,
        result: Ok(vec![pending_invite()]),
    });
    assert_eq!(reader.state.pending_count_for(d), 1);
    assert!(
        !reader
            .on(Event::Refresh)
            .contains(&Effect::WatchInvites(vec![d]))
    );
}

#[test]
fn regranting_management_does_not_reopen_an_old_invite_request() {
    let mut reader = Reader::default();
    let d = drawer(1);
    let mut view = managed_drawer(d);
    let generation = reader.show_drawer(view.clone());
    reader.on(Event::CreateInvite { drawer: d });
    let stale = reader.state.people.creating_invite.unwrap();
    view.permitted.grant.clear();
    reader.on(Event::DrawersListed {
        generation,
        result: Ok(vec![view]),
    });
    reader.on(Event::DrawersListed {
        generation,
        result: Ok(vec![managed_drawer(d)]),
    });
    reader.on(Event::CreateInvite { drawer: d });
    let current = reader.state.people.creating_invite.unwrap();
    assert_ne!(current, stale);
    reader.on(Event::InviteCreated(stale, Err(BrowseError::Denied)));
    assert_eq!(reader.state.people.creating_invite, Some(current));
    assert_eq!(reader.state.people.error, None);
}

#[test]
fn issuing_admitting_and_removing_check_the_particular_role() {
    use KnownInviteGrantRole as Role;
    let mut reader = Reader::default();
    let d = drawer(1);
    let mut view = managed_drawer(d);
    view.permitted.grant.retain(|role| *role != Role::Curator);
    reader.show_drawer(view);
    assert!(reader.on(Event::CreateInvite { drawer: d }).is_empty());
    reader.on(Event::SetInviteRole(Role::MemberRead));
    assert!(matches!(
        reader.on(Event::CreateInvite { drawer: d })[..],
        [Effect::IssueInvite {
            grant_role: Role::MemberRead,
            ..
        }]
    ));
    assert!(
        reader
            .on(Event::RemoveMember {
                drawer: d,
                who: GroupKey([7; 32]),
                standing: MemberStanding::MemberManager,
            })
            .is_empty()
    );
    reader.on(Event::InvitesUpdated {
        drawer: d,
        result: Ok(vec![pending_invite()]),
    });
    assert!(!reader.state.pending_requests_for(d)[0].can_admit);
    let admit = |grant_role| Event::ManageInvite {
        drawer: d,
        action: InviteAction::AdmitBid {
            invite_drawer: drawer(9),
            invite_realm: drawer(11),
            grant_role,
        },
    };
    assert!(reader.on(admit(None)).is_empty());
    assert!(reader.on(admit(Some(Role::Relay))).is_empty());
    assert!(matches!(
        reader.on(admit(Some(Role::MemberRead)))[..],
        [Effect::ManageInvite { .. }]
    ));
    reader.on(Event::InviteManaged(Ok(())));
    // Declining and closing don't grant the invite's role.
    for action in [
        InviteAction::RejectBid {
            invite_drawer: drawer(9),
            invite_realm: drawer(11),
        },
        InviteAction::Close {
            invite_drawer: drawer(9),
        },
    ] {
        assert!(matches!(
            reader.on(Event::ManageInvite { drawer: d, action })[..],
            [Effect::ManageInvite { .. }]
        ));
        reader.on(Event::InviteManaged(Ok(())));
    }
}

/// Pending join requests across every managed drawer are watched and aggregated, and admitting or
/// declining clears the busy flag and returns from `BidDetail` to `Overview`.
#[test]
fn pending_join_requests_aggregate_across_managed_drawers() {
    let mut reader = Reader::default();
    let d1 = drawer(1);
    let d2 = drawer(2);
    let effects = reader.on(Event::Shown(Opened::Nothing));
    let [Effect::ListDrawers { generation }] = effects[..] else {
        panic!("expected ListDrawers: {effects:?}");
    };
    let effects = reader.on(Event::DrawersListed {
        generation,
        result: Ok(vec![managed_drawer(d1), managed_drawer(d2)]),
    });
    assert!(effects.contains(&Effect::WatchInvites(vec![d1, d2])));
    reader.on(Event::InvitesUpdated {
        drawer: d2,
        result: Ok(vec![pending_invite()]),
    });
    assert_eq!(reader.state.total_pending_requests(), 1);
    assert_eq!(reader.state.pending_count_for(d2), 1);
    assert_eq!(reader.state.pending_count_for(d1), 0);
    assert!(reader.state.pending_requests_for(d2)[0].can_admit);
    assert!(matches!(
        reader.state.invites_for(d2),
        InvitesLoad::Ready(_)
    ));

    // Looking at a request is what fetches its profile, once at a time.
    let look = Event::PeopleOpenBid {
        invite_drawer: drawer(9),
        invite_realm: drawer(11),
    };
    let proxy = GroupKey([11; 32]);
    let fetch = Effect::FetchProfile { drawer: d2, proxy };
    assert_eq!(reader.on(look.clone()), vec![fetch.clone()]);
    assert_eq!(reader.on(look), vec![]);
    assert!(matches!(
        reader.state.people.view,
        PeopleView::BidDetail { .. }
    ));
    reader.on(Event::ProfileFetched {
        proxy,
        result: Ok(()),
    });
    let again = Event::FetchProfile { drawer: d2, proxy };
    assert_eq!(reader.on(again), vec![fetch]);

    let effects = reader.on(Event::ManageInvite {
        drawer: d2,
        action: InviteAction::AdmitBid {
            invite_drawer: drawer(9),
            invite_realm: drawer(11),
            grant_role: None,
        },
    });
    assert!(reader.state.people.busy);
    assert!(matches!(effects[..], [Effect::ManageInvite { .. }]));
    reader.on(Event::InviteManaged(Ok(())));
    assert!(!reader.state.people.busy);
    assert_eq!(reader.state.people.view, PeopleView::Overview);
}

/// Creating an invite link defaults to `Curator`, copies its URL on request, and removing a member
/// or dismissing a lapsed drawer updates state cleanly.
#[test]
fn invite_creation_member_removal_and_lapsed_dismissal_transitions() {
    let mut reader = Reader::default();
    let d1 = drawer(1);
    reader.show_drawer(managed_drawer(d1));
    let effects = reader.on(Event::CreateInvite { drawer: d1 });
    let generation = reader.state.people.creating_invite.unwrap();
    assert_eq!(
        effects,
        vec![Effect::IssueInvite {
            generation,
            drawer: d1,
            grant_role: KnownInviteGrantRole::Curator,
            title: None,
            summary: None,
        }]
    );
    reader.on(Event::InviteCreated(
        generation,
        Ok(IssuedInvite {
            invite_drawer: drawer(8),
            invite_doc: doc(8),
            invite_link: "u-bare".to_owned(),
            invite_url: Some("https://demo.example/invite-unstable#u-bare".to_owned()),
        }),
    ));
    let effects = reader.on(Event::CopyInviteLink);
    assert_eq!(
        effects,
        vec![Effect::CopyText(
            "https://demo.example/invite-unstable#u-bare".to_owned()
        )]
    );
    assert!(reader.state.people.copied_invite);

    let who = GroupKey([7; 32]);
    reader.on(Event::PeopleOpenMember(who));
    let effects = reader.on(Event::RemoveMember {
        drawer: d1,
        who,
        standing: MemberStanding::Curator,
    });
    assert_eq!(
        effects,
        vec![Effect::RemoveMember {
            drawer: d1,
            who,
            standing: MemberStanding::Curator,
        }]
    );
    reader.on(Event::MemberRemoved(Ok(())));
    assert_eq!(reader.state.people.view, PeopleView::Overview);

    // Dismissing the currently opened lapsed drawer returns to the drawer list.
    reader.on(Event::Shown(Opened::At(Destination::Drawer(d1))));
    let effects = reader.on(Event::DismissDrawer(d1));
    assert_eq!(effects, vec![Effect::DismissDrawer(d1)]);
    assert_eq!(reader.state.dismissing, Some(d1));
    let effects = reader.on(Event::DrawerDismissed(d1, Ok(())));
    assert_eq!(reader.state.dismissing, None);
    assert_eq!(effects, vec![Effect::ShowList]);
}
