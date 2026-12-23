//! [`State::next`] alone: every order of answers, with no node and no renderer.

use crate::browser::BrowseError;
use crate::browser::Coverage;
use crate::browser::document::DocumentRead;
use crate::browser::document::main_note;
use crate::browser::document::note_value;
use crate::browser::route::Destination;
use crate::browser::route::Routes;
use crate::browser::state::Board;
use crate::browser::state::DraftId;
use crate::browser::state::Effect;
use crate::browser::state::Event;
use crate::browser::state::Load;
use crate::browser::state::NoteRow;
use crate::browser::state::Opened;
use crate::browser::state::State;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;
use std::rc::Rc;

fn drawer(name: u8) -> DrawerRef {
    DrawerRef {
        drawer: DrawerId::new(GroupKey([name; 32])),
        descriptor: DocId::new([name; 32]),
    }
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
    let id = DraftId::Note(doc(1), main_note());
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
    let id = DraftId::Note(doc(1), main_note());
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

/// A save names the version the edit began from. When that is no longer the note's, nothing is
/// written, the text stays, and only an explicit choice writes over what was found.
#[test]
fn a_conflict_keeps_the_text_and_replaces_only_when_told_to() {
    let mut reader = Reader::default();
    reader.open_and_read(at(1), 1, "one");
    reader.on(Event::Edit);
    let id = DraftId::Note(doc(1), main_note());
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
fn the_default_drawer_is_listed_first() {
    let view = |name| DrawerView {
        drawer: drawer(name),
        standing: Standing::Owner,
        realm_default: name == 3,
        docs: Vec::new(),
    };
    let (state, effects) = State::default().next(Event::Shown(Opened::Nothing));
    let [Effect::ListDrawers { generation }] = effects[..] else {
        panic!("the list is not what is asked for: {effects:?}");
    };
    let (state, _) = state.next(Event::DrawersListed {
        generation,
        result: Ok(vec![view(1), view(2), view(3), view(4)]),
    });
    let listed: Vec<_> = state
        .drawers
        .ready()
        .unwrap()
        .iter()
        .map(|view| view.drawer.clone())
        .collect();
    assert_eq!(listed, [3, 1, 2, 4].map(drawer));
}
