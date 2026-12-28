//! A drawer's listing, one test and one selection, constrained to a single kind.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use serde_json::Value;
use serde_json::json;

use super::doc;
use super::drawer;
use super::list;
use super::notes;
use super::tiles;
use super::with;
use crate::Note;
use crate::Presentation;
use crate::Query;
use crate::presentation::Layout;
use crate::presentation::ResolvedView;
use crate::presentation::RowText;
use crate::presentation::ViewError;
use crate::query::QueryError;
use crate::query::Set;

fn lower(value: &Value, bound: DrawerId) -> Result<(Predicate, DatumSelection), QueryError> {
    serde_json::from_value::<Query>(value.clone())
        .unwrap()
        .lower(bound)
}

fn resolve(value: &Value, document: &DocId) -> Result<ResolvedView, ViewError> {
    serde_json::from_value::<Presentation>(value.clone())
        .unwrap()
        .resolve(document)
}

fn note() -> DatumTag {
    DatumTag::new(Note::ID).unwrap()
}

fn key(text: &str) -> DatumKey {
    text.parse().unwrap()
}

fn unsupported(id: &str) -> QueryError {
    QueryError::Unsupported(format!("org.example.daytxt.{id}"))
}

/// The poll for documents listed in `drawer` that pass `test`. The drawer is named by its node's
/// key.
fn poll(
    drawer: DrawerId,
    test: Predicate,
    tags: &[DatumTag],
    keys: &[DatumKey],
) -> (Predicate, DatumSelection) {
    (
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: DocId::new(drawer.node().0),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                test,
            ],
        },
        DatumSelection::Of {
            tags: tags.iter().cloned().collect(),
            keys: keys.iter().cloned().collect(),
        },
    )
}

/// The values the shell writes are the ones the ADRs document, at the keys they document, and
/// both presentations lead back to the one query.
#[test]
fn the_shell_definitions_are_the_documented_values() {
    for (built, documented) in [
        (serde_json::to_value(Query::notes()).unwrap(), notes()),
        (serde_json::to_value(Presentation::list()).unwrap(), list()),
        (
            serde_json::to_value(Presentation::tiles()).unwrap(),
            tiles(),
        ),
    ] {
        assert_eq!(built, documented);
    }
    for (at, tag, slot) in [
        (Query::NOTES, Query::ID, "notes"),
        (Presentation::LIST, Presentation::ID, "list"),
        (Presentation::TILES, Presentation::ID, "tiles"),
    ] {
        assert_eq!(key(at), DatumKey::from_text(tag, slot).unwrap());
    }

    let holder = doc(7);
    let query = DatumReference::new(ReferenceDocId::Concrete(holder.clone()), key(Query::NOTES));
    assert_eq!(
        resolve(&list(), &holder),
        Ok(ResolvedView {
            query: query.clone(),
            layout: Layout::List {
                label: RowText::Identity,
                detail: Some(RowText::Key),
            },
        })
    );
    assert_eq!(
        resolve(&tiles(), &holder),
        Ok(ResolvedView {
            query,
            layout: Layout::Tiles {
                label: RowText::Identity,
            },
        })
    );
}

#[test]
fn themes_round_trip_and_the_two_evaluators_cannot_query_each_others_kinds() {
    super::codec_round_trip::<crate::Theme>(&json!({
        "$type": "org.example.daytxt.theme", "version": 1,
        "title": "Ink", "css": "body { color: #123; }", "future": {"palette": [1,2]}
    }));
    let bound = drawer(1);
    let tag = DatumTag::new("org.example.daytxt.theme").unwrap();
    let mut themes = notes();
    themes["steps"][1]["test"]["tag"] = json!(tag);
    themes["steps"][2]["tags"] = json!([tag]);
    super::codec_round_trip::<Query>(&themes);
    assert_eq!(serde_json::to_value(Query::themes()).unwrap(), themes);
    assert_eq!(
        Query::themes().lower_themes(bound),
        Ok(poll(
            bound,
            Predicate::HasTag { tag: tag.clone() },
            std::slice::from_ref(&tag),
            &[]
        ))
    );
    assert_eq!(Query::themes().lower(bound), Err(QueryError::Kind(tag)));
    assert_eq!(
        Query::notes().lower_themes(bound),
        Err(QueryError::Kind(note()))
    );
    for (path, value) in [
        ("/steps/1/test/tag", json!(Note::ID)),
        ("/steps/2/tags", json!([crate::Theme::ID, Note::ID])),
        ("/steps/2/keys", json!(["org.example.note/main"])),
    ] {
        let query: Query = serde_json::from_value(with(themes.clone(), path, value)).unwrap();
        assert_eq!(query.lower_themes(bound), Err(QueryError::Kind(note())));
    }
}

#[test]
fn a_query_lowers_to_one_poll_of_the_drawer_it_is_opened_through() {
    let (a, b) = (drawer(1), drawer(2));
    let has_note = Predicate::HasTag { tag: note() };
    let main = key("org.example.note/main");
    let has_main = Predicate::HasKey { key: main.clone() };
    let filter_main = with(
        notes(),
        "/steps/1/test",
        json!({"$type": "org.example.daytxt.hasKey", "key": "org.example.note/main"}),
    );

    // `here` follows whichever drawer opened it.
    assert_eq!(
        lower(&notes(), a),
        Ok(poll(a, has_note.clone(), &[note()], &[]))
    );
    assert_eq!(
        lower(&notes(), b),
        Ok(poll(b, has_note.clone(), &[note()], &[]))
    );
    // A filter on `main` chooses documents; their other slots still come back.
    assert_eq!(
        lower(&filter_main, a),
        Ok(poll(a, has_main.clone(), &[note()], &[]))
    );
    let only_main = json!({
        "$type": "org.example.daytxt.datums", "tags": [], "keys": ["org.example.note/main"],
    });
    assert_eq!(
        lower(&with(filter_main, "/steps/2", only_main), a),
        Ok(poll(a, has_main, &[], &[main]))
    );
    // A fixed drawer is the same poll, through that drawer only. A stored descriptor
    // is no part of which drawer that is.
    for fixed in [
        json!({"drawer": a}),
        json!({"drawer": a, "descriptor": doc(101)}),
    ] {
        let fixed = with(
            notes(),
            "/from",
            json!({
                "$type": "org.example.daytxt.drawers",
                "refs": [fixed],
            }),
        );
        assert_eq!(
            lower(&fixed, a),
            Ok(poll(a, has_note.clone(), &[note()], &[]))
        );
        assert_eq!(lower(&fixed, b), Err(QueryError::OtherDrawer));
    }
}

/// An unknown field is an annotation: carried, and no part of what the query means.
#[test]
fn an_unknown_field_does_not_change_the_poll() {
    let mut query = notes();
    query["description"] = json!("by a newer writer");
    query["steps"][1]["test"]["why"] = json!("a note on the test");
    assert_eq!(lower(&query, drawer(1)), lower(&notes(), drawer(1)));
}

#[test]
fn a_query_outside_the_profile_is_refused_not_broadened() {
    let (a, b) = (drawer(1), drawer(2));
    let steps = |steps: &[Value]| with(notes(), "/steps", json!(steps));
    let known = notes()["steps"].as_array().unwrap().clone();
    let [listed, filter, datums] = known.as_slice() else {
        unreachable!()
    };
    let from = |refs: Value| {
        with(
            notes(),
            "/from",
            json!({"$type": "org.example.daytxt.drawers", "refs": refs}),
        )
    };
    let at = |drawer: DrawerId| json!({"drawer": drawer});
    let secret = DatumTag::new("org.example.secret").unwrap();
    let step_input = |step, takes, given| QueryError::StepInput { step, takes, given };
    let test = |test: Value| with(notes(), "/steps/1/test", test);
    let select = |tags: Value, keys: Value| {
        with(
            notes(),
            "/steps/2",
            json!({"$type": "org.example.daytxt.datums", "tags": tags, "keys": keys}),
        )
    };
    for (query, refused) in [
        (with(notes(), "/version", json!(2)), QueryError::Version(2)),
        // Carried members this build has no meaning for, at each place one can be.
        (
            with(
                notes(),
                "/from",
                json!({"$type": "org.example.daytxt.bound", "empty": true}),
            ),
            unsupported("bound"),
        ),
        (
            steps(&[
                listed.clone(),
                json!({"$type": "org.example.daytxt.documents", "empty": true}),
            ]),
            unsupported("documents"),
        ),
        (
            test(json!({
                "$type": "org.example.daytxt.not",
                "term": {"$type": "org.example.daytxt.hasTag", "tag": "org.example.note"},
            })),
            unsupported("not"),
        ),
        // Paths that do not type, or end somewhere else than on datums.
        (steps(&[]), QueryError::Result(Set::Drawers)),
        (
            steps(&[listed.clone(), filter.clone()]),
            QueryError::Result(Set::Documents),
        ),
        (
            steps(&[filter.clone(), datums.clone()]),
            step_input(0, Set::Documents, Set::Drawers),
        ),
        (
            steps(&[
                listed.clone(),
                filter.clone(),
                datums.clone(),
                listed.clone(),
            ]),
            step_input(3, Set::Drawers, Set::Datums),
        ),
        // Well-typed paths with no single indexed poll here.
        (steps(&[listed.clone(), datums.clone()]), QueryError::Path),
        (
            steps(&[
                listed.clone(),
                filter.clone(),
                filter.clone(),
                datums.clone(),
            ]),
            QueryError::Path,
        ),
        // Every kind the query names, whether it decides a match or is returned.
        (
            test(json!({"$type": "org.example.daytxt.hasTag", "tag": secret})),
            QueryError::Kind(secret.clone()),
        ),
        (
            test(json!({"$type": "org.example.daytxt.hasKey", "key": "org.example.secret/main"})),
            QueryError::Kind(secret.clone()),
        ),
        (
            select(json!(["org.example.note", secret]), json!([])),
            QueryError::Kind(secret.clone()),
        ),
        (
            select(json!([]), json!(["org.example.secret/main"])),
            QueryError::Kind(secret.clone()),
        ),
        (select(json!([]), json!([])), QueryError::NothingSelected),
        // Drawers the query was not opened through, alone or beside the one it was.
        (from(json!([])), QueryError::NoDrawer),
        (from(json!([at(b)])), QueryError::OtherDrawer),
        (from(json!([at(a), at(b)])), QueryError::OtherDrawer),
        (
            from(json!([{"drawer": b, "descriptor": doc(101)}])),
            QueryError::OtherDrawer,
        ),
    ] {
        assert_eq!(lower(&query, a), Err(refused), "{query}");
    }
}

#[test]
fn a_presentation_keeps_the_document_and_heads_it_pins() {
    let head = big_cabinet_core::reference::head_text(&automerge::ChangeHash([9; 32]));
    let named = doc(3);
    let source = |reference: String, pin: &Value| {
        let mut source = json!({"ref": reference});
        if !pin.is_null() {
            source["heads"] = pin.clone();
        }
        with(list(), "/source", source)
    };
    for (query, pin, document, heads) in [
        ("self".to_owned(), json!([head]), doc(7), vec![[9; 32]]),
        (named.to_string(), Value::Null, named.clone(), vec![]),
    ] {
        let view = source(
            format!("dtxt:datum:{query}/org.example.daytxt.query/notes"),
            &pin,
        );
        assert_eq!(
            resolve(&view, &doc(7)).unwrap().query,
            DatumReference::new(ReferenceDocId::Concrete(document), key(Query::NOTES))
                .pinned(heads.into_iter().map(automerge::ChangeHash))
        );
    }
}

#[test]
fn a_presentation_this_build_cannot_show_is_refused() {
    let label = list()["bindings"][0].clone();
    let detail = list()["bindings"][1].clone();
    let bind = |view: Value, bindings: &[&Value]| with(view, "/bindings", json!(bindings));
    let preview = json!({"role": "preview", "via": label["via"]});
    let title = json!({
        "role": "label",
        "via": {"$type": "org.example.daytxt.intxtTitle", "key": "org.example.intxt.title/main"},
    });
    let source = |reference: &str| with(list(), "/source/ref", json!(reference));
    for (view, refused) in [
        (with(list(), "/version", json!(2)), ViewError::Version(2)),
        (
            with(list(), "/contract", json!("org.example.daytxt.list.v2")),
            ViewError::Contract("org.example.daytxt.list.v2".to_owned()),
        ),
        (
            source("dtxt:datum:self/org.example.note/main"),
            ViewError::SourceKind(note()),
        ),
        (
            source("dtxt:datum:self/org.example.daytxt.query/notes#steps/1"),
            ViewError::SourceFragment,
        ),
        (bind(list(), &[]), ViewError::NoLabel),
        (bind(list(), &[&detail]), ViewError::NoLabel),
        (
            bind(list(), &[&label, &detail, &label]),
            ViewError::BoundTwice("label"),
        ),
        (
            bind(list(), &[&detail, &detail, &label]),
            ViewError::BoundTwice("detail"),
        ),
        // A role of the other layout, and one of neither.
        (
            bind(tiles(), &[&label, &detail]),
            ViewError::Role("detail".to_owned()),
        ),
        (
            bind(tiles(), &[&label, &preview]),
            ViewError::Role("preview".to_owned()),
        ),
        (
            bind(list(), &[&title]),
            ViewError::Property("org.example.daytxt.intxtTitle".to_owned()),
        ),
    ] {
        assert_eq!(resolve(&view, &doc(7)), Err(refused), "{view}");
    }
    // `detail` is a list's to leave out.
    assert_eq!(
        resolve(&bind(list(), &[&label]), &doc(7)).unwrap().layout,
        Layout::List {
            label: RowText::Identity,
            detail: None,
        }
    );
}
