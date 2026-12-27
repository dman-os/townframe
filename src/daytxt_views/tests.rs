use big_cabinet_core::DocId;
use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::CompiledSchema;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Stored;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_atomic;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use serde_json::json;

use crate::Note;
use crate::Presentation;
use crate::Query;
use crate::UNIVERSE;

mod local_profile;
mod location;
mod navigation;

/// The query of ADR 090 §2, as written there.
fn notes() -> Value {
    json!({
        "$type": "org.example.daytxt.query",
        "version": 1,
        "from": {"$type": "org.example.daytxt.here", "empty": true},
        "steps": [
            {"$type": "org.example.daytxt.listed", "empty": true},
            {"$type": "org.example.daytxt.filter",
             "test": {"$type": "org.example.daytxt.hasTag", "tag": "org.example.note"}},
            {"$type": "org.example.daytxt.datums", "tags": ["org.example.note"], "keys": []}
        ]
    })
}

/// The list of ADR 091 §2, as written there.
fn list() -> Value {
    json!({
        "$type": "org.example.daytxt.presentation",
        "version": 1,
        "source": {"ref": "dtxt:datum:self/org.example.daytxt.query/notes"},
        "contract": "org.example.daytxt.list.v1",
        "bindings": [
            {"role": "label", "via": {"$type": "org.example.daytxt.rowIdentity", "empty": true}},
            {"role": "detail", "via": {"$type": "org.example.daytxt.rowKey", "empty": true}}
        ]
    })
}

/// The tiles of ADR 091 §2, as written there.
fn tiles() -> Value {
    json!({
        "$type": "org.example.daytxt.presentation",
        "version": 1,
        "source": {"ref": "dtxt:datum:self/org.example.daytxt.query/notes"},
        "contract": "org.example.daytxt.tiles.v1",
        "bindings": [
            {"role": "label", "via": {"$type": "org.example.daytxt.rowIdentity", "empty": true}}
        ]
    })
}

/// `value` with the member at `pointer` replaced.
fn with(mut value: Value, pointer: &str, member: Value) -> Value {
    *value
        .pointer_mut(pointer)
        .unwrap_or_else(|| panic!("no {pointer}")) = member;
    value
}

fn doc(byte: u8) -> DocId {
    DocId::new([byte; 32])
}

/// A drawer whose node and descriptor are different documents, as a real drawer's are.
fn drawer(byte: u8) -> DrawerRef {
    DrawerRef {
        drawer: DrawerId::new(GroupKey([byte; 32])),
        descriptor: doc(byte + 100),
    }
}

fn admitted_schema(id: &str) -> CompiledSchema {
    let bundle = Bundle::new(&UNIVERSE, Vec::new());
    bundle.validate().unwrap();
    let lexicons = bundle.lexicons().unwrap();
    let lexicon = lexicons.iter().find(|lexicon| lexicon.id == id).unwrap();
    let defs = big_cabinet_core::reference::defs_lexicon();
    let carried: Vec<&Value> = lexicons
        .iter()
        .filter(|other| other.id != id)
        .map(|other| &other.file)
        .chain([&defs])
        .collect();
    bundle
        .validate_lexicon(id, &lexicon.file, &carried)
        .unwrap_or_else(|error| panic!("{id}: {error}"))
}

/// The full chain for one stored value: typed decode and re-encode, schema check, Automerge
/// reconcile, save, load and hydrate, and the same value at the end of each.
fn codec_round_trip<T>(value: &Value)
where
    T: DatumMember + Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let typed: T = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(&typed).unwrap(), *value, "{}", T::ID);
    let schema = admitted_schema(T::ID);
    Stored::check(&schema, value.clone()).unwrap_or_else(|error| panic!("{}: {error}", T::ID));
    let mut document = automerge::Automerge::new();
    reconcile_json_atomic(
        document.transaction(),
        &schema,
        &automerge::ROOT,
        "datum".into(),
        value.clone(),
    )
    .unwrap()
    .commit();
    let restored = automerge::Automerge::load(&document.save()).unwrap();
    let hydrated = hydrate_value(&restored, &automerge::ROOT, "datum".into(), &schema).unwrap();
    assert_eq!(hydrated, *value, "{}", T::ID);
}

/// The kinds a node is given. A change here is a change to what every host accepts.
#[test]
fn every_datum_declares_publishes_and_admits() {
    let ids: Vec<&str> = UNIVERSE
        .datums
        .iter()
        .map(|datum| datum.id.as_str())
        .collect();
    assert_eq!(
        ids,
        [
            "org.example.note",
            "org.example.daytxt.theme",
            "org.example.daytxt.query",
            "org.example.daytxt.here",
            "org.example.daytxt.drawers",
            "org.example.daytxt.listed",
            "org.example.daytxt.filter",
            "org.example.daytxt.hasTag",
            "org.example.daytxt.hasKey",
            "org.example.daytxt.datums",
            "org.example.daytxt.presentation",
            "org.example.daytxt.rowIdentity",
            "org.example.daytxt.rowKey",
            "org.example.daytxt.drawerLocation",
            "org.example.daytxt.documentLocation",
            "org.example.daytxt.datumLocation",
            "org.example.daytxt.viewLocation",
            "org.example.daytxt.toolLocation",
            "org.example.daytxt.profile",
            "org.example.daytxt.table",
            "org.example.daytxt.navigation",
            "org.example.daytxt.entry",
            "org.example.daytxt.view",
        ]
    );
    for id in ids {
        admitted_schema(id);
    }
}

#[test]
fn known_values_survive_storage() {
    codec_round_trip::<Note>(&json!({"$type": "org.example.note", "value": "<h1>Hi</h1>"}));
    codec_round_trip::<Query>(&notes());
    codec_round_trip::<Presentation>(&list());
    codec_round_trip::<Presentation>(&tiles());
    let fixed = drawer(1);
    codec_round_trip::<Query>(&with(
        with(
            notes(),
            "/from",
            json!({
                "$type": "org.example.daytxt.drawers",
                "refs": [{
                    "drawer": fixed.drawer,
                    "descriptor": fixed.descriptor,
                    "label": "as the author knew it",
                }],
            }),
        ),
        "/steps/1/test",
        json!({"$type": "org.example.daytxt.hasKey", "key": "org.example.note/main"}),
    ));
}

/// A definition a newer build wrote survives a read and a write by this one, at every depth.
#[test]
fn unknown_members_fields_and_names_are_carried() {
    let mut query = notes();
    query["description"] = json!("by a newer writer");
    query["from"] = json!({"$type": "org.example.daytxt.bound", "empty": true});
    query["steps"][1]["test"] = json!({
        "$type": "org.example.daytxt.not",
        "term": {"$type": "org.example.daytxt.hasTag", "tag": "org.example.photo"},
    });
    query["steps"][2]["order"] = json!(["capturedAt"]);
    query["steps"]
        .as_array_mut()
        .unwrap()
        .push(json!({"$type": "org.example.daytxt.follow", "edge": "org.example.intxt.bodyOrder"}));
    codec_round_trip::<Query>(&query);

    let mut view = tiles();
    view["contract"] = json!("org.example.daytxt.timeline.v1");
    view["source"]["note"] = json!("a field beside the pin");
    view["bindings"].as_array_mut().unwrap().push(json!({
        "role": "preview",
        "via": {"$type": "org.example.daytxt.thumbnail", "key": "org.example.gallery.preview/small"},
        "crop": "center",
    }));
    codec_round_trip::<Presentation>(&view);
}

#[cfg(feature = "registration")]
mod registration {
    use big_cabinet::SchemaRegistration;
    use big_cabinet::SchemaRegistrationGroup;
    use big_cabinet::SchemaRepo;
    use big_cabinet::SchemaRepoError;
    use big_cabinet_core::datum::DatumMember;
    use serde_json::json;

    use crate::Note;

    /// One group makes every kind writable, none of them twice, and leaves no room for a
    /// cartridge to replace one of them.
    #[test]
    fn a_node_boots_with_each_kind_once() {
        let repo = SchemaRepo::open([crate::registration()]).unwrap();
        for datum in &crate::UNIVERSE.datums {
            repo.require_for_write(&datum.id).unwrap();
            assert!(repo.is_boot_schema(&datum.id), "{}", datum.id);
        }
        let again = SchemaRegistrationGroup::new(
            None,
            [SchemaRegistration::new(
                Note::ID,
                json!({
                    "lexicon": 1,
                    "id": Note::ID,
                    "defs": {"main": {"type": "record", "key": "tid", "record": {
                        "type": "object",
                        "required": ["value"],
                        "properties": {"value": {"type": "string"}}
                    }}}
                }),
            )],
            Vec::new(),
        );
        assert!(matches!(
            repo.register("a cartridge", again),
            Err(SchemaRepoError::DuplicateDatumTag(tag)) if tag == Note::ID
        ));
    }

    /// The presentation's link to its query is a reference the node indexes, and a note still
    /// takes exactly the values the browser host's own schema took.
    #[test]
    fn stored_values_keep_their_meaning_on_a_node() {
        let repo = SchemaRepo::open([crate::registration()]).unwrap();
        assert!(
            repo.reference_tags()
                .contains(&crate::Presentation::ID.to_owned())
        );
        let note = repo.require_for_write(Note::ID).unwrap();
        for (value, accepted) in [
            (json!({"$type": Note::ID, "value": "text"}), true),
            (json!({"value": "text"}), true),
            (json!({"value": "text", "pinned": true}), true),
            (json!({"$type": Note::ID}), false),
            (json!({"value": 1}), false),
        ] {
            assert_eq!(
                big_cabinet_core::datum::Stored::check(note.compiled(), value.clone()).is_ok(),
                accepted,
                "{value}"
            );
        }
    }
}
