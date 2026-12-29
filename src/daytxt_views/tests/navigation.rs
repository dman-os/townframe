use serde_json::json;

use super::codec_round_trip;
use crate::location::Location;
use crate::navigation::Arrangement;
use crate::navigation::Entry;
use crate::navigation::Navigation;
use crate::navigation::Profile;
use crate::navigation::Table;
use crate::navigation::View;

#[test]
fn navigation_records_survive_the_cabinet_codec() {
    codec_round_trip::<Profile>(&json!({
        "$type":"org.example.daytxt.profile", "version":1,
        "defaultTable":{"ref":"dtxt:datum:self/org.example.daytxt.table/main"},
        "tables":[{"ref":"dtxt:datum:self/org.example.daytxt.table/main"}]
    }));
    codec_round_trip::<Table>(&json!({
        "$type":"org.example.daytxt.table", "version":1, "title":"work",
        "navigation":{"ref":"dtxt:datum:self/org.example.daytxt.navigation/main"},
        "home":{"$type":"org.example.daytxt.toolLocation", "contract":"org.example.camera.capture.v1"}
    }));
    codec_round_trip::<Navigation>(&json!({
        "$type":"org.example.daytxt.navigation", "version":1,
        "entries":[{"ref":"dtxt:datum:self/org.example.daytxt.entry/a", "style":"small"}]
    }));
    codec_round_trip::<Entry>(&json!({
        "$type":"org.example.daytxt.entry", "version":1, "label":"review queue",
        "location":{"$type":"org.example.future.review", "selection":{"state":"open"}}
    }));
    codec_round_trip::<View>(&json!({
        "$type":"org.example.daytxt.view", "version":1, "title":"intxts",
        "presentation":{"ref":"dtxt:datum:self/org.example.intxt.changeList/main"}
    }));
    codec_round_trip::<View>(&json!({
        "$type":"org.example.daytxt.view", "version":1, "title":"garden",
        "presentation":{"ref":"dtxt:datum:self/org.example.daytxt.presentation/tiles"},
        "alternatives":[{"ref":"dtxt:datum:self/org.example.daytxt.presentation/list"}],
        "context":{"drawer":super::drawer(1)},
        "future":false
    }));
    codec_round_trip::<View>(&json!({
        "$type":"org.example.daytxt.view", "version":1, "title":"a view stored with a descriptor",
        "presentation":{"ref":"dtxt:datum:self/org.example.daytxt.presentation/tiles"},
        "context":{"drawer":super::drawer(1),"descriptor":super::doc(101)}
    }));
}

#[test]
fn navigation_follows_keys_not_labels_and_never_follows_a_target_to_list_it() {
    let mut draft = Arrangement::new("work".into());
    let tool = Location::from_fragment("#/tool/org.example.dayframe.themelab.editor.v1").unwrap();
    let a = draft.pin("one".into(), tool.clone()).unwrap();
    let b = draft.pin("two".into(), tool).unwrap();
    assert_ne!(a, b);
    let mut stored = draft.datums();
    let target = json!({"$type":"org.example.future.entry", "key":42});
    stored.get_mut(&b).unwrap()["location"] = target.clone();
    let nav = "org.example.daytxt.navigation/main".parse().unwrap();
    stored.get_mut(&nav).unwrap()["entries"][1]["future"] = true.into();
    let mut loaded = Arrangement::read(&stored).unwrap();
    loaded.rename(&b, "first".into()).unwrap();
    loaded.move_to(&b, 0).unwrap();
    let again = loaded.datums();
    assert_eq!(again[&b]["location"], target);
    assert_eq!(again[&nav]["entries"][0]["future"], true);
    let mut restored = Arrangement::read(&again).unwrap();
    assert_eq!(
        restored
            .entries()
            .map(|(k, e)| (k, e.label.as_str()))
            .collect::<Vec<_>>(),
        [(&b, "first"), (&a, "one")]
    );
    assert!(
        restored
            .entries()
            .next()
            .unwrap()
            .1
            .location
            .fragment()
            .is_err()
    );
    restored.unpin(&a).unwrap();
    assert!(!restored.datums().contains_key(&a));
    assert!(restored.rename(&a, "oops".into()).is_err());
}

#[test]
fn only_the_listed_default_is_edited_and_no_entry_is_owned_twice() {
    let mut records = Arrangement::new("work".into()).datums();
    let profile = "org.example.daytxt.profile/main".parse().unwrap();
    let other = json!({"ref":"dtxt:datum:self/org.example.daytxt.table/other"});
    let root = records.get_mut(&profile).unwrap();
    root["tables"].as_array_mut().unwrap().push(other.clone());
    root["defaultTable"] = other;
    records.insert(
        "org.example.daytxt.table/other".parse().unwrap(),
        json!({
            "$type":"org.example.daytxt.table", "version":1, "title":"other",
            "navigation":{"ref":"dtxt:datum:self/org.example.daytxt.navigation/second"}
        }),
    );
    let second = "org.example.daytxt.navigation/second".parse().unwrap();
    records.insert(
        second,
        json!({
            "$type":"org.example.daytxt.navigation", "version":1, "entries":[]
        }),
    );
    let mut draft = Arrangement::read(&records).unwrap();
    let id = draft
        .pin(
            "theme".into(),
            Location::from_fragment("#/tool/org.example.theme.editor.v1").unwrap(),
        )
        .unwrap();
    let mut saved = draft.datums();
    let main = "org.example.daytxt.navigation/main".parse().unwrap();
    assert_eq!(saved[&main], records[&main]);
    assert_eq!(
        Arrangement::read(&saved)
            .unwrap()
            .entries()
            .next()
            .unwrap()
            .0,
        &id
    );
    saved.get_mut(&main).unwrap()["entries"] = json!([{"ref":format!("dtxt:datum:self/{id}")}]);
    assert!(
        matches!(Arrangement::read(&saved), Err(crate::navigation::ArrangementError::Duplicate(key)) if key == id)
    );
}

#[test]
fn navigation_rejects_incomplete_duplicate_or_redirected_graphs() {
    let mut profile = Arrangement::new("work".into());
    let entry = profile
        .pin(
            "theme".into(),
            Location::from_fragment("#/tool/org.example.theme.editor.v1").unwrap(),
        )
        .unwrap();
    let mut missing = profile.datums();
    missing.remove(&entry);
    assert!(Arrangement::read(&missing).is_err());
    for (key, field, value) in [
        ("profile", "tables", json!([])),
        (
            "profile",
            "defaultTable",
            json!({"ref":"dtxt:datum:self/org.example.daytxt.table/main#anchor"}),
        ),
        ("table", "version", json!(2)),
        ("table", "$type", json!("org.example.daytxt.profile")),
        (
            "table",
            "navigation",
            json!({"ref":"dtxt:datum:self/org.example.daytxt.navigation/main", "heads":[big_cabinet_core::reference::head_text(&automerge::ChangeHash([1;32]))]}),
        ),
        (
            "table",
            "navigation",
            json!({"ref":format!("dtxt:datum:{}/org.example.daytxt.navigation/main",super::doc(1))}),
        ),
        (
            "table",
            "navigation",
            json!({"ref":"dtxt:datum:self/org.example.daytxt.profile/main"}),
        ),
        (
            "navigation",
            "entries",
            json!([{"ref":format!("dtxt:datum:self/{entry}")},{"ref":format!("dtxt:datum:self/{entry}")}]),
        ),
    ] {
        let mut broken = profile.datums();
        let key = format!("org.example.daytxt.{key}/main").parse().unwrap();
        broken.get_mut(&key).unwrap()[field] = value;
        assert!(Arrangement::read(&broken).is_err(), "{broken:?}");
    }
}
