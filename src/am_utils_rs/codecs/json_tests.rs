use std::collections::HashMap;
use std::sync::Arc;

use utils_rs::default;
use utils_rs::prelude::Res;
use utils_rs::prelude::ferr;

use super::*;

#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, autosurgeon::Hydrate, autosurgeon::Reconcile,
)]
struct Scalars {
    null: Option<bool>,
    bool: bool,
    int_1: i64,
    int_2: i32,
    uint_1: u64,
    uint_2: u32,
    float_1: f64,
    float_2: f32,
    string: String,
}
#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, autosurgeon::Hydrate, autosurgeon::Reconcile,
)]
struct Objects {
    map: HashMap<String, Foo>,
    arr: Vec<Foo>,
}
#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, autosurgeon::Hydrate, autosurgeon::Reconcile,
)]
struct Foo {
    scalars: Scalars,
    obj: Objects,
}

fn test_val() -> Foo {
    let scalars = Scalars {
        null: None,
        bool: true,
        int_1: -123,
        int_2: -456,
        uint_1: 789,
        uint_2: 145,
        float_1: 256.,
        float_2: 357.,
        string: "Magic Alive!".into(),
    };
    Foo {
        scalars: scalars.clone(),
        obj: Objects {
            map: [
                (
                    "first".into(),
                    Foo {
                        scalars: scalars.clone(),
                        obj: Objects {
                            arr: vec![Foo {
                                scalars: scalars.clone(),
                                obj: Objects {
                                    map: default(),
                                    arr: default(),
                                },
                            }],
                            map: [(
                                "nested".into(),
                                Foo {
                                    scalars: scalars.clone(),
                                    obj: Objects {
                                        map: default(),
                                        arr: default(),
                                    },
                                },
                            )]
                            .into(),
                        },
                    },
                ),
                (
                    "second".into(),
                    Foo {
                        scalars: scalars.clone(),
                        obj: Objects {
                            arr: vec![Foo {
                                scalars: scalars.clone(),
                                obj: Objects {
                                    map: default(),
                                    arr: default(),
                                },
                            }],
                            map: [(
                                "nested".into(),
                                Foo {
                                    scalars: scalars.clone(),
                                    obj: Objects {
                                        map: default(),
                                        arr: default(),
                                    },
                                },
                            )]
                            .into(),
                        },
                    },
                ),
            ]
            .into(),
            arr: vec![
                Foo {
                    scalars: scalars.clone(),
                    obj: Objects {
                        arr: vec![Foo {
                            scalars: scalars.clone(),
                            obj: Objects {
                                map: default(),
                                arr: default(),
                            },
                        }],
                        map: [(
                            "nested".into(),
                            Foo {
                                scalars: scalars.clone(),
                                obj: Objects {
                                    map: default(),
                                    arr: default(),
                                },
                            },
                        )]
                        .into(),
                    },
                },
                Foo {
                    scalars: scalars.clone(),
                    obj: Objects {
                        arr: vec![Foo {
                            scalars: scalars.clone(),
                            obj: Objects {
                                map: default(),
                                arr: default(),
                            },
                        }],
                        map: [(
                            "nested".into(),
                            Foo {
                                scalars: scalars.clone(),
                                obj: Objects {
                                    map: default(),
                                    arr: default(),
                                },
                            },
                        )]
                        .into(),
                    },
                },
            ],
        },
    }
}

#[test]
fn smoke() -> Res<()> {
    utils_rs::testing::setup_tracing_once();
    let mut doc = automerge::AutoCommit::new();

    let val = test_val();

    // NOTE: if this comes third, it removes the other keys
    // since our hydrate_map impl eliminates keys
    autosurgeon::reconcile(&mut doc, ThroughJson(val.clone()))?;
    autosurgeon::reconcile_prop(&mut doc, automerge::ROOT, "serde", ThroughJson(val.clone()))?;
    autosurgeon::reconcile_prop(&mut doc, automerge::ROOT, "normal", val.clone())?;
    doc.commit();

    let _raw: ThroughJson<serde_json::Value> = autosurgeon::hydrate(&doc)?;

    let commited1: ThroughJson<Foo> = autosurgeon::hydrate(&doc)?;
    let commited2: ThroughJson<Foo> = autosurgeon::hydrate_prop(&doc, automerge::ROOT, "serde")?;
    let commited3: ThroughJson<Foo> = autosurgeon::hydrate_prop(&doc, automerge::ROOT, "normal")?;

    assert_eq!(commited1.0, val);
    assert_eq!(commited2.0, val);
    assert_eq!(commited3.0, val);

    Ok(())
}

#[test]
fn on_a_map() -> Res<()> {
    #[derive(Debug, autosurgeon::Hydrate, autosurgeon::Reconcile)]
    struct OnAMap {
        pub map: HashMap<String, ThroughJson<Arc<Foo>>>,
    }

    utils_rs::testing::setup_tracing_once();
    let mut doc = automerge::AutoCommit::new();

    let mut val = {
        let val = OnAMap { map: default() };
        autosurgeon::reconcile(&mut doc, val)?;
        doc.commit();
        let commited: OnAMap = autosurgeon::hydrate(&doc)?;
        assert_eq!(commited.map.len(), 0);
        commited
    };
    let mut val = {
        val.map.insert("one".into(), ThroughJson(test_val().into()));
        autosurgeon::reconcile(&mut doc, val)?;
        doc.commit();
        let commited: OnAMap = autosurgeon::hydrate(&doc)?;
        assert_eq!(commited.map.len(), 1);
        commited
    };
    let _val = {
        val.map.insert("two".into(), ThroughJson(test_val().into()));
        autosurgeon::reconcile(&mut doc, val)?;
        doc.commit();
        let commited: OnAMap = autosurgeon::hydrate(&doc)?;
        assert_eq!(commited.map.len(), 2);
        commited
    };

    Ok(())
}

#[test]
fn base64_suffix_round_trips_as_automerge_bytes() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let payload = serde_json::json!({
        "vectorBase64": "AQIDBA=="
    });

    autosurgeon::reconcile_prop(
        &mut doc,
        automerge::ROOT,
        "facet",
        ThroughJson(payload.clone()),
    )?;

    let facet_obj = doc
        .get(&automerge::ROOT, "facet")?
        .ok_or_else(|| ferr!("facet not found"))?
        .1;
    let stored = doc
        .get(&facet_obj, "vectorBase64")?
        .ok_or_else(|| ferr!("vectorBase64 not found"))?
        .0;
    match stored {
        automerge::Value::Scalar(scalar) => match scalar.as_ref() {
            automerge::ScalarValue::Bytes(bytes) => assert_eq!(bytes.as_slice(), &[1, 2, 3, 4]),
            other => panic!("expected bytes scalar, found {other:?}"),
        },
        other => panic!("expected scalar value, found {other:?}"),
    }

    let hydrated: ThroughJson<serde_json::Value> =
        autosurgeon::hydrate_prop(&doc, automerge::ROOT, "facet")?;
    assert_eq!(hydrated.0, payload);
    Ok(())
}

#[test]
fn timestamp_fields_reconcile_to_automerge_timestamp_scalars() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let ts = Timestamp::from_second(1_704_164_645)?;
    let payload = serde_json::json!({
        "createdAt": ts.to_string(),
        "updated_at": [1700000000, "2026-01-02T03:04:06Z"],
        "status": "not-a-ts-field"
    });
    autosurgeon::reconcile_prop(
        &mut doc,
        automerge::ROOT,
        "facet",
        ThroughJson(payload.clone()),
    )?;

    let facet_obj = doc
        .get(&automerge::ROOT, "facet")?
        .ok_or_else(|| ferr!("facet not found"))?
        .1;
    let created_at_value = doc
        .get(&facet_obj, "createdAt")?
        .ok_or_else(|| ferr!("createdAt missing"))?
        .0;
    match created_at_value {
        automerge::Value::Scalar(scalar) => match scalar.as_ref() {
            automerge::ScalarValue::Timestamp(_) => {}
            other => panic!("expected createdAt as timestamp scalar, got {other:?}"),
        },
        other => panic!("expected scalar for createdAt, got {other:?}"),
    }

    let updated_at_obj = doc
        .get(&facet_obj, "updated_at")?
        .ok_or_else(|| ferr!("updated_at missing"))?
        .1;
    let first_updated = doc
        .get(&updated_at_obj, 0)?
        .ok_or_else(|| ferr!("updated_at[0] missing"))?
        .0;
    let second_updated = doc
        .get(&updated_at_obj, 1)?
        .ok_or_else(|| ferr!("updated_at[1] missing"))?
        .0;
    for value in [first_updated, second_updated] {
        match value {
            automerge::Value::Scalar(scalar) => match scalar.as_ref() {
                automerge::ScalarValue::Timestamp(_) => {}
                other => panic!("expected updated_at item as timestamp scalar, got {other:?}"),
            },
            other => panic!("expected scalar value in updated_at list, got {other:?}"),
        }
    }

    let hydrated: ThroughJson<serde_json::Value> =
        autosurgeon::hydrate_prop(&doc, automerge::ROOT, "facet")?;
    let created_at = hydrated
        .0
        .get("createdAt")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ferr!("hydrated createdAt missing or non-string"))?;
    assert_eq!(created_at.parse::<Timestamp>()?.as_second(), ts.as_second());
    assert_eq!(
        hydrated.0.get("status"),
        payload.get("status"),
        "non timestamp-like fields must remain unchanged"
    );
    Ok(())
}

#[test]
fn timestamp_field_with_invalid_shape_falls_back_to_plain_json() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let payload = serde_json::json!({
        "createdAt": {"bad": true}
    });
    autosurgeon::reconcile_prop(
        &mut doc,
        automerge::ROOT,
        "facet",
        ThroughJson(payload.clone()),
    )?;
    let facet_obj = doc
        .get(&automerge::ROOT, "facet")?
        .ok_or_else(|| ferr!("facet not found"))?
        .1;
    let created_at_value = doc
        .get(&facet_obj, "createdAt")?
        .ok_or_else(|| ferr!("createdAt missing"))?
        .0;
    match created_at_value {
        automerge::Value::Object(automerge::ObjType::Map) => {}
        other => panic!("invalid timestamp shape should remain map/json, got {other:?}"),
    }
    Ok(())
}

fn reconcile_json_prop_with_delta(
    doc: &mut automerge::AutoCommit,
    prop: &str,
    value: serde_json::Value,
) -> Res<(
    Option<automerge::ChangeHash>,
    Vec<automerge::ChangeHash>,
    Vec<automerge::Patch>,
)> {
    let old_heads = doc.get_heads();
    autosurgeon::reconcile_prop(doc, automerge::ROOT, prop, ThroughJson(value))?;
    let committed = doc.commit();
    let new_heads = doc.get_heads();
    let patches = doc.diff(&old_heads, &new_heads);
    Ok((committed, new_heads, patches))
}

fn object_ids_by_scalar_field_in_array_prop(
    doc: &automerge::AutoCommit,
    parent_prop: &str,
    array_prop: &str,
    item_key_field: &str,
) -> Res<HashMap<String, automerge::ObjId>> {
    let parent_obj = doc
        .get(&automerge::ROOT, parent_prop)?
        .ok_or_else(|| ferr!("{parent_prop} not found"))?
        .1;
    let array_obj = doc
        .get(&parent_obj, array_prop)?
        .ok_or_else(|| ferr!("{array_prop} not found"))?
        .1;

    let mut by_id = HashMap::new();
    for ii in 0..doc.length(&array_obj) {
        let (item_value, item_obj) = doc
            .get(&array_obj, ii)?
            .ok_or_else(|| ferr!("array item {ii} missing"))?;
        match item_value {
            automerge::Value::Object(_) => {}
            other => panic!("expected object item, found {other:?}"),
        }
        let id_value = doc
            .get(&item_obj, item_key_field)?
            .ok_or_else(|| ferr!("item {item_key_field} missing"))?
            .0;
        let id = match id_value {
            automerge::Value::Scalar(s) => match s.as_ref() {
                automerge::ScalarValue::Str(s) => s.to_string(),
                automerge::ScalarValue::Uint(v) => v.to_string(),
                automerge::ScalarValue::Int(v) => v.to_string(),
                other => panic!("expected string id, found {other:?}"),
            },
            other => panic!("expected scalar id, found {other:?}"),
        };
        by_id.insert(id, item_obj);
    }

    Ok(by_id)
}

#[test]
fn reconcile_identical_json_emits_no_change_or_patches() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let payload = serde_json::json!({
        "keep": "same",
        "nested": {
            "count": 2,
            "flag": true,
            "arr": [1, {"x": 2}, 3],
        },
        "bytesBase64": "AQIDBA=="
    });

    let (first_commit, first_heads, first_patches) =
        reconcile_json_prop_with_delta(&mut doc, "facet", payload.clone())?;
    assert!(first_commit.is_some(), "initial reconcile should commit");
    assert!(
        !first_patches.is_empty(),
        "initial reconcile should emit patches for inserted state"
    );

    let (second_commit, second_heads, second_patches) =
        reconcile_json_prop_with_delta(&mut doc, "facet", payload)?;
    assert!(
        second_commit.is_none(),
        "identical reconcile should not create a new automerge change"
    );
    assert_eq!(
        second_heads, first_heads,
        "heads should be unchanged after idempotent reconcile"
    );
    assert!(
        second_patches.is_empty(),
        "identical reconcile should produce no diff patches"
    );

    Ok(())
}

#[test]
fn reconcile_json_modifications_emit_targeted_map_and_list_patches() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "stable": "same",
        "obj": {
            "same": 1,
            "change": 1,
            "drop": true
        },
        "arr": [10, 20, 30]
    });
    let modified = serde_json::json!({
        "stable": "same",
        "obj": {
            "same": 1,
            "change": 2,
            "add": "new"
        },
        "arr": [10, 99]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let (commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;

    assert!(commit.is_some(), "modified reconcile should commit");
    assert!(
        !patches.is_empty(),
        "modified reconcile should emit patches"
    );

    let put_map_keys = patches
        .iter()
        .filter_map(|patch| match &patch.action {
            automerge::PatchAction::PutMap { key, .. } => Some(key.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();

    let delete_map_keys = patches
        .iter()
        .filter_map(|patch| match &patch.action {
            automerge::PatchAction::DeleteMap { key } => Some(key.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();

    let put_seq_indices = patches
        .iter()
        .filter_map(|patch| match patch.action {
            automerge::PatchAction::PutSeq { index, .. } => Some(index),
            _ => None,
        })
        .collect::<Vec<_>>();

    let delete_seq_spans = patches
        .iter()
        .filter_map(|patch| match patch.action {
            automerge::PatchAction::DeleteSeq { index, length } => Some((index, length)),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert!(
        put_map_keys.contains(&"change"),
        "expected nested map value update patch for obj.change, saw: {put_map_keys:?}"
    );
    assert!(
        put_map_keys.contains(&"add"),
        "expected nested map insert patch for obj.add, saw: {put_map_keys:?}"
    );
    assert!(
        delete_map_keys.contains(&"drop"),
        "expected nested map delete patch for obj.drop, saw: {delete_map_keys:?}"
    );
    assert!(
        put_seq_indices.contains(&1),
        "expected list index update patch for arr[1], saw: {put_seq_indices:?}"
    );
    assert!(
        delete_seq_spans.contains(&(2, 1)),
        "expected list tail deletion patch for arr[2], saw: {delete_seq_spans:?}"
    );

    assert!(
        !put_map_keys.contains(&"stable"),
        "unchanged key should not emit a put patch"
    );
    assert!(
        !put_map_keys.contains(&"same"),
        "unchanged nested key should not emit a put patch"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_preserves_object_identity_on_front_insert() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "items": [
            {"id": "a", "name": "A"},
            {"id": "b", "name": "B"}
        ]
    });
    let modified = serde_json::json!({
        "items": [
            {"id": "x", "name": "X"},
            {"id": "a", "name": "A"},
            {"id": "b", "name": "B"}
        ]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let ids_before = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;
    let ids_after = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    assert_eq!(ids_before.get("a"), ids_after.get("a"));
    assert_eq!(ids_before.get("b"), ids_after.get("b"));
    assert_ne!(ids_after.get("x"), ids_after.get("a"));
    assert_ne!(ids_after.get("x"), ids_after.get("b"));

    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "expected front insert patch, saw: {patches:?}"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_supports_key_field_identity_preservation() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "items": [
            {"key": "a", "name": "A"},
            {"key": "b", "name": "B"}
        ]
    });
    let modified = serde_json::json!({
        "items": [
            {"key": "x", "name": "X"},
            {"key": "a", "name": "A"},
            {"key": "b", "name": "B"}
        ]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let ids_before = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "key")?;

    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;
    let ids_after = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "key")?;

    assert_eq!(ids_before.get("a"), ids_after.get("a"));
    assert_eq!(ids_before.get("b"), ids_after.get("b"));
    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "expected front insert patch, saw: {patches:?}"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_supports_integer_id_identity_preservation() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "items": [
            {"id": 1, "name": "A"},
            {"id": 2, "name": "B"}
        ]
    });
    let modified = serde_json::json!({
        "items": [
            {"id": 9, "name": "X"},
            {"id": 1, "name": "A"},
            {"id": 2, "name": "B"}
        ]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let ids_before = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;
    let ids_after = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    assert_eq!(ids_before.get("1"), ids_after.get("1"));
    assert_eq!(ids_before.get("2"), ids_after.get("2"));
    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "expected front insert patch, saw: {patches:?}"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_falls_back_when_duplicate_keys_present() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "items": [
            {"id": "a", "name": "A1"},
            {"id": "a", "name": "A2"}
        ]
    });
    let modified = serde_json::json!({
        "items": [
            {"id": "x", "name": "X"},
            {"id": "a", "name": "A1"},
            {"id": "a", "name": "A2"}
        ]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;

    assert!(
        !patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "duplicate keys should disable keyed front insert behavior, saw: {patches:?}"
    );
    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 2, .. })),
        "expected positional fallback to append the shifted tail item at index 2, saw: {patches:?}"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_falls_back_when_key_type_is_bool() -> Res<()> {
    let mut doc = automerge::AutoCommit::new();
    let initial = serde_json::json!({
        "items": [
            {"id": true, "name": "A"},
            {"id": "b", "name": "B"}
        ]
    });
    let modified = serde_json::json!({
        "items": [
            {"id": "x", "name": "X"},
            {"id": true, "name": "A"},
            {"id": "b", "name": "B"}
        ]
    });

    reconcile_json_prop_with_delta(&mut doc, "facet", initial)?;
    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;

    assert!(
        !patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "bool ids should disable keyed front insert behavior, saw: {patches:?}"
    );
    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 2, .. })),
        "expected positional fallback to append the shifted tail item at index 2, saw: {patches:?}"
    );

    Ok(())
}

#[test]
fn heuristic_keyed_array_matches_existing_positive_int_id_with_json_uint_id() -> Res<()> {
    use automerge::transaction::Transactable;

    let mut doc = automerge::AutoCommit::new();
    let facet_obj = doc.put_object(automerge::ROOT, "facet", automerge::ObjType::Map)?;
    let items_obj = doc.put_object(&facet_obj, "items", automerge::ObjType::List)?;
    let item_obj = doc.insert_object(&items_obj, 0, automerge::ObjType::Map)?;
    doc.put(&item_obj, "id", 1_i64)?;
    doc.put(&item_obj, "name", "A")?;
    doc.commit();

    let ids_before = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    let modified = serde_json::json!({
        "items": [
            {"id": "x", "name": "X"},
            {"id": 1, "name": "A"}
        ]
    });
    let (_commit, _heads, patches) = reconcile_json_prop_with_delta(&mut doc, "facet", modified)?;
    let ids_after = object_ids_by_scalar_field_in_array_prop(&doc, "facet", "items", "id")?;

    assert_eq!(
        ids_before.get("1"),
        ids_after.get("1"),
        "positive automerge Int(1) id should match JSON number 1 and preserve object identity"
    );
    assert!(
        patches
            .iter()
            .any(|p| matches!(p.action, automerge::PatchAction::Insert { index: 0, .. })),
        "expected keyed front insert when matching existing int id=1, saw: {patches:?}"
    );

    Ok(())
}
