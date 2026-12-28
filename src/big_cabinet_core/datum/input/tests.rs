use automerge::Automerge;
use automerge::ROOT;
use automerge::ReadDoc;

use super::*;
use crate::datum::DatumDecl;
use crate::datum::Stored;
use crate::datum::Universe;
use crate::datum::hydrate_value;
use crate::datum::reconcile_json_atomic;

const TAG: &str = "org.example.authored";
const CID: &str = "bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a";

fn record(properties: Value, required: &[&str], nullable: &[&str]) -> Value {
    json!({"lexicon": 1, "id": TAG, "defs": {"main": {"type": "record", "key": "tid", "record": {"type": "object", "properties": properties, "required": required, "nullable": nullable}}}})
}

fn compile(primary: &Value) -> CompiledSchema {
    let universe = Universe::default();
    Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, primary, &[])
        .unwrap()
}

fn accepts(schema: &CompiledSchema, mut value: Value) -> bool {
    value["$type"] = json!(TAG);
    Stored::check(schema, value).is_ok()
}

fn supplement(properties: Value) -> Universe {
    Universe {
        datums: vec![DatumDecl {
            id: TAG.to_owned(),
            name: "Authored".to_owned(),
            schema: schemars::Schema::try_from(json!({"type": "object", "properties": properties}))
                .unwrap(),
            flags: Vec::new(),
        }],
        types: Vec::new(),
    }
}

fn primary_with_reference(position: Value) -> Value {
    let mut primary = record(json!({"value": position}), &[], &[]);
    primary["defs"]["thing"] = json!({"type": "integer", "minimum": 1});
    primary
}

fn reference_annotation() -> Value {
    json!({LEXICON_REF: format!("{TAG}#thing")})
}

fn compile_reference_position(
    primary_position: Value,
    supplement_position: Value,
) -> CompiledSchema {
    Bundle::new(
        &supplement(json!({"value": supplement_position})),
        Vec::new(),
    )
    .validate_lexicon(TAG, &primary_with_reference(primary_position), &[])
    .unwrap()
}
#[test]
fn lexicon_refs_in_additional_properties_use_the_referenced_primary() {
    let schema = compile_reference_position(
        json!({"type": "unknown"}),
        json!({"type": "object", "additionalProperties": reference_annotation()}),
    );
    assert!(accepts(&schema, json!({"value": {"answer": 2}})));
    assert!(!accepts(&schema, json!({"value": {"answer": 0}})));
}

#[test]
fn lexicon_refs_in_pattern_properties_use_the_referenced_primary() {
    let schema = compile_reference_position(
        json!({"type": "unknown"}),
        json!({
            "type": "object",
            "patternProperties": {"^[a-z]+$": reference_annotation()},
            "additionalProperties": false
        }),
    );
    assert!(accepts(&schema, json!({"value": {"answer": 2}})));
    assert!(!accepts(&schema, json!({"value": {"answer": 0}})));
}

#[test]
fn lexicon_refs_in_array_items_keep_the_referenced_primary() {
    let schema = compile_reference_position(
        json!({"type": "array", "items": {"type": "ref", "ref": "#thing"}}),
        json!({"type": "array", "items": reference_annotation()}),
    );
    assert!(accepts(&schema, json!({"value": [2]})));
    assert!(!accepts(&schema, json!({"value": [0]})));
}

#[test]
fn lexicon_refs_survive_nested_map_and_array_leaves() {
    let schema = compile_reference_position(
        json!({"type": "unknown"}),
        json!({
            "type": "object",
            "additionalProperties": {"type": "array", "items": reference_annotation()}
        }),
    );
    assert!(accepts(&schema, json!({"value": {"answer": [2]}})));
    assert!(!accepts(&schema, json!({"value": {"answer": [0]}})));
}

#[test]
fn nullable_map_leaves_keep_the_referenced_primary() {
    let schema = compile_reference_position(
        json!({"type": "unknown"}),
        json!({
            "type": "object",
            "additionalProperties": {
                "anyOf": [reference_annotation(), {"type": "null"}]
            }
        }),
    );
    assert!(accepts(
        &schema,
        json!({"value": {"answer": 2, "empty": null}})
    ));
    assert!(!accepts(&schema, json!({"value": {"answer": 0}})));
}

#[test]
fn lexicon_refs_reject_semantic_siblings() {
    let error = Bundle::new(
        &supplement(json!({
            "value": {"x-lexicon-ref": format!("{TAG}#thing"), "type": "integer"}
        })),
        Vec::new(),
    )
    .validate_lexicon(
        TAG,
        &primary_with_reference(json!({"type": "integer"})),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("cannot have semantic siblings"), "{error}");
}

#[test]
fn prefix_items_are_rejected_as_tuple_schemas() {
    let error = Bundle::new(
        &supplement(json!({
            "value": {"type": "array", "prefixItems": [{"type": "integer"}]}
        })),
        Vec::new(),
    )
    .validate_lexicon(
        TAG,
        &record(
            json!({"value": {"type": "array", "items": {"type": "integer"}}}),
            &[],
            &[],
        ),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("prefixItems"), "{error}");
}

#[test]
fn byte_and_grapheme_limits_are_not_json_schema_character_counts() {
    let primary = record(
        json!({"text": {"type": "string", "minLength": 2, "maxLength": 4, "minGraphemes": 1, "maxGraphemes": 1, "knownValues": ["suggestion"]}}),
        &["text"],
        &[],
    );
    let compiled = compile(&primary);
    for text in ["é", "e\u{301}", "界"] {
        assert!(accepts(&compiled, json!({"text": text})), "{text}");
    }
    for text in ["a", "ab", "界界", ""] {
        assert!(!accepts(&compiled, json!({"text": text})), "{text}");
    }
    let family = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}";
    let compiled = compile(&record(
        json!({"text": {"type": "string", "maxGraphemes": 1}}),
        &[],
        &[],
    ));
    assert!(accepts(&compiled, json!({"text": family})));
}

#[test]
fn required_nullable_open_fields_and_signed_integer_bounds_are_primary() {
    let primary = record(
        json!({"maybe": {"type": "string"}, "count": {"type": "integer", "minimum": -2, "maximum": 3}, "wide": {"type": "integer"}, "opaque": {"type": "unknown"}}),
        &["maybe"],
        &["maybe"],
    );
    let compiled = compile(&primary);
    assert!(accepts(
        &compiled,
        json!({"maybe": null, "count": -2, "wide": i64::MAX, "extra": {"x": [1, true]}})
    ));
    assert!(accepts(&compiled, json!({"maybe": "", "opaque": {}})));
    for value in [
        json!({}),
        json!({"maybe": null, "count": 4}),
        json!({"maybe": null, "wide": u64::MAX}),
        json!({"maybe": null, "opaque": 1}),
        json!({"maybe": null, "opaque": {"$link": CID}}),
        json!({"maybe": null, "extra": 1.25}),
        json!({"maybe": null, "extra": {"$bytes": true}}),
    ] {
        assert!(!accepts(&compiled, value));
    }
}

#[test]
fn refs_and_open_closed_unions_do_not_admit_malformed_known_variants() {
    for closed in [false, true] {
        let mut primary = record(
            json!({"member": {"type": "union", "refs": ["#variant"], "closed": closed}, "label": {"type": "ref", "ref": "#label"}}),
            &["member"],
            &[],
        );
        primary["defs"]["variant"] = json!({"type": "object", "required": ["value"], "properties": {"value": {"type": "integer", "const": 7}}});
        primary["defs"]["label"] = json!({"type": "string", "enum": ["label"]});
        let compiled = compile(&primary);
        assert!(accepts(
            &compiled,
            json!({"member": {"$type": format!("{TAG}#variant"), "value": 7}, "label": "label"})
        ));
        for member in [
            json!({"value": 7}),
            json!({"$type": format!("{TAG}#variant"), "value": 8}),
            json!({"$type": format!("{TAG}#variant")}),
            json!({"$type": "not-a-type"}),
        ] {
            assert!(!accepts(&compiled, json!({"member": member})));
        }
        assert_eq!(
            accepts(
                &compiled,
                json!({"member": {"$type": "org.example.future", "future": [1]}})
            ),
            !closed
        );
    }
    let empty = compile(&record(
        json!({"member": {"type": "union", "refs": []}}),
        &[],
        &[],
    ));
    assert!(accepts(
        &empty,
        json!({"member": {"$type": "org.example.future"}})
    ));
}

#[test]
fn recursive_primary_refs_and_carried_storage_supplements_round_trip() {
    let mut primary = record(
        json!({"tree": {"type": "ref", "ref": "#node"}}),
        &["tree"],
        &[],
    );
    primary["defs"]["node"] = json!({"type": "object", "required": ["label"], "properties": {
        "label": {"type": "string", "maxLength": 4},
        "children": {"type": "array", "items": {"type": "ref", "ref": "#node"}}
    }});
    let mut universe = supplement(json!({"tree": {"$ref": "#/$defs/Node"}}));
    universe.types.push(crate::datum::TypeDecl {
        name: "Node".to_owned(),
        schema: schemars::Schema::try_from(json!({"type": "object", "properties": {
            "label": {"type": "string", "x-automerge": "text"},
            "children": {"type": "array", "items": {"$ref": "#/$defs/Node"}}
        }}))
        .unwrap(),
    });
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    let value = json!({"$type": TAG, "tree": {"label": "root", "children": [{"label": "leaf", "future": true}]}});
    let mut doc = Automerge::new();
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
        .unwrap()
        .commit();
    assert_eq!(
        hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
        value
    );
    assert!(!accepts(
        &compiled,
        json!({"tree": {"label": "root", "children": [{"label": "too long"}]}})
    ));
    let (_, datum) = doc.get(ROOT, "datum").unwrap().unwrap();
    let (_, tree) = doc.get(datum, "tree").unwrap().unwrap();
    assert!(matches!(
        doc.get(tree, "label").unwrap().unwrap().0,
        automerge::Value::Object(automerge::ObjType::Text)
    ));
}

#[test]
fn nullable_primary_unions_round_trip_known_and_future_payloads() {
    let mut primary = record(
        json!({"member": {"type": "union", "refs": ["#known"]}}),
        &["member"],
        &["member"],
    );
    primary["defs"]["known"] = json!({"type": "object", "required": ["bytes"], "properties": {"bytes": {"type": "bytes"}}});
    let compiled = compile(&primary);
    let mut doc = Automerge::new();
    for member in [
        json!({"$type": format!("{TAG}#known"), "bytes": {"$bytes": "AQ=="}}),
        json!({"$type": "org.example.future", "future": {"$bytes": "AQ=="}}),
        Value::Null,
    ] {
        let value = json!({"$type": TAG, "member": member});
        let transaction = doc.transaction();
        reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
            .unwrap()
            .commit();
        assert_eq!(
            hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
            value
        );
    }
    assert!(!accepts(
        &compiled,
        json!({"member": {"$type": format!("{TAG}#known"), "future": true}})
    ));
}

#[test]
fn bytes_and_cid_links_validate_their_actual_payloads() {
    let compiled = compile(&record(
        json!({"bytes": {"type": "bytes", "minLength": 1, "maxLength": 2}, "link": {"type": "cid-link"}}),
        &[],
        &[],
    ));
    assert!(accepts(
        &compiled,
        json!({"bytes": {"$bytes": "AQI="}, "link": {"$link": CID}})
    ));
    assert!(accepts(&compiled, json!({"bytes": {"$bytes": "AQI"}})));
    for value in [
        json!({"bytes": {"$bytes": ""}}),
        json!({"bytes": {"$bytes": "AQID"}}),
        json!({"bytes": {"$bytes": "!"}}),
        json!({"link": {"$link": "bnotacid"}}),
        json!({"link": {"$link": CID, "extra": true}}),
    ] {
        assert!(!accepts(&compiled, value));
    }
}

#[test]
fn formats_use_identifier_syntax_without_resolution_or_supported_method_restrictions() {
    for (format, valid, invalid) in [
        ("did", "did:future:identifier", "did:METHOD:identifier"),
        ("handle", "EXAMPLE.test", "example.123"),
        ("at-identifier", "did:future:x", "x"),
        ("nsid", "org.123.exampleName", "org.example.bad-name"),
        ("tid", "2222222222222", "zzzzzzzzzzzzz"),
        ("record-key", "pre:fix", ".."),
        (
            "at-uri",
            "at://did:future:x/org.example.record/key",
            "at://example.com/bad/key",
        ),
        ("uri", "urn:example:identifier", "not a uri"),
        (
            "datetime",
            "1985-04-12T23:20:50.12345678912345Z",
            "1985-04-12t23:20:50Z",
        ),
        ("cid", CID, "bnotacid"),
    ] {
        let compiled = compile(&record(
            json!({"value": {"type": "string", "format": format}}),
            &[],
            &[],
        ));
        assert!(accepts(&compiled, json!({"value": valid})), "{format}");
        assert!(!accepts(&compiled, json!({"value": invalid})), "{format}");
    }
    for value in [
        "1985-04-12T23:20:50-00:00",
        "1985-00-12T23:20:50Z",
        "0000-01-01T00:00:00+01:00",
        "1985-04-12T23:20:50z",
    ] {
        assert!(!datetime(value), "{value}");
    }
}

#[test]
fn native_supplements_round_trip_through_transactions_without_datetime_precision_loss() {
    let primary = record(
        json!({"uint": {"type": "string"}, "float": {"type": "string"}, "counter": {"type": "integer"}, "text": {"type": "string"}, "instant": {"type": "string", "format": "datetime"}, "bytes": {"type": "bytes"}, "wide": {"type": "integer"}}),
        &[],
        &[],
    );
    let universe = supplement(
        json!({"uint": {"type": "string", "x-automerge": "uint", "format": "uint64"}, "float": {"type": "string", "x-automerge": "float"}, "counter": {"type": "integer", "x-automerge": "counter"}, "text": {"type": "string", "x-automerge": "text"}}),
    );
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    let mut doc = Automerge::new();
    let mut value = json!({"$type": TAG, "uint": u64::MAX, "float": 1.25, "counter": i64::MAX, "text": "text", "instant": "1985-04-12T23:20:50.12345678912345Z", "bytes": {"$bytes": "AQ=="}, "wide": i64::MAX});
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
        .unwrap()
        .commit();
    value["uint"] = json!(u64::MAX.to_string());
    value["float"] = json!("1.25");
    assert_eq!(
        hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
        value
    );
    let (_, datum) = doc.get(ROOT, "datum").unwrap().unwrap();
    assert!(
        matches!(doc.get(&datum, "uint").unwrap().unwrap().0, automerge::Value::Scalar(value) if matches!(value.as_ref(), automerge::ScalarValue::Uint(u64::MAX)))
    );
    let before = doc.get_heads();
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
        .unwrap()
        .commit();
    assert_eq!(doc.get_heads(), before);
    value["instant"] = json!("2024-01-02T03:04:05Z");
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
        .unwrap()
        .commit();
    assert_eq!(
        hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
        value
    );
    assert!(
        matches!(doc.get(&datum, "instant").unwrap().unwrap().0, automerge::Value::Scalar(value) if matches!(value.as_ref(), automerge::ScalarValue::Timestamp(_)))
    );
    for invalid in [
        json!({"uint": "18446744073709551616"}),
        json!({"uint": "-1"}),
        json!({"float": "not a float"}),
    ] {
        assert!(!accepts(&compiled, invalid));
    }
}

#[test]
fn integer_supplements_restate_bounds_and_reject_malformed_annotations() {
    let primary = record(
        json!({"value": {"type": "integer", "minimum": -7, "maximum": 11}}),
        &["value"],
        &[],
    );
    let valid = supplement(json!({"value": {"type": "integer", "minimum": -7, "maximum": 11}}));
    let compiled = Bundle::new(&valid, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    assert!(accepts(&compiled, json!({"value": -7})));
    assert!(accepts(&compiled, json!({"value": 11})));
    assert!(!accepts(&compiled, json!({"value": -8})));
    assert!(!accepts(&compiled, json!({"value": 12})));
    for annotation in [
        json!({"type": "integer", "minimum": -8}),
        json!({"type": "integer", "maximum": 10}),
        json!({"type": "integer", "minimum": 12, "maximum": 11}),
        json!({"type": "integer", "minimum": 0.5}),
        json!({"type": "integer", "maximum": u64::MAX}),
        json!({"type": "integer", "minimum": "0"}),
        // A Rust width is no format on an integer position; `Declaration` turns it into bounds.
        json!({"type": "integer", "format": "uint64"}),
        json!({"type": "integer", "format": "int32"}),
        json!({"type": "integer", "format": "int256"}),
        json!({"type": "string", "format": "int32"}),
        json!({"type": "string", "minimum": 0}),
        json!({"type": "integer", "exclusiveMinimum": -7}),
    ] {
        let universe = supplement(json!({"value": annotation}));
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err(),
            "{annotation}"
        );
    }
    let unbounded = record(json!({"value": {"type": "integer"}}), &["value"], &[]);
    assert!(
        Bundle::new(&valid, Vec::new())
            .validate_lexicon(TAG, &unbounded, &[])
            .is_err()
    );
}

#[test]
fn unused_integer_supplements_are_checked_at_admission() {
    let primary = record(json!({}), &[], &[]);
    for annotation in [
        json!({"type": "string", "format": "int32"}),
        json!({"type": "boolean", "maximum": 2}),
        json!({"type": "integer", "minimum": false}),
        json!({"type": "integer", "maximum": u64::MAX}),
        json!({"type": "integer", "minimum": 2, "maximum": 1}),
    ] {
        let mut universe = supplement(json!({}));
        universe.types.push(crate::datum::TypeDecl {
            name: "Unused".to_owned(),
            schema: schemars::Schema::try_from(annotation.clone()).unwrap(),
        });
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err(),
            "{annotation}"
        );
    }
}

#[test]
fn typed_integer_maps_enforce_bounds_and_the_signed_lexicon_range() {
    let primary = record(json!({"map": {"type": "unknown"}}), &["map"], &[]);
    for mapping in [
        json!({"type": "object", "additionalProperties": {"type": "integer", "minimum": 0, "maximum": 255}}),
        json!({"type": "object", "patternProperties": {"^[a-z]+$": {"type": "integer", "minimum": 0, "maximum": 255}}, "additionalProperties": false}),
    ] {
        let universe = supplement(json!({"map": mapping}));
        let compiled = Bundle::new(&universe, Vec::new())
            .validate_lexicon(TAG, &primary, &[])
            .unwrap();
        assert!(accepts(&compiled, json!({"map": {"min": 0, "max": 255}})));
        for value in [json!(-1), json!(256), json!(u64::MAX), json!(0.5)] {
            assert!(!accepts(&compiled, json!({"map": {"value": value}})));
        }
    }
}

#[test]
fn generated_byte_list_and_nullable_byte_bounds_admit_and_round_trip() {
    let generated = |schema: schemars::Schema| {
        let mut schema = serde_json::to_value(schema).unwrap();
        // What `Declaration::of` does to every derived schema before it is admitted.
        crate::datum::universe::rust_number_formats_to_bounds(&mut schema).unwrap();
        schema
    };
    let bytes = generated(schemars::schema_for!(Vec<u8>));
    let maybe = generated(schemars::schema_for!(Option<u8>));
    let length = generated(schemars::schema_for!(u64));
    assert_eq!(bytes["items"].get("format"), None);
    assert_eq!(bytes["items"]["minimum"], json!(0));
    assert_eq!(bytes["items"]["maximum"], json!(255));
    let primary = record(
        json!({
            "bytes": {"type": "array", "items": {"type": "integer", "minimum": 0, "maximum": 255}},
            "maybe": {"type": "integer", "minimum": 0, "maximum": 255},
            "length": {"type": "integer", "minimum": 0}
        }),
        &["bytes"],
        &["maybe"],
    );
    let universe = supplement(json!({"bytes": bytes, "maybe": maybe, "length": length}));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    let mut doc = Automerge::new();
    for value in [
        json!({"$type": TAG, "bytes": [0, 1, 254, 255], "maybe": 255, "length": i64::MAX}),
        json!({"$type": TAG, "bytes": [], "maybe": 0, "length": 0}),
        json!({"$type": TAG, "bytes": [255], "maybe": null}),
    ] {
        Stored::check(&compiled, value.clone()).unwrap();
        reconcile_json_atomic(
            doc.transaction(),
            &compiled,
            &ROOT,
            "datum".into(),
            value.clone(),
        )
        .unwrap()
        .commit();
        let restored = Automerge::load(&doc.save()).unwrap();
        if let Some(byte) = value["bytes"][0].as_u64() {
            let (_, datum) = restored.get(ROOT, "datum").unwrap().unwrap();
            let (_, bytes) = restored.get(datum, "bytes").unwrap().unwrap();
            assert!(matches!(
                restored.get(bytes, 0).unwrap().unwrap().0,
                automerge::Value::Scalar(value) if value.as_ref() == &automerge::ScalarValue::Uint(byte)
            ));
        }
        assert_eq!(
            hydrate_value(&restored, &ROOT, "datum".into(), &compiled).unwrap(),
            value
        );
    }
    for value in [
        json!({"bytes": [-1]}),
        json!({"bytes": [256]}),
        json!({"bytes": [1.5]}),
        json!({"bytes": ["1"]}),
        json!({"bytes": [null]}),
        json!({"bytes": [], "maybe": -1}),
        json!({"bytes": [], "maybe": 256}),
        json!({"bytes": [], "length": -1}),
        json!({"bytes": [], "length": u64::MAX}),
    ] {
        assert!(!accepts(&compiled, value.clone()), "{value}");
    }
}

#[test]
fn supplement_integer_bounds_restate_primary_limits_without_narrowing_or_widening() {
    let primary = record(
        json!({"value": {"type": "integer", "minimum": -2, "maximum": 3}}),
        &[],
        &[],
    );
    for bounds in [
        json!({"minimum": -2, "maximum": 3}),
        json!({"minimum": -2}),
        json!({"maximum": 3}),
    ] {
        let mut annotation = bounds;
        annotation["type"] = json!("integer");
        let universe = supplement(json!({"value": annotation}));
        let compiled = Bundle::new(&universe, Vec::new())
            .validate_lexicon(TAG, &primary, &[])
            .unwrap();
        for value in [-2, 0, 3] {
            assert!(accepts(&compiled, json!({"value": value})));
        }
        for value in [-3, 4] {
            assert!(!accepts(&compiled, json!({"value": value})));
        }
    }
    for (field, bounds) in [
        (
            json!({"type": "integer", "minimum": -2, "maximum": 3}),
            json!({"minimum": -3}),
        ),
        (
            json!({"type": "integer", "minimum": -2, "maximum": 3}),
            json!({"minimum": -1}),
        ),
        (
            json!({"type": "integer", "minimum": -2, "maximum": 3}),
            json!({"maximum": 2}),
        ),
        (
            json!({"type": "integer", "minimum": -2, "maximum": 3}),
            json!({"maximum": 4}),
        ),
        (
            json!({"type": "integer"}),
            json!({"minimum": 0, "maximum": 255}),
        ),
        (
            json!({"type": "unknown"}),
            json!({"minimum": 0, "maximum": 255}),
        ),
    ] {
        let mut annotation = bounds;
        annotation["type"] = json!("integer");
        let universe = supplement(json!({"value": annotation}));
        let error = Bundle::new(&universe, Vec::new())
            .validate_lexicon(TAG, &record(json!({"value": field}), &[], &[]), &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains("contradicts"), "{error}");
    }
    let universe =
        supplement(json!({"value": {"type": "integer", "minimum": i64::MIN, "maximum": i64::MAX}}));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(
            TAG,
            &record(json!({"value": {"type": "integer"}}), &[], &[]),
            &[],
        )
        .unwrap();
    for value in [i64::MIN, i64::MAX] {
        assert!(accepts(&compiled, json!({"value": value})));
    }
}

#[test]
fn malformed_or_unsupported_supplement_bounds_are_rejected_even_when_unused() {
    let primary = record(
        json!({"value": {"type": "integer", "minimum": 0, "maximum": 255}}),
        &[],
        &[],
    );
    let mut annotations = Vec::new();
    for key in ["minimum", "maximum"] {
        for bound in [
            json!(null),
            json!(true),
            json!("0"),
            json!(0.5),
            json!([]),
            json!({}),
            json!(u64::MAX),
        ] {
            annotations.push(json!({"type": "integer", key: bound}));
        }
        for kind in [
            json!(null),
            json!("string"),
            json!("number"),
            json!("object"),
            json!(["integer", "string"]),
        ] {
            annotations.push(json!({"type": kind, key: 0}));
        }
        annotations.push(json!({key: 0}));
    }
    for structure in [
        json!({"properties": {"nested": {"type": "integer"}}}),
        json!({"required": ["nested"]}),
        json!({"items": {"type": "integer"}}),
        json!({"anyOf": [{"type": "integer"}]}),
        json!({"oneOf": [{"type": "integer"}]}),
        json!({"additionalProperties": true}),
        json!({"patternProperties": {"^[a-z]+$": {"type": "integer"}}}),
        json!({"not": {"enum": ["org.example.other"]}}),
    ] {
        let mut annotation = structure;
        annotation["type"] = json!("integer");
        annotation["minimum"] = json!(0);
        annotation["maximum"] = json!(255);
        annotations.push(annotation);
    }
    annotations.extend([
        json!({"type": "integer", "minimum": 255, "maximum": 0}),
        json!({"type": "integer", "format": "uint8", "minimum": 0, "maximum": 255}),
        json!({"type": "string", "format": "uint8"}),
        json!({"type": "integer", "exclusiveMinimum": 0}),
        json!({"type": "integer", "exclusiveMaximum": 255}),
        json!({"type": "integer", "multipleOf": 1}),
        json!({"type": "integer", "minimum": 0, "maximum": 255, "arbitraryKeyword": true}),
        json!({"anyOf": [{"type": "integer"}, {"type": "null"}], "minimum": 0}),
    ]);
    for annotation in annotations {
        for unused in [false, true] {
            let mut universe = if unused {
                supplement(json!({}))
            } else {
                supplement(json!({"value": annotation}))
            };
            if unused {
                universe.types.push(crate::datum::TypeDecl {
                    name: "Unused".to_owned(),
                    schema: schemars::Schema::try_from(annotation.clone()).unwrap(),
                });
            }
            let error = Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .map(|_| ())
                .expect_err(&format!("{annotation} unused={unused} was admitted"));
            assert!(
                matches!(error, LexiconAdmissionError::Invalid { .. }),
                "{annotation}: {error}"
            );
        }
    }
}

#[test]
fn a_supplement_vocabulary_restates_the_primary_enum_or_is_refused() {
    let primary = record(
        json!({"value": {"type": "string", "enum": ["a", "b"]}}),
        &["value"],
        &[],
    );
    let compiled = Bundle::new(
        &supplement(json!({"value": {"type": "string", "enum": ["a", "b"]}})),
        Vec::new(),
    )
    .validate_lexicon(TAG, &primary, &[])
    .unwrap();
    assert!(accepts(&compiled, json!({"value": "a"})));
    assert!(!accepts(&compiled, json!({"value": "c"})));
    for (disagreeing, reason) in [
        (json!({"type": "string", "enum": ["a", "c"]}), "contradicts"),
        (json!({"type": "string", "enum": []}), "string vocabulary"),
        (json!({"type": "integer", "enum": [1]}), "string vocabulary"),
    ] {
        let error = Bundle::new(&supplement(json!({"value": disagreeing})), Vec::new())
            .validate_lexicon(TAG, &primary, &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains(reason), "{error}");
    }
    let unlisted = record(json!({"value": {"type": "string"}}), &["value"], &[]);
    let error = Bundle::new(
        &supplement(json!({"value": {"type": "string", "enum": ["a"]}})),
        Vec::new(),
    )
    .validate_lexicon(TAG, &unlisted, &[])
    .unwrap_err()
    .to_string();
    assert!(error.contains("contradicts"), "{error}");
}

/// An `Option<open_string>` field's sidecar is `type: ["string", "null"]` with `knownValues`;
/// the nullable overlay strips `null` before the vocabulary reaches the primary.
#[test]
fn a_nullable_string_vocabulary_supplement_is_admitted_as_a_string_position() {
    let primary = record(
        json!({
            "value": {"type": "string", "knownValues": ["ciphertext", "plaintext"]},
        }),
        &["value"],
        &["value"],
    );
    let compiled = Bundle::new(
        &supplement(json!({
            "value": {
                "type": ["string", "null"],
                "knownValues": ["ciphertext", "plaintext"],
            },
        })),
        Vec::new(),
    )
    .validate_lexicon(TAG, &primary, &[])
    .unwrap();
    assert!(accepts(&compiled, json!({"value": "plaintext"})));
    assert!(accepts(&compiled, json!({"value": null})));
    // Open vocabulary: an unknown spelling still decodes; only `known()` refuses to pair it.
    assert!(accepts(&compiled, json!({"value": "rot13"})));
    let error = Bundle::new(
        &supplement(json!({
            "value": {
                "type": ["integer", "null"],
                "knownValues": ["ciphertext"],
            },
        })),
        Vec::new(),
    )
    .validate_lexicon(TAG, &primary, &[])
    .unwrap_err()
    .to_string();
    assert!(error.contains("string vocabulary"), "{error}");
}

#[test]
fn a_supplement_member_branch_restates_its_discriminant_const() {
    let primary = record(
        json!({
            "layout": {
                "type": "union",
                "refs": ["#member"],
                "closed": true,
            }
        }),
        &["layout"],
        &[],
    );
    let mut primary = primary;
    primary["defs"]["member"] = json!({
        "type": "object",
        "properties": {"empty": {"type": "boolean"}},
    });
    // The compiled union names its branches by the member's tag, not the definition's name;
    // the member file is carried, as admission requires.
    primary["defs"]["main"]["record"]["properties"]["layout"]["refs"] =
        json!(["org.example.test.member"]);
    let member = json!({
        "lexicon": 1,
        "id": "org.example.test.member",
        "defs": {"main": {"type": "object", "properties": {"empty": {"type": "boolean"}}}},
    });
    let union = supplement(json!({
        "layout": {
            "oneOf": [
                {
                    "type": "object",
                    "properties": {
                        "$type": {"type": "string", "const": "org.example.test.member"},
                        "empty": {"type": "boolean"},
                    },
                    "required": ["$type"],
                }
            ]
        }
    }));
    Bundle::new(&union, Vec::new())
        .validate_lexicon(TAG, &primary, &[&member])
        .unwrap();
    // A const that does not match the branch's compiled discriminant is refused.
    let disagreeing = supplement(json!({
        "layout": {
            "oneOf": [
                {
                    "type": "object",
                    "properties": {
                        "$type": {"type": "string", "const": "org.example.test.other"},
                    },
                    "required": ["$type"],
                }
            ]
        }
    }));
    let error = Bundle::new(&disagreeing, Vec::new())
        .validate_lexicon(TAG, &primary, &[&member])
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("const") || error.contains("absent from the primary union"),
        "{error}"
    );
}

#[test]
fn integer_union_supplements_cannot_replace_carried_primary_bounds() {
    let mut primary = record(
        json!({"member": {"type": "union", "refs": ["#member"]}}),
        &["member"],
        &[],
    );
    primary["defs"]["member"] = json!({"type": "object", "required": ["count"], "properties": {"count": {"type": "integer", "minimum": 0, "maximum": 9}}});
    let tag = format!("{TAG}#member");
    for maximum in [9, 10] {
        let member = json!({"type": "object", "required": ["$type", "count"], "properties": {
            "$type": {"type": "string", "const": tag},
            "count": {"type": "integer", "minimum": 0, "maximum": maximum}
        }});
        let mut universe = supplement(json!({"member": {"oneOf": [member]}}));
        universe.types.push(crate::datum::TypeDecl {
            name: "Member".to_owned(),
            schema: schemars::Schema::try_from(member).unwrap(),
        });
        let result = Bundle::new(&universe, Vec::new()).validate_lexicon(TAG, &primary, &[]);
        if maximum == 9 {
            let compiled = result.unwrap();
            for count in [0, 9] {
                assert!(accepts(
                    &compiled,
                    json!({"member": {"$type": tag, "count": count}})
                ));
            }
            for count in [-1, 10] {
                assert!(!accepts(
                    &compiled,
                    json!({"member": {"$type": tag, "count": count}})
                ));
            }
        } else {
            let error = result.unwrap_err().to_string();
            assert!(error.contains("contradicts"), "{error}");
        }
    }
}

#[test]
fn native_authoring_is_normalized_before_primary_enum_and_length_checks() {
    for (marker, canonical, authored) in [
        ("uint", "1", vec![json!(1), json!("01"), json!("+1")]),
        (
            "float",
            "1.0",
            vec![json!(1.0), json!("01.00"), json!("1e0")],
        ),
    ] {
        for restriction in [
            json!({"enum": [canonical]}),
            json!({"minLength": canonical.len(), "maxLength": canonical.len()}),
        ] {
            let mut field = restriction;
            field["type"] = json!("string");
            let primary = record(json!({"value": field}), &["value"], &["value"]);
            let universe =
                supplement(json!({"value": {"type": ["string", "null"], "x-automerge": marker}}));
            let compiled = Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .unwrap();
            for value in &authored {
                assert_eq!(
                    Stored::check(&compiled, json!({"$type": TAG, "value": value}))
                        .unwrap()
                        .into_value(),
                    json!({"$type": TAG, "value": canonical})
                );
            }
            assert!(accepts(&compiled, json!({"value": null})));
            for value in [json!(10), json!("10"), json!("10.00")] {
                assert!(!accepts(&compiled, json!({"value": value})));
            }
        }
    }
    let primary = record(json!({"value": {"type": "string"}}), &[], &[]);
    let universe = supplement(json!({"value": {"type": "string", "x-automerge": "float"}}));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    assert_eq!(
        Stored::check(&compiled, json!({"$type": TAG, "value": 1e100}))
            .unwrap()
            .into_value(),
        json!({"$type": TAG, "value": "1e+100"}),
        "a float is spelled at the one width Automerge has, not narrowed to an f32"
    );
}

#[test]
fn native_annotations_cannot_make_primary_constants_unrepresentable() {
    for (marker, field) in [
        ("uint", json!({"type": "string", "const": "01"})),
        ("float", json!({"type": "string", "enum": ["1.0", "1e0"]})),
    ] {
        let universe = supplement(json!({"value": {"type": "string", "x-automerge": marker}}));
        assert!(matches!(
            Bundle::new(&universe, Vec::new()).validate_lexicon(
                TAG,
                &record(json!({"value": field}), &[], &[]),
                &[]
            ),
            Err(LexiconAdmissionError::Invalid { .. })
        ));
    }
}

#[test]
fn structural_depth_does_not_consume_reference_hops_during_native_normalization() {
    let mut field = json!({"type": "string"});
    let mut annotation = json!({"type": "string", "x-automerge": "uint"});
    let mut authored = json!(1);
    let mut expected = json!("1");
    for _ in 0..24 {
        field = json!({"type": "array", "items": field});
        annotation = json!({"type": "array", "items": annotation});
        authored = json!([authored]);
        expected = json!([expected]);
    }
    let primary = record(json!({"value": field}), &[], &[]);
    let universe = supplement(json!({"value": annotation}));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    assert_eq!(
        Stored::check(&compiled, json!({"$type": TAG, "value": authored}))
            .unwrap()
            .into_value(),
        json!({"$type": TAG, "value": expected})
    );
}

#[test]
fn unused_supplement_definitions_and_bundle_identity_are_checked_at_admission() {
    let primary = record(json!({"value": {"type": "string"}}), &[], &[]);
    for schema in [
        json!({"$ref": "https://example.test/not-carried"}),
        json!({"$ref": "#/$defs/Missing"}),
        json!({"$ref": "#/$defs/Authored", "type": "object"}),
        json!({"type": "string", "x-automerge": "vectorClock"}),
        json!({"type": "string", "format": "email"}),
        json!({"type": "string", "maxLength": 2}),
    ] {
        let mut universe = supplement(json!({}));
        universe.types.push(crate::datum::TypeDecl {
            name: "Unused".to_owned(),
            schema: schemars::Schema::try_from(schema).unwrap(),
        });
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err()
        );
    }
    let mut universe = supplement(json!({}));
    universe.datums[0].id = "org.example.other".to_owned();
    assert!(matches!(
        Bundle::new(&universe, Vec::new()).validate_lexicon(TAG, &primary, &[]),
        Err(LexiconAdmissionError::Invalid { .. })
    ));
}

#[test]
fn typed_maps_are_the_only_admitted_dynamic_key_narrowing() {
    let primary = record(json!({"map": {"type": "unknown"}}), &[], &[]);
    let universe = supplement(
        json!({"map": {"type": "object", "patternProperties": {"^[a-z]+$": {"type": "string", "x-automerge": "uint"}}, "additionalProperties": false}}),
    );
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    assert!(accepts(
        &compiled,
        json!({"map": {"key": "18446744073709551615"}})
    ));
    assert!(!accepts(&compiled, json!({"map": {"BAD": "1"}})));
    assert!(!accepts(&compiled, json!({"map": {"key": "-1"}})));
}

#[test]
fn nested_typed_map_array_leaves_preserve_full_width_native_counters() {
    let primary = record(json!({"map": {"type": "unknown"}}), &[], &[]);
    let mut leaf = json!({"type": "integer", "x-automerge": "counter"});
    let mut value = json!(i64::MAX);
    for _ in 0..10 {
        leaf = json!({"type": "array", "items": {"type": "object", "additionalProperties": leaf}});
        value = json!([{"entry": value}]);
    }
    let universe = supplement(json!({"map": {"type": "object", "additionalProperties": leaf}}));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    let value = json!({"$type": TAG, "map": {"entry": value}});
    let mut doc = Automerge::new();
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
        .unwrap()
        .commit();
    assert_eq!(
        hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
        value
    );
    let heads = doc.get_heads();
    let transaction = doc.transaction();
    reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value)
        .unwrap()
        .commit();
    assert_eq!(doc.get_heads(), heads);
}

#[test]
fn nullable_supplement_wrappers_cannot_hide_contradictory_annotations() {
    let primary = record(json!({"value": {"type": "string"}}), &[], &["value"]);
    for annotation in [
        json!({"anyOf": [{"type": "string"}, {"type": "null"}], "x-automerge": "counter"}),
        json!({"anyOf": [{"type": "string"}, {"type": "null", "x-automerge": "text"}]}),
        json!({"anyOf": [{"type": "string"}, {"type": "null"}, {"type": "null"}]}),
        json!({"type": ["string", "null", "null"]}),
    ] {
        let universe = supplement(json!({"value": annotation}));
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err()
        );
    }
    let universe = supplement(
        json!({"value": {"anyOf": [{"type": "string", "x-automerge": "text"}, {"type": "null"}]}}),
    );
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    assert!(accepts(&compiled, json!({"value": "text"})));
    assert!(accepts(&compiled, json!({"value": null})));
}

#[test]
fn carried_unused_storage_declarations_are_not_ignored() {
    let primary = record(json!({}), &[], &[]);
    for annotation in [
        json!({"type": "string", "x-automerge": "counter"}),
        json!({"type": "integer", "format": "date-time"}),
        json!({"type": "integer", "x-automerge": "bytes"}),
        json!({"anyOf": [{"type": "string"}], "x-automerge": "text"}),
    ] {
        let mut universe = supplement(json!({}));
        universe.types.push(crate::datum::TypeDecl {
            name: "Unused".to_owned(),
            schema: schemars::Schema::try_from(annotation).unwrap(),
        });
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err()
        );
    }
}

#[test]
fn typed_maps_can_select_native_bytes_and_lossless_datetime_leaves() {
    let primary = record(
        json!({"bytes": {"type": "unknown"}, "instants": {"type": "unknown"}}),
        &[],
        &[],
    );
    let universe = supplement(json!({
        "bytes": {"type": "object", "additionalProperties": {"type": "object", "x-automerge": "bytes"}},
        "instants": {"type": "object", "additionalProperties": {"type": "string", "format": "date-time"}}
    }));
    let compiled = Bundle::new(&universe, Vec::new())
        .validate_lexicon(TAG, &primary, &[])
        .unwrap();
    let mut doc = Automerge::new();
    for instant in [
        "2024-01-02T03:04:05Z",
        "2024-01-02T03:04:05.000Z",
        "2024-01-02T04:04:05+01:00",
        "2024-01-02T03:04:05.123456789123456Z",
    ] {
        let value = json!({"$type": TAG, "bytes": {"one": {"$bytes": "AQ=="}}, "instants": {"one": instant}});
        let transaction = doc.transaction();
        reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value.clone())
            .unwrap()
            .commit();
        assert_eq!(
            hydrate_value(&doc, &ROOT, "datum".into(), &compiled).unwrap(),
            value
        );
        let heads = doc.get_heads();
        let transaction = doc.transaction();
        reconcile_json_atomic(transaction, &compiled, &ROOT, "datum".into(), value)
            .unwrap()
            .commit();
        assert_eq!(doc.get_heads(), heads);
    }
    let (_, datum) = doc.get(ROOT, "datum").unwrap().unwrap();
    let (_, bytes) = doc.get(&datum, "bytes").unwrap().unwrap();
    assert!(
        matches!(doc.get(bytes, "one").unwrap().unwrap().0, automerge::Value::Scalar(value) if matches!(value.as_ref(), automerge::ScalarValue::Bytes(bytes) if bytes == &[1]))
    );
    assert!(!accepts(
        &compiled,
        json!({"instants": {"one": "not an instant"}})
    ));
    assert!(!accepts(
        &compiled,
        json!({"bytes": {"one": {"$bytes": true}}})
    ));
}

#[test]
fn malformed_lexicon_metadata_and_nested_primary_types_fail_admission() {
    let empty = Universe::default();
    let mut nested = record(json!({}), &[], &[]);
    nested["defs"]["main"]["record"]["properties"]["nested"] = nested["defs"]["main"].clone();
    let mut description = record(json!({}), &[], &[]);
    description["description"] = json!(false);
    let mut publication = record(json!({}), &[], &[]);
    publication["$type"] = json!("org.example.notLexicon");
    let mut token = record(json!({}), &[], &[]);
    token["defs"]["symbol"] = json!({"type": "token", "description": 1});
    for primary in [nested, description, publication, token] {
        assert!(
            Bundle::new(&empty, Vec::new())
                .validate_lexicon(TAG, &primary, &[])
                .is_err()
        );
    }
}

#[test]
fn unsupported_primary_forms_and_sidecar_rules_are_explicit_admission_errors() {
    let empty = Universe::default();
    for field in [
        json!({"type": "blob"}),
        json!({"type": "string", "format": "language"}),
        json!({"type": "token"}),
        json!({"type": "union", "refs": [], "closed": true}),
        json!({"type": "string", "minGraphemes": "one"}),
    ] {
        assert!(
            Bundle::new(&empty, Vec::new())
                .validate_lexicon(TAG, &record(json!({"value": field}), &[], &[]), &[])
                .is_err()
        );
    }
    for field in [
        json!({"type": "integer"}),
        json!({"type": "string", "pattern": "x"}),
        json!({"type": "string", "maxLength": 5}),
        json!({"type": "string", "x-automerge": "vectorClock"}),
        json!({"type": "string", "format": "email"}),
        json!({"type": "string", "not": {"const": "x"}}),
    ] {
        let universe = supplement(json!({"value": field}));
        assert!(
            Bundle::new(&universe, Vec::new())
                .validate_lexicon(
                    TAG,
                    &record(json!({"value": {"type": "string"}}), &[], &[]),
                    &[]
                )
                .is_err()
        );
    }
}

/// The storage form the compiled schema gives the `text` member, if it declares one.
fn text_storage(compiled: &crate::datum::CompiledSchema) -> Option<crate::datum::Codec> {
    let member = compiled.member(&["text"]).unwrap();
    crate::datum::Codec::of(member.document()).unwrap()
}

#[test]
fn a_supplement_from_data_is_checked_not_assumed() {
    let primary = record(json!({"text": {"type": "string"}}), &[], &[]);
    // A cartridge ships the document `Bundle::document` renders; admitting it from data gives the
    // same storage forms the bundle would.
    let universe = supplement(json!({"text": {"type": "string", "x-automerge": "text"}}));
    let bundle = Bundle::new(&universe, Vec::new());
    let document = serde_json::to_value(bundle.document("Authored").unwrap()).unwrap();
    let from_data = admit_lexicon(TAG, &primary, &[], Some(&document)).unwrap();
    assert_eq!(text_storage(&from_data), Some(crate::datum::Codec::Text));
    assert_eq!(
        text_storage(&bundle.validate_lexicon(TAG, &primary, &[]).unwrap()),
        Some(crate::datum::Codec::Text)
    );
    assert_eq!(
        text_storage(&admit_lexicon(TAG, &primary, &[], None).unwrap()),
        None
    );

    // A peer's document is refused, not trusted, when it has no definitions or widens the Lexicon.
    let shapeless = json!({"$ref": "#/$defs/Authored"});
    assert!(matches!(
        admit_lexicon(TAG, &primary, &[], Some(&shapeless)),
        Err(LexiconAdmissionError::Invalid { .. })
    ));
    let widening = json!({
        "$ref": "#/$defs/Authored",
        "$defs": {"Authored": {"type": "object", "properties": {"text": {"type": "integer"}}}},
    });
    assert!(admit_lexicon(TAG, &primary, &[], Some(&widening)).is_err());
}

/// A string that carries a JSON document states what the document must be: the supplement's
/// `contentSchema` is enforced, not left an annotation, so a stored sidecar is checked against the
/// JSON Schema meta-schema as it is written.
#[test]
fn a_json_carrying_string_is_checked_against_its_content_schema() {
    let compiled = Bundle::new(
        &supplement(json!({"schema": {
            "type": "string",
            "contentMediaType": "application/schema+json",
            "contentSchema": {"$ref": "https://json-schema.org/draft/2020-12/schema"},
        }})),
        Vec::new(),
    )
    .validate_lexicon(
        TAG,
        &record(json!({"schema": {"type": "string"}}), &[], &[]),
        &[],
    )
    .unwrap();
    // A schema naming `$bytes` and `$type` properties is ordinary text here.
    let sidecar = json!({"type": "object", "properties": {
        "raw": {"type": "object", "properties": {"$bytes": {"type": "string"}}},
        "kind": {"type": "object", "properties": {"$type": {"const": "a"}}},
    }});
    assert!(accepts(&compiled, json!({"schema": sidecar.to_string()})));
    assert!(
        !accepts(&compiled, json!({"schema": r#"{"type": 7}"#})),
        "not a JSON Schema"
    );
    assert!(
        !accepts(&compiled, json!({"schema": "not json"})),
        "not JSON"
    );
}

#[test]
fn a_content_schema_needs_a_json_media_type_on_a_string() {
    let refused = |position: Value, primary: Value| {
        Bundle::new(&supplement(json!({"value": position})), Vec::new())
            .validate_lexicon(TAG, &record(json!({"value": primary}), &[], &[]), &[])
            .unwrap_err()
            .to_string()
    };
    let content = json!({"type": "object"});
    for (position, primary) in [
        (
            json!({"type": "string", "contentSchema": content}),
            json!({"type": "string"}),
        ),
        (
            json!({"type": "string", "contentMediaType": "text/plain", "contentSchema": content}),
            json!({"type": "string"}),
        ),
        (
            json!({"type": "integer", "contentMediaType": "application/json", "contentSchema": content}),
            json!({"type": "integer"}),
        ),
    ] {
        let error = refused(position, primary);
        assert!(error.contains("contentSchema is admitted only"), "{error}");
    }
}
