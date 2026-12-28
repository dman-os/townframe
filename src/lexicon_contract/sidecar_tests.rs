use serde_json::json;

use super::*;

/// A datum whose one property is `property`; plain strings stand for the property's schema.
fn datum(property: Value) -> Value {
    json!({"type": "object", "properties": {"a": property}})
}

fn overall(old: &Value, new: &Value) -> &'static str {
    let differences = classify(old, new);
    if differences.is_empty() {
        "same"
    } else if differences
        .iter()
        .any(|difference| difference.severity == Severity::Breaking)
    {
        "breaking"
    } else {
        "compatible"
    }
}

utils_rs::table_tests! {
    classifies,
    (old, new, expected),
    {
        let (old, new) = (datum(old), datum(new));
        assert_eq!(overall(&old, &new), expected, "{:?}", classify(&old, &new));
    }
}

classifies! {
    identical: (json!({"type": "string"}), json!({"type": "string"}), "same"),
    prose_is_ignored: (
        json!({"type": "string", "description": "one"}),
        json!({"type": "string", "description": "two", "title": "A"}),
        "same"
    ),
    a_storage_form_changing_is_breaking: (
        json!({"type": "string", "x-automerge": "text"}),
        json!({"type": "string", "x-automerge": "timestamp"}),
        "breaking"
    ),
    a_storage_form_appearing_is_breaking: (
        json!({"type": "string"}),
        json!({"type": "string", "x-automerge": "text"}),
        "breaking"
    ),
    a_storage_form_disappearing_is_breaking: (
        json!({"type": "string", "x-automerge": "text"}),
        json!({"type": "string"}),
        "breaking"
    ),
    a_new_property_is_compatible: (
        json!({"type": "object", "properties": {"x": {"type": "string"}}}),
        json!({"type": "object", "properties": {"x": {"type": "string"}, "y": {"type": "string", "x-since": 2}}}),
        "compatible"
    ),
    a_removed_property_is_breaking: (
        json!({"type": "object", "properties": {"x": {"type": "string"}, "y": {"type": "string"}}}),
        json!({"type": "object", "properties": {"x": {"type": "string"}}}),
        "breaking"
    ),
    a_property_becoming_required_is_breaking: (
        json!({"type": "object", "properties": {"x": {"type": "string"}}}),
        json!({"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]}),
        "breaking"
    ),
    a_property_ceasing_to_be_required_is_breaking: (
        json!({"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]}),
        json!({"type": "object", "properties": {"x": {"type": "string"}}}),
        "breaking"
    ),
    narrowing_a_typed_maps_values_is_breaking: (
        json!({"type": "object", "additionalProperties": {"type": ["string", "integer"]}}),
        json!({"type": "object", "additionalProperties": {"type": "string"}}),
        "breaking"
    ),
    widening_a_typed_maps_values_is_compatible: (
        json!({"type": "object", "additionalProperties": {"type": "string"}}),
        json!({"type": "object", "additionalProperties": {"type": ["string", "integer"]}}),
        "compatible"
    ),
    an_open_object_becoming_a_typed_map_is_breaking: (
        json!({"type": "object"}),
        json!({"type": "object", "additionalProperties": {"type": "string"}}),
        "breaking"
    ),
    a_typed_map_becoming_an_open_object_is_compatible: (
        json!({"type": "object", "additionalProperties": {"type": "string"}}),
        json!({"type": "object"}),
        "compatible"
    ),
    a_closed_object_opening_is_compatible: (
        json!({"type": "object", "additionalProperties": false}),
        json!({"type": "object", "additionalProperties": true}),
        "compatible"
    ),
    an_object_closing_is_breaking: (
        json!({"type": "object"}),
        json!({"type": "object", "additionalProperties": false}),
        "breaking"
    ),
    a_new_key_pattern_is_breaking: (
        json!({"type": "object", "patternProperties": {"^a": {"type": "string"}}}),
        json!({"type": "object", "patternProperties": {"^a": {"type": "string"}, "^b": {"type": "string"}}}),
        "breaking"
    ),
    a_raised_minimum_is_breaking: (
        json!({"type": "integer", "minimum": 0}),
        json!({"type": "integer", "minimum": 1}),
        "breaking"
    ),
    a_lowered_minimum_is_compatible: (
        json!({"type": "integer", "minimum": 1}),
        json!({"type": "integer", "minimum": 0}),
        "compatible"
    ),
    a_lowered_maximum_is_breaking: (
        json!({"type": "string", "maxLength": 8}),
        json!({"type": "string", "maxLength": 4}),
        "breaking"
    ),
    a_raised_maximum_is_compatible: (
        json!({"type": "string", "maxLength": 4}),
        json!({"type": "string", "maxLength": 8}),
        "compatible"
    ),
    a_new_bound_is_breaking: (
        json!({"type": "string"}),
        json!({"type": "string", "maxLength": 8}),
        "breaking"
    ),
    a_removed_bound_is_compatible: (
        json!({"type": "string", "maxLength": 8}),
        json!({"type": "string"}),
        "compatible"
    ),
    a_new_pattern_is_breaking: (
        json!({"type": "string"}),
        json!({"type": "string", "pattern": "^a"}),
        "breaking"
    ),
    a_changed_pattern_is_breaking: (
        json!({"type": "string", "pattern": "^a"}),
        json!({"type": "string", "pattern": "^b"}),
        "breaking"
    ),
    a_removed_pattern_is_compatible: (
        json!({"type": "string", "pattern": "^a"}),
        json!({"type": "string"}),
        "compatible"
    ),
    a_new_enum_value_is_compatible: (
        json!({"type": "string", "enum": ["x"]}),
        json!({"type": "string", "enum": ["x", "y"]}),
        "compatible"
    ),
    a_lost_enum_value_is_breaking: (
        json!({"type": "string", "enum": ["x", "y"]}),
        json!({"type": "string", "enum": ["x"]}),
        "breaking"
    ),
    a_type_widening_is_compatible: (
        json!({"type": "string"}),
        json!({"type": ["string", "integer"]}),
        "compatible"
    ),
    a_type_narrowing_is_breaking: (
        json!({"type": ["string", "integer"]}),
        json!({"type": "string"}),
        "breaking"
    ),
    a_different_type_is_breaking: (
        json!({"type": "string"}),
        json!({"type": "integer"}),
        "breaking"
    ),
    a_changed_reference_is_breaking: (
        json!({"$ref": "#/$defs/One"}),
        json!({"$ref": "#/$defs/Two"}),
        "breaking"
    ),
    an_unknown_keyword_is_breaking_when_it_differs: (
        json!({"type": "string", "x-future": 1}),
        json!({"type": "string", "x-future": 2}),
        "breaking"
    ),
    an_unknown_keyword_appearing_is_breaking: (
        json!({"type": "string"}),
        json!({"type": "string", "x-future": 2}),
        "breaking"
    ),
    a_nullable_type_inside_anyof_narrowing_is_breaking: (
        json!({"anyOf": [{"type": "string", "maxLength": 8}, {"type": "null"}]}),
        json!({"anyOf": [{"type": "string", "maxLength": 4}, {"type": "null"}]}),
        "breaking"
    ),
    an_optional_becoming_nullable_only_is_breaking: (
        json!({"anyOf": [{"type": "string"}, {"type": "null"}]}),
        json!({"anyOf": [{"type": "string"}]}),
        "breaking"
    ),
    an_open_union_gaining_a_member_is_compatible: (open_union(&["a.one"]), open_union(&["a.one", "a.two"]), "compatible"),
    an_open_union_losing_a_member_is_breaking: (open_union(&["a.one", "a.two"]), open_union(&["a.one"]), "breaking"),
    a_closed_union_gaining_a_member_is_breaking: (closed_union(&["a.one"]), closed_union(&["a.one", "a.two"]), "breaking"),
    a_union_closing_is_breaking: (open_union(&["a.one"]), closed_union(&["a.one"]), "breaking"),
    a_union_opening_is_compatible: (closed_union(&["a.one"]), open_union(&["a.one"]), "compatible"),
    a_union_reordering_its_members_is_the_same: (
        open_union(&["a.one", "a.two"]),
        open_union(&["a.two", "a.one"]),
        "same"
    ),
}

fn member(id: &str) -> Value {
    json!({"type": "object", "properties": {"$type": {"const": id}}})
}

fn open_union(ids: &[&str]) -> Value {
    let mut branches: Vec<Value> = ids.iter().map(|id| member(id)).collect();
    branches.push(json!({
        "type": "object",
        "properties": {"$type": {"type": "string", "not": {"enum": ids}}},
    }));
    json!({"oneOf": branches})
}

fn closed_union(ids: &[&str]) -> Value {
    json!({"oneOf": ids.iter().map(|id| member(id)).collect::<Vec<_>>()})
}

#[test]
fn a_datum_rendered_as_a_reference_is_compared_by_its_definition() {
    let rendered = |maximum: u64| {
        json!({
            "$ref": "#/$defs/Memo",
            "$defs": {"Memo": {
                "type": "object",
                "properties": {"a": {"type": "string", "maxLength": maximum}},
            }},
        })
    };
    let differences = classify(&rendered(8), &rendered(4));
    assert_eq!(differences.len(), 1, "{differences:?}");
    assert_eq!(differences[0].path, "/properties/a/maxLength");
    assert_eq!(differences[0].severity, Severity::Breaking);
}
